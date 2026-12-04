from relational_consumer_fixtures import run_stats, run_lance_write, whole_write_facts
from demiflow.lance import LanceWriteSpec
"""Public Dataset proofs: genuine managed workers and native commit journal."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import math
import os
from pathlib import Path

import pytest

from demiflow import data
from demiflow.execution.pipeline.run_context import RunContext


def _rows():
    return [{'n': i} for i in range(6)]


def test_public_map_take_commits_actual_records(tmp_path):
    with RunContext.start(tmp_path / 'run') as run, _local_execution():
        actual = data.from_items(_rows()).map(lambda r: {'n': r['n'] + 10}).take(3)
        assert actual == [{'n': 10}, {'n': 11}, {'n': 12}]
        commits = run.journal.execution_commits('action-1')
        assert len(commits) == 1
        assert commits[0]['status'] == 'acked'
        assert commits[0]['receipts']['take']['data']['rows'] == 3
        assert commits[0]['prepared']['state']['dataflow-cut-v3']


def test_public_filter_count(tmp_path):
    with RunContext.start(tmp_path / 'run') as run, _local_execution():
        assert data.from_items(_rows()).filter(lambda r: r['n'] % 2 == 0).count().take(1)[0]['count'] == 3
        assert run.journal.execution_commits('action-1')[-1]['status'] == 'acked'


def test_materialized_count_uses_authenticated_rows_and_records_action(tmp_path):
    with RunContext.start(tmp_path / 'run') as run, _local_execution():
        stored = data.from_items(_rows()).map(lambda row: row).materialize()
        assert stored.count().take(1)[0]['count'] == 6
        assert run.journal.source_binding('action-2-dataflow-sealed') is not None
        receipt = run.journal.execution_action('action-2')['result']
        assert receipt is not None
        assert run.journal.execution_commits('action-2')[-1]['status'] == 'acked'
        assert stored.filter(lambda row: row['n'] > 3).count().take(1)[0]['count'] == 2
        assert run.journal.execution_commits('action-3')[-1]['status'] == 'acked'
        stored.release()
        with pytest.raises(RuntimeError, match='release'):
            stored.count().take(1)[0]['count']


@pytest.mark.parametrize('damage', ['missing', 'same-size', 'manifest'])
def test_materialized_count_rejects_damaged_input(tmp_path, damage):
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.storage.segments import segment_refs
    with pytest.raises(DataflowError) as rejected, RunContext.start(tmp_path / 'run') as run, _local_execution():
        stored = data.from_items(_rows()).map(lambda row: row).materialize()
        handle = stored._source.handle
        ref = handle._manifest_ref if damage == 'manifest' else next(
            ref for block in handle._blocks for ref in segment_refs(handle._store, block, handle._bounds)
            if ref.size_bytes)
        path = handle._store._object_path(ref)
        original = path.read_bytes()
        try:
            if damage == 'missing':
                path.unlink()
            else:
                with path.open('r+b') as payload:
                    payload.write(bytes([original[0] ^ 1]))
            stored.count().take(1)[0]['count']
        finally:
            path.write_bytes(original)
            stored.release()
    assert rejected.value.code in {"UNKNOWN_EFFECT", "INVALID_CONTRACT", "CORRUPT_ARTIFACT"}
    assert run.journal.execution_action('action-2')['result'] is None


@pytest.mark.parametrize('change', ['mtime', 'replace-before-reopen', 'damaged', 'missing'])
def test_completed_direct_count_reopens_its_receipt_without_sealing(tmp_path, change, monkeypatch):
    """The lazy aggregate replays its own confirmed output, without new workers.

    The retired scalar shortcut had no seal. Current count is an ordinary
    aggregate with an original seal and ACK; new actions still authenticate input.
    """
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.storage.segments import segment_refs
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    def materialize():
        return data.from_items(_rows()).map(lambda row: row).materialize()
    with pytest.raises(KeyboardInterrupt), RunContext.start(tmp_path / 'run') as run, _local_execution():
        ref = run.ref
        stored = materialize()
        assert stored.count().take(1) == [{'count': 6}]
        receipt = run.journal.execution_action('action-2')['result']
        commits = run.journal.execution_commits('action-2')
        sealed = run.journal.source_binding('action-2-dataflow-sealed')
        handle = stored._source.handle
        leaf = next(leaf for block in handle._blocks for leaf in segment_refs(handle._store, block, handle._bounds))
        path = handle._store._object_path(leaf)
        original = path.read_bytes()
        stored.release()
        raise KeyboardInterrupt
    if change == 'replace-before-reopen':
        replacement = path.with_suffix('.replacement')
        replacement.write_bytes(original)
        os.replace(replacement, path)
    with RunContext.resume(ref) as run, _local_execution():
        with monkeypatch.context() as patch:
            patch.setattr(DataflowExecution, '_prepare_launch',
                          lambda *args, **kwargs: pytest.fail('confirmed aggregate replay launched a Worker'))
            stored = materialize()
            try:
                if change == 'mtime':
                    os.utime(path)
                elif change == 'missing':
                    path.unlink()
                elif change == 'damaged':
                    path.write_bytes(bytes([original[0] ^ 1]) + original[1:])
                assert stored.count().take(1) == [{'count': 6}]
                assert run.journal.source_binding('action-2-dataflow-sealed') == sealed
                assert run.journal.execution_commits('action-2') == commits
                assert run.journal.execution_action('action-2')['result'] == receipt
            finally:
                # Input authentication for a new aggregate is covered by the
                # preceding original damaged-input cases; restore this fixture.
                path.write_bytes(original)
                stored.release()


def test_public_union_take_all(tmp_path):
    with RunContext.start(tmp_path / 'run'), _local_execution():
        left = data.from_items([{'n': 1}, {'n': 2}])
        right = data.from_items([{'n': 3}])
        assert sorted(left.union(right).take_all(max_rows=1_000_000, max_bytes=1024**3), key=lambda r: r['n']) == [{'n': 1}, {'n': 2}, {'n': 3}]


def test_public_materialize_fidelity_readback(tmp_path):
    with RunContext.start(tmp_path / 'run'), _local_execution():
        value = {'negative': [-0.0], 'positive': [0.0], 'tuple': (b'data', [None])}
        materialized = data.from_items([value]).map(lambda r: r).materialize()
        try:
            actual = materialized.take_all(max_rows=1_000_000, max_bytes=1024**3)
            assert actual == [value]
            assert type(actual[0]['tuple']) is tuple
            assert type(actual[0]['tuple'][1]) is list
            assert math.copysign(1, actual[0]['negative'][0]) == -1
            assert math.copysign(1, actual[0]['positive'][0]) == 1
        finally:
            materialized.release()


def _resume_dataset():
    return data.from_items(_rows()).map(lambda r: {'n': r['n'] + 10})


def test_replay_committed_result_reuses_seal_and_commit(tmp_path):
    class Interrupted(Exception):
        pass
    with pytest.raises(Interrupted):
        with RunContext.start(tmp_path / 'run') as run, _local_execution():
            ref = run.ref
            assert _resume_dataset().take(3) == [{'n': 10}, {'n': 11}, {'n': 12}]
            seal = run.journal.source_binding('action-1-dataflow-sealed')
            commits = run.journal.execution_commits('action-1')
            raise Interrupted()
    with RunContext.resume(ref) as resumed, _local_execution():
        assert _resume_dataset().take(3) == [{'n': 10}, {'n': 11}, {'n': 12}]
        assert resumed.attempt == 2
        assert resumed.journal.source_binding('action-1-dataflow-sealed') == seal
        assert resumed.journal.execution_commits('action-1') == commits


def test_partial_cut_restores_input_kernel_and_terminal_prefix(tmp_path, monkeypatch):
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    call_log = tmp_path / 'calls'
    def record(row):
        import time
        with open(call_log, 'a') as stream:
            stream.write(str(row['n']) + '\n')
        time.sleep(.002)
        return row
    def dataset():
        return data.from_items([{'n': i} for i in range(150)]).map(record)
    class Interrupted(Exception):
        pass
    pump = DataflowExecution.pump
    seen = {'polls': 0}
    def interrupt_after_cut(ex, **kwargs):
        result = pump(ex, **kwargs)
        seen['polls'] += 1
        if seen['polls'] == 15:
            ex.request_checkpoint()
        if ex._restore_image is not None and not ex._restore_image.cut.final:
            raise Interrupted()
        return result
    with pytest.raises(Interrupted):
        with RunContext.start(tmp_path / 'run', limits={'checkpoint_interval_ms': 60000}) as run, _local_execution():
            ref = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(DataflowExecution, 'pump', interrupt_after_cut)
                dataset().count().take(1)[0]['count']
    with RunContext.resume(ref) as run, _local_execution():
        assert dataset().count().take(1)[0]['count'] == 150
        assert run.attempt == 2
        commits = run.journal.execution_commits('action-1')
        assert len(commits) >= 2 and all(c['status'] == 'acked' for c in commits)
        # A lazy aggregate seals an additional finite-input completion cut.
        images = [_recovery_image(run, fact) for fact in commits]
        assert not images[0].cut.final and images[-1].cut.final
        assert [fact['sequence'] for fact in commits] == list(range(1, len(commits)+1))
    assert sorted(map(int, call_log.read_text().splitlines())) == list(range(150))


def test_public_lance_write_recovery_after_prepared(tmp_path, monkeypatch):
    import lance
    from demiflow.execution.checkpoint import commit
    class Interrupted(Exception):
        pass
    interrupted = []
    def fault(name, commit_id):
        if name == 'after_prepared' and run.journal.execution_commit(commit_id)['intent']['sinks'] == ['lance']:
            interrupted.append(run.journal.execution_commit(commit_id))
            raise Interrupted('controlled prepared-write interruption')
    target = tmp_path / 'output.lance'
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    with pytest.raises(DataflowError, match='controlled prepared-write interruption') as failure:
        with RunContext.start(tmp_path / 'run') as run, _local_execution():
            ref = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(commit, 'fault_point', fault)
                run_lance_write(_resume_dataset(), LanceWriteSpec(str(target), mode='create'))
            raise AssertionError('fault was not reached')
    assert failure.value.code == 'INTERNAL_PROTOCOL'
    assert len(interrupted) == 1 and interrupted[0]['status'] == 'prepared'
    assert not target.exists()
    with RunContext.resume(ref) as run, _local_execution():
        receipt = run_lance_write(_resume_dataset(), LanceWriteSpec(str(target), mode='create'))
        assert receipt.status == 'committed' and receipt.written_rows == 6
        assert receipt.committed_version == 1
        fact, = whole_write_facts(run)
        assert fact['status'] == 'acked' and fact['receipt']['data']['committed_version'] == 1
        assert all(c['status'] == 'acked' for c in run.journal.execution_commits('action-1'))
    assert lance.dataset(str(target)).to_table().to_pylist() == [{'n': i + 10} for i in range(6)]


def test_public_global_sort_complete_scope(tmp_path):
    with RunContext.start(tmp_path / 'run') as run, _local_execution():
        rows = data.from_items([{'n': i} for i in (5, 1, 4, 2, 3)]).sort('n').take_all(max_rows=1_000_000, max_bytes=1024**3)
        assert rows == [{'n': i} for i in range(1, 6)]
        assert run.journal.execution_commits('action-1')[-1]['status'] == 'acked'


def test_public_join_different_keys_from_materialized_sources(tmp_path):
    with RunContext.start(tmp_path / 'run'), _local_execution():
        left = data.from_items([{'id': 1, 'v': 'a'}, {'id': 2, 'v': 'b'}]).materialize()
        right = data.from_items([{'key': 2, 'score': 8}]).materialize()
        try:
            assert left.join(right, on='id', right_on='key').take_all(max_rows=1_000_000, max_bytes=1024**3) == [
                {'id': 2, 'v': 'b', 'key': 2, 'score': 8}]
        finally:
            left.release()
            right.release()


def test_public_terminal_metadata_aggregate_and_zero_read(tmp_path):
    import pyarrow as pa
    from demiflow.data.aggregate import Sum, Count, Mean
    with RunContext.start(tmp_path / 'run') as run, _local_execution():
        assert data.from_items(_rows()).schema() is None
        ds = data.from_arrow(pa.Table.from_pylist(_rows()))
        position = run.position
        schema = ds.schema()
        assert schema == pa.schema([('n', pa.int64())]) and schema.names == ['n']
        assert run.position == position
        preview = ds.take(2, format='pyarrow')
        assert preview.to_pylist() == _rows()[:2] and preview.nbytes > 0
        aggregate = ds.aggregate(Sum('n'), Count(), Mean('n'))
        assert run.position == position + 1
        assert aggregate.take(1) == [{'sum(n)': 15, 'count()': 6, 'mean(n)': 2.5}]
        def forbidden(row):
            raise AssertionError('take(0) must not evaluate its source or operations')
        assert ds.map(forbidden).take(0) == []
        assert run.journal.execution_commits('action-2')[-1]['status'] == 'acked'


def test_public_bound_map_inputs_outputs_and_call_arguments(tmp_path):
    def transform(text, *, suffix):
        return {'value': text.upper() + suffix}
    with RunContext.start(tmp_path / 'run'), _local_execution():
        rows = data.from_items([{'text': 'hello'}]).map(transform, inputs={'text': 'text'},
            outputs={'value': 'result'}, fn_kwargs={'suffix': '!'}).take_all(max_rows=1_000_000, max_bytes=1024**3)
        assert rows == [{'text': 'hello', 'result': 'HELLO!'}]


def test_public_lance_nonzero_fragment_keeps_first_row(tmp_path):
    import lance
    import pyarrow as pa
    target = str(tmp_path / 'source.lance')
    lance.write_dataset(pa.table({'n': [-1]}), target)
    lance.write_dataset(pa.table({'n': [3, 4, 5]}), target, mode='overwrite')
    version = lance.dataset(target).version
    assert lance.dataset(target).get_fragments()[0].fragment_id != 0
    with RunContext.start(tmp_path / 'run'), _local_execution():
        assert data.read_lance(target, version=version).take_all(max_rows=1_000_000, max_bytes=1024**3) == [{'n': 3}, {'n': 4}, {'n': 5}]


def test_public_automatic_cuts_lance_publishes_once(tmp_path):
    import lance
    target = tmp_path / 'destination.lance'
    with RunContext.start(tmp_path / 'run', limits={'checkpoint_rows': 2}) as run, _local_execution():
        receipt = run_lance_write(_resume_dataset(), LanceWriteSpec(str(target), mode='create'))
        assert receipt.committed_version == 1
        assert lance.dataset(str(target)).to_table().to_pylist() == [{'n': i + 10} for i in range(6)]
        cuts = run.journal.execution_commits('action-1')
        # Publication overlaps graph progress (2bd6c34b): a cut in flight absorbs the rows that
        # arrive meanwhile, so six rows need at least one automatic cut and the final one.
        assert len(cuts) >= 2 and all(c['status'] == 'acked' for c in cuts)
        fact, = whole_write_facts(run)
        assert fact['status'] == 'acked' and fact['declaration']['request']['eoi'] is True
        assert fact['receipt']['data']['committed_version'] == 1
        assert fact['receipt']['data']['written_rows'] == 6
        images = [_recovery_image(run, cut) for cut in cuts]
        assert not images[0].cut.final and images[-1].cut.final


def test_public_recovery_preserves_completed_branch_frontier(tmp_path, monkeypatch):
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    def slow(row):
        import time
        time.sleep(.01)
        return row
    def dataset():
        left = data.from_items([{'n': 2}, {'n': 1}]).sort('n')
        right = data.from_items([{'n': i} for i in range(3, 43)]).map(slow)
        return left.union(right, ordered=True)
    class Interrupted(Exception):
        pass
    pump = DataflowExecution.pump
    def interrupted(ex, **kw):
        status = pump(ex, **kw)
        image = ex._restore_image
        if image is not None and not image.cut.final and any(c.end_of_input for c in image.source_vector):
            raise Interrupted()
        return status
    with pytest.raises(Interrupted):
        with RunContext.start(tmp_path / 'run', limits={'checkpoint_rows': 12}) as run, _local_execution():
            ref = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(DataflowExecution, 'pump', interrupted)
                dataset().take_all(max_rows=1_000_000, max_bytes=1024**3)
    with RunContext.resume(ref), _local_execution():
        assert dataset().take_all(max_rows=1_000_000, max_bytes=1024**3) == [{'n': i} for i in range(1, 43)]


@pytest.mark.parametrize('batch_format', ['default', 'numpy', 'pandas', 'pyarrow'])
def test_public_json_batches_preserve_requested_boundaries(tmp_path, batch_format):
    import json
    source = tmp_path / 'input.jsonl'
    source.write_text(''.join(json.dumps({'n': i}) + '\n' for i in range(11)))
    def batch(values):
        if hasattr(values, 'to_pylist'):
            values = values.to_pylist()
            return [{'size': len(values), 'total': sum(r['n'] for r in values)}]
        column = values['n']
        return [{'size': len(column), 'total': int(sum(column))}]
    with RunContext.start(tmp_path / 'run'), _local_execution():
        result = data.read_json(str(source)).map_batches(batch, batch_size=4, batch_format=batch_format).limit(2).take_all(max_rows=1_000_000, max_bytes=1024**3)
        assert result == [{'size': 4, 'total': 6}, {'size': 4, 'total': 22}]


def test_public_multifile_json_each_split_read_once(tmp_path):
    import json
    files = [tmp_path / 'a.json', tmp_path / 'b.jsonl']
    files[0].write_text(json.dumps([{'n': 0}, {'n': 1}]))
    files[1].write_text('{"n": 2}\n{"n": 3}\n')
    with RunContext.start(tmp_path / 'run'), _local_execution():
        rows = data.read_json([str(p) for p in files], include_paths=True).take_all(max_rows=1_000_000, max_bytes=1024**3)
        assert sorted(row['n'] for row in rows) == [0, 1, 2, 3]
        assert all(row['path'] == str(files[row['n'] // 2]) for row in rows)


def test_public_async_lifecycle_same_loop_and_cleanup(tmp_path):
    import asyncio
    closed = str(tmp_path / 'closed')
    class Actor:
        async def astart(self):
            self.loop = asyncio.get_running_loop()
            self.task = asyncio.create_task(asyncio.sleep(3600))
        async def __call__(self, row):
            assert asyncio.get_running_loop() is self.loop
            assert not self.task.cancelled()
            await asyncio.sleep(.001)
            return [] if row['n'] == 0 else [{'n': row['n']}, {'n': row['n'] * 10}]
        async def aclose(self):
            assert asyncio.get_running_loop() is self.loop
            self.task.cancel()
            try:
                await self.task
            except asyncio.CancelledError:
                pass
            Path(closed).write_text('closed')
    with RunContext.start(tmp_path / 'run'), _local_execution():
        rows = data.from_items([{'n': 0}, {'n': 1}, {'n': 2}]).flat_map(Actor).take_all(max_rows=1_000_000, max_bytes=1024**3)
        assert rows == [{'n': 1}, {'n': 10}, {'n': 2}, {'n': 20}]
    assert Path(closed).read_text() == 'closed'


def test_private_actor_state_resumes_at_committed_prefix(tmp_path, monkeypatch):
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    class Counter:
        def __init__(self):
            self._count = 0
        def __call__(self, row):
            self._count += 1
            return {'n': row['n'], 'ordinal': self._count}
    def pipeline():
        return data.from_items([{'n': i} for i in range(12)]).map(Counter)
    class Interrupted(Exception):
        pass
    pump = DataflowExecution.pump
    def interrupt(ex, **kwargs):
        result = pump(ex, **kwargs)
        if ex._restore_image is not None and not ex._restore_image.cut.final:
            raise Interrupted()
        return result
    with pytest.raises(Interrupted):
        with RunContext.start(tmp_path / 'run', limits={'checkpoint_rows': 3}) as run, _local_execution():
            ref = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(DataflowExecution, 'pump', interrupt)
                pipeline().take_all(max_rows=1_000_000, max_bytes=1024**3)
    with RunContext.resume(ref), _local_execution():
        assert pipeline().take_all(max_rows=1_000_000, max_bytes=1024**3) == [{'n': i, 'ordinal': i + 1} for i in range(12)]


def test_resource_actor_partial_resume_rejects_before_any_new_call(tmp_path, monkeypatch):
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    log = str(tmp_path / 'calls')
    class ResourceActor:
        def __init__(self):
            import threading
            self.lock = threading.Lock()
        def __call__(self, row):
            with open(log, 'a') as stream:
                stream.write(str(row['n']) + '\n')
            return row
    def pipeline():
        return data.from_items([{'n': i} for i in range(12)]).map(ResourceActor)
    class Interrupted(Exception):
        pass
    pump = DataflowExecution.pump
    def interrupt(ex, **kwargs):
        result = pump(ex, **kwargs)
        if ex._restore_image is not None and not ex._restore_image.cut.final:
            raise Interrupted()
        return result
    with pytest.raises(Interrupted):
        with RunContext.start(tmp_path / 'run', limits={'checkpoint_rows': 3}) as run, _local_execution():
            ref = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(DataflowExecution, 'pump', interrupt)
                pipeline().count().take(1)[0]['count']
    first_attempt = Path(log).read_bytes()
    with pytest.raises(RecoveryContractError, match='attempt-only'):
        with RunContext.resume(ref), _local_execution():
            pipeline().count().take(1)[0]['count']
    assert Path(log).read_bytes() == first_attempt


def test_logical_limit_stops_unbounded_source_and_commits_native_output(tmp_path):
    import lance
    closed = str(tmp_path / 'source-closed')
    def rows():
        try:
            for i in range(10000):
                if i >= 500:
                    raise AssertionError('limit failed to stop upstream admission')
                yield {'n': i}
        finally:
            Path(closed).write_text('closed')
    with RunContext.start(tmp_path / 'run', limits={'timeout_s': 30}) as run, _local_execution():
        receipt = run_lance_write(data.from_iter(rows).map(lambda r: r).limit(3), LanceWriteSpec(str(tmp_path / 'out.lance'), mode='create'))
        assert receipt.written_rows == 3
        assert run.journal.execution_commits('action-1')[-1]['status'] == 'acked'
    assert lance.dataset(str(tmp_path / 'out.lance')).to_table().to_pylist() == [{'n': 0}, {'n': 1}, {'n': 2}]
    assert Path(closed).read_text() == 'closed'


def test_limit_branch_keeps_shared_prefix_alive_for_other_consumer(tmp_path):
    log = str(tmp_path / 'prefix-calls')
    def shared(row):
        with open(log, 'a') as stream:
            stream.write(str(row['n']) + '\n')
        return row
    with RunContext.start(tmp_path / 'run'), _local_execution():
        prefix = data.from_items([{'n': i} for i in range(6)]).map(shared)
        rows = prefix.limit(2).union(prefix.filter(lambda r: r['n'] % 2 == 0), ordered=True).take_all(max_rows=1_000_000, max_bytes=1024**3)
    assert [r['n'] for r in rows] == [0, 1, 0, 2, 4]
    assert list(map(int, Path(log).read_text().splitlines())) == list(range(6))


def test_run_stream_uses_real_workers_and_commit_with_driver_hooks(tmp_path):
    import asyncio
    import os
    driver = os.getpid()
    progress, drained = [], []
    async def worker(row):
        await asyncio.sleep(.001)
        assert os.getpid() != driver
        return row
    async def report(stats):
        assert os.getpid() == driver
        progress.append(stats.emitted)
    with RunContext.start(tmp_path / 'run') as run, _local_execution():
        stats = run_stats(data.from_items(_rows()).map(worker), on_progress=report, on_drain=drained.append)
        assert stats.emitted == 6
        assert run.journal.execution_commits('action-1')[-1]['status'] == 'acked'
        assert run.journal.source_binding('action-1-dataflow-sealed')
    assert drained == [stats] and progress


def _recovery_image(run, fact):
    from demiflow.execution.storage.state_artifacts import StateArtifacts
    from demiflow.execution.contracts.dataflow_codec import decode_wire_document
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    bounds = load_execution_plan(run.directory, fact['action_id'])['physical'].bounds
    carrier = StateArtifacts(run).read(fact['prepared']['state']['dataflow-cut-v3'])
    return decode_wire_document(carrier['image'], type_name='RecoveryImage', bounds=bounds)
