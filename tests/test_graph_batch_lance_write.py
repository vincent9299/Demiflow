"""Normal Dataset writes over the fixed original batch protocol."""
from pathlib import Path

import pyarrow as pa
import pytest

from demiflow import data
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.lance.model import LanceWriteSpec

lance = pytest.importorskip('lance')
_SCHEMA = pa.schema([('id', pa.int64())])


def _check_batch(row, *, uri):
    visible = lance.dataset(uri).to_table().column('id').to_pylist()
    assert row['id'] in visible
    return row


def _commit_scopes(run):
    with run.journal._connection() as db:
        ids = [row[0] for row in db.execute(
            "SELECT scope_id FROM runtime_commit_scopes ORDER BY json_extract(declaration,'$.request.ordinal')")]
    return [run.journal.latest_execution_commit(key) for key in ids]


def _receipt(fact):
    result, = fact['receipts'].values()
    return result['data']


@pytest.mark.parametrize('worker_mode', ['thread', 'process'])
def test_create_prefix_uses_one_cas_per_fixed_batch(tmp_path, worker_mode):
    uri = str(tmp_path / 'table.lance')
    spec = LanceWriteSpec(uri, mode='create', schema=_SCHEMA)
    with RunContext.start(tmp_path / 'run', limits={'memory_bytes': 512*1024**2}) as run, data.local_execution(
            workers=3, worker_mode=worker_mode, batch_rows=2, memory_bytes=512*1024**2):
        graph = data.range(5).write(spec, mode='create', commit_scope='batch')
        assert not Path(uri).exists()
        if worker_mode == 'thread':
            graph = graph.map(_check_batch, fn_kwargs={'uri': uri})
        assert graph.take_all(max_rows=5, max_bytes=65536) == [{'id': i} for i in range(5)]
        scopes = _commit_scopes(run)
    assert all(fact['status'] == 'acked' for fact in scopes)
    receipts = [_receipt(fact) for fact in scopes]
    assert [item['native']['data']['committed_version'] for item in receipts[:-1]] == [1, 2, 3]
    assert [item['native']['data']['input_rows'] for item in receipts[:-1]] == [2, 2, 1]
    assert receipts[-1]['reference'] == {'uri': uri, 'version': 3}
    assert receipts[-1]['no_effect']['reason'] == 'finish'
    assert receipts[-1]['native'] == receipts[-2]['native']
    assert lance.dataset(uri, version=1).to_table().column('id').to_pylist() == [0, 1]
    assert lance.dataset(uri, version=2).to_table().column('id').to_pylist() == [0, 1, 2, 3]
    assert lance.dataset(uri).version == 3


@pytest.mark.parametrize('mode,count,head', [
    ('create', 0, 1), ('append', 0, 1), ('append', 3, 3), ('overwrite', 0, 2), ('overwrite', 3, 3),
])
def test_empty_and_initial_overwrite_keep_the_original_scope(tmp_path, mode, count, head):
    uri = str(tmp_path / 'table.lance')
    if mode != 'create':
        lance.write_dataset(pa.table({'id': [100]}), uri)
    spec = LanceWriteSpec(uri, mode=mode, schema=_SCHEMA, expected_version=None if mode == 'create' else 1)
    with RunContext.start(tmp_path / 'run', limits={'memory_bytes': 512*1024**2}) as run, data.local_execution(
            workers=2, worker_mode='thread', batch_rows=2, memory_bytes=512*1024**2):
        assert data.range(count).write(spec, mode=mode, commit_scope='batch').take_all(
            max_rows=count, max_bytes=65536) == [{'id': value} for value in range(count)]
        scopes = _commit_scopes(run)
    current = lance.dataset(uri)
    assert current.version == head
    assert current.to_table().column('id').to_pylist() == ([100] if mode == 'append' else []) + list(range(count))
    assert all(fact['status'] == 'acked' for fact in scopes)
    if mode == 'append' and count == 0:
        assert _receipt(scopes[0])['no_effect']['reason'] == 'finish'
    else:
        assert _receipt(scopes[0])['native']['data']['written_rows'] == min(2, count)
    if count and mode == 'overwrite':
        assert lance.dataset(uri, version=2).to_table().column('id').to_pylist() == [0, 1]
        assert lance.dataset(uri, version=1).to_table().column('id').to_pylist() == [100]


def test_zero_take_leaves_the_batch_target_untouched(tmp_path):
    uri = str(tmp_path / 'table.lance')
    spec = LanceWriteSpec(uri, mode='create', schema=_SCHEMA)
    with RunContext.start(tmp_path / 'run') as run, data.local_execution(workers=2, worker_mode='thread'):
        assert data.range(5).write(spec, mode='create', commit_scope='batch').take(0) == []
        with run.journal._connection() as db:
            assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_commit_scopes'").fetchone()
    assert not Path(uri).exists()


def _trace_row(row, *, path):
    with open(path, 'a') as trace:
        trace.write(str(row['id']) + '\n')
    return row


def _slow_trace_row(row, *, path):
    from time import sleep
    sleep(.06)
    return _trace_row(row, path=path)


def test_resume_on_original_cut_uses_confirmed_batch_prefix(tmp_path, monkeypatch):
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.contracts import state_codec
    from demiflow.execution.kernels.operator import IMAGE_MEDIA_TYPE

    uri = str(tmp_path / 'table.lance')
    lines = tmp_path / 'calls'
    spec = LanceWriteSpec(uri, mode='create', schema=_SCHEMA)
    limits = dict(memory_bytes=512*1024**2, checkpoint_rows=2, checkpoint_interval_ms=60000)
    original = DataflowCheckpointCoordinator.commit

    class Interrupted(RuntimeError):
        pass

    def plan():
        return data.range(16).map(_slow_trace_row, fn_kwargs={'path': str(lines)}).write(
            spec, mode='create', commit_scope='batch')

    def stop_at_original_boundary(coordinator, *args, **kwargs):
        image = original(coordinator, *args, **kwargs)
        if not image.cut.final:
            bound = coordinator._physical.bounds
            for contribution in image.contributions:
                for ref in contribution.operator_states.values():
                    if ref.media_type != IMAGE_MEDIA_TYPE:
                        continue
                    raw = b''.join(coordinator._store.read(ref, max_bytes=bound.max_state_bytes))
                    state = state_codec.loads(raw, max_bytes=bound.max_state_bytes)
                    if state.get('batch_ordinal', 0):
                        raise Interrupted('original parent cut covers a written batch')
        return image

    with pytest.raises(Interrupted), RunContext.start(tmp_path / 'run', limits=limits) as run, data.local_execution(
            workers=2, worker_mode='thread', batch_rows=2, memory_bytes=limits['memory_bytes']):
        ref = run.ref
        with monkeypatch.context() as patch:
            patch.setattr(DataflowCheckpointCoordinator, 'commit', stop_at_original_boundary)
            plan().take_all(max_rows=16, max_bytes=65536)
    before = lance.dataset(uri).to_table().column('id').to_pylist()
    assert 0 < len(before) < 16
    with RunContext.resume(ref) as run, data.local_execution(
            workers=2, worker_mode='thread', batch_rows=2, memory_bytes=limits['memory_bytes']):
        assert plan().take_all(max_rows=16, max_bytes=65536) == [{'id': value} for value in range(16)]
        scopes = _commit_scopes(run)
        assert all(fact['status'] == 'acked' for fact in scopes)
    assert lance.dataset(uri).version == 8
    assert lance.dataset(uri).to_table().column('id').to_pylist() == list(range(16))
    calls = lines.read_text().splitlines()
    assert all(calls.count(str(number)) == 1 for number in before)


@pytest.mark.parametrize('competing_write', [False, True])
def test_failed_next_batch_retains_original_prefix_without_recalculation(tmp_path, monkeypatch, competing_write):
    from demiflow.execution.checkpoint import commit
    from demiflow.execution.contracts.dataflow_errors import DataflowError

    uri = str(tmp_path / 'table.lance')
    lines = tmp_path / 'calls'
    spec = LanceWriteSpec(uri, mode='create', schema=_SCHEMA)
    limits = dict(memory_bytes=512*1024**2, checkpoint_rows=1000, checkpoint_interval_ms=60000)

    def plan():
        return data.range(5).map(_trace_row, fn_kwargs={'path': str(lines)}).write(
            spec, mode='create', commit_scope='batch')

    def fail(where, commit_id):
        if where == 'after_prepared':
            with run.journal._connection() as db:
                if not db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_commit_scopes'").fetchone():
                    return
                scope = db.execute("SELECT s.declaration FROM runtime_commit_scopes s JOIN runtime_commits c "
                    "ON s.scope_id=c.action_id WHERE c.commit_id=?", (commit_id,)).fetchone()
            if scope is not None and '"ordinal":1' in scope[0]:
                raise RuntimeError('fault before second original publication')

    with pytest.raises(RuntimeError, match='fault before second original publication'), RunContext.start(
            tmp_path / 'run', limits=limits) as run, data.local_execution(
                workers=2, worker_mode='thread', batch_rows=2, memory_bytes=limits['memory_bytes']):
        ref = run.ref
        with monkeypatch.context() as patch:
            patch.setattr(commit, 'fault_point', fail)
            plan().take_all(max_rows=5, max_bytes=65536)
    before = lines.read_bytes()
    assert lance.dataset(uri).version == 1
    assert lance.dataset(uri).to_table().column('id').to_pylist() == [0, 1]
    if competing_write:
        lance.write_dataset(pa.table({'id': [100]}), uri, mode='append')
    with pytest.raises(DataflowError) as failure, RunContext.resume(ref) as run, data.local_execution(
            workers=2, worker_mode='thread', batch_rows=2, memory_bytes=limits['memory_bytes']):
        plan().take_all(max_rows=5, max_bytes=65536)
    assert failure.value.code == ('UNKNOWN_EFFECT' if competing_write else 'INCOMPATIBLE_HISTORY')
    assert lines.read_bytes() == before
    assert lance.dataset(uri).version == 1 + int(competing_write)
    assert [fact['status'] for fact in _commit_scopes(run)] == ['acked', 'prepared']
