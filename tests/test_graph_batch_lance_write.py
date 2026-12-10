"""Normal Dataset writes over the fixed original batch protocol."""
from demiflow.execution import ExecutionConfig
from pathlib import Path

import pyarrow as pa
import pytest

from demiflow import data
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.lance.model import LanceWriteSpec

lance = pytest.importorskip('lance')
_SCHEMA = pa.schema([('id', pa.int64())])


@pytest.fixture(autouse=True)
def legacy_checkpoint_history(monkeypatch):
    from _checkpoint_protocol_fixtures import select_legacy_checkpoint
    select_legacy_checkpoint(monkeypatch)


def _check_batch(row, *, uri):
    import lance
    visible = lance.dataset(uri).to_table().column('id').to_pylist()
    if row['id'] not in visible:
        raise AssertionError('Original batch must be visible before downstream delivery')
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
    spec = LanceWriteSpec(uri, mode='create', schema=_SCHEMA, commit_scope='batch')
    with RunContext.start(tmp_path / 'run', limits={'memory_bytes': 512*1024**2}, execution=ExecutionConfig(
            workers=3, worker_mode=worker_mode, batch_rows=2, memory_bytes=512*1024**2)) as run:
        graph = data.range(5).write(spec, mode='create')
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
    spec = LanceWriteSpec(uri, mode=mode, schema=_SCHEMA, expected_version=None if mode == 'create' else 1, commit_scope='batch')
    with RunContext.start(tmp_path / 'run', limits={'memory_bytes': 512*1024**2}, execution=ExecutionConfig(
            workers=2, worker_mode='thread', batch_rows=2, memory_bytes=512*1024**2)) as run:
        assert data.range(count).write(spec, mode=mode).take_all(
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
    spec = LanceWriteSpec(uri, mode='create', schema=_SCHEMA, commit_scope='batch')
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(workers=2, worker_mode='thread')) as run:
        assert data.range(5).write(spec, mode='create').take(0) == []
        with run.journal._connection() as db:
            assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_commit_scopes'").fetchone()
    assert not Path(uri).exists()


@pytest.mark.parametrize('count', [0, 4])
def test_finished_write_allows_exact_repeat_but_rejects_new_ordinal(tmp_path, monkeypatch, count):
    from dataclasses import replace
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.contracts.recovery_contract import document
    from demiflow.execution.journal.dataflow_stage_facts import stream_scope
    from demiflow.execution.outputs.lance_sink import _BatchSink
    from demiflow.execution.outputs.write_operator import GraphWriteService, _invocation, write_scope_id
    from demiflow.operator_llm.journal import request_key

    uri = str(tmp_path / 'table.lance')
    target = LanceWriteSpec(uri, mode='create', schema=_SCHEMA, commit_scope='batch')
    original = GraphWriteService.request
    observed = []

    def no_target_call(*args, **kwargs):
        pytest.fail('A new ordinal after finish must never open the original target publication methods')

    def try_new_ordinal(service, command, record, *, lease, work_id=None, partition_id=None):
        reply = original(service, command, record, lease=lease, work_id=work_id,
                         partition_id=partition_id)
        original_scope = stream_scope(service.run.journal, service.action.action_id, command.operation_id)
        if not original_scope['batch']['finish']:
            return reply
        head = lance.dataset(uri).version
        scopes = _commit_scopes(service.run)

        body = thaw_json(record)
        body['ordinal'] += 1
        body['invocation'] = _invocation(command.node_id, body['work_id'], body['ordinal'])
        operation = write_scope_id(service.action.action_id, command.node_id, body['work_id'], body['ordinal'])
        raw = document(body, service.bounds.max_control_bytes)
        ref = service.store.put(iter((raw,)), max_bytes=len(raw), media_type='application/json')
        later = replace(command, operation_id=operation, request_key=request_key(body), request_ref=ref)
        with monkeypatch.context() as patch:
            for method in ('prepare', 'commit'):
                patch.setattr(_BatchSink, method, no_target_call)
            assert original(service, command, record, lease=lease, work_id=work_id,
                            partition_id=partition_id) == reply
            patch.setattr(_BatchSink, 'inspect', no_target_call)
            with pytest.raises(DataflowError, match='completed batch writer') as denied:
                original(service, later, body, lease=lease, work_id=work_id,
                         partition_id=partition_id)
        assert denied.value.code == 'FENCED'
        assert stream_scope(service.run.journal, service.action.action_id, operation) is None
        assert _commit_scopes(service.run) == scopes and lance.dataset(uri).version == head
        observed.append((len(scopes), head, original_scope['no_effect'] is not None))
        return reply

    monkeypatch.setattr(GraphWriteService, 'request', try_new_ordinal)
    with RunContext.start(tmp_path / 'run', limits={'memory_bytes': 512 * 1024**2}, execution=ExecutionConfig(
            workers=2, worker_mode='thread', batch_rows=2, memory_bytes=512 * 1024**2)) as run:
        assert data.range(count).write(target, mode='create').take_all(
            max_rows=count + 1, max_bytes=65536) == [{'id': number} for number in range(count)]
    assert observed == [(count // 2 + 1, max(1, count // 2), count != 0)]


def _trace_row(row, *, path):
    with open(path, 'a') as trace:
        trace.write(str(row['id']) + '\n')
    return row


def _slow_trace_row(row, *, path):
    from time import sleep
    sleep(.06)
    return _trace_row(row, path=path)


@pytest.mark.parametrize('mode,selected', [('create', True), ('overwrite', True),
                                         ('overwrite', False), ('append', False)])
def test_selected_batch_recovery_keeps_no_effect_and_native_chain(tmp_path, monkeypatch, mode, selected):
    from demiflow.execution.checkpoint import commit
    import json
    uri = str(tmp_path / 'table.lance')
    original_schema = pa.schema([('id', pa.int64()), ('kept', pa.string())],
                                metadata={b'owner': b'original'})
    if mode != 'create':
        lance.write_dataset(pa.Table.from_pylist([{'id': 99, 'kept': 'old'}], schema=original_schema), uri)
    schema = original_schema if mode == 'append' else _SCHEMA
    spec = LanceWriteSpec(uri, mode=mode, schema=schema,
                         expected_version=None if mode == 'create' else 1, commit_scope='batch')

    def plan():
        return data.range(4).write(spec, mode=mode,
            when=lambda row: selected and row['id'] % 2 == 1, output_ref='snapshot')

    def fail(where, commit_id):
        if where != 'after_prepared':
            return
        with run.journal._connection() as db:
            if not db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_commit_scopes'").fetchone():
                return
            item = db.execute('SELECT s.declaration FROM runtime_commit_scopes s JOIN runtime_commits c '
                'ON s.scope_id=c.action_id WHERE c.commit_id=?', (commit_id,)).fetchone()
        if item is not None and json.loads(item[0])['request']['ordinal'] == 2:
            raise RuntimeError('selected original batch interrupted')

    with pytest.raises(RuntimeError, match='selected original batch'), RunContext.start(tmp_path / 'run', execution=ExecutionConfig(workers=2, worker_mode='thread', batch_rows=1)) as run:
        ref = run.ref
        with monkeypatch.context() as patch:
            patch.setattr(commit, 'fault_point', fail)
            plan().take_all(max_rows=4, max_bytes=65536)
    before = _commit_scopes(run)
    with RunContext.resume(ref, execution=ExecutionConfig(workers=2, worker_mode='thread', batch_rows=1)) as run:
        result = plan().take_all(max_rows=4, max_bytes=65536)
    assert [row['id'] for row in result] == list(range(4))
    assert [('snapshot' in row) for row in result] == [False, selected, False, selected]
    after = _commit_scopes(run)
    assert [(fact['commit_id'], fact['prepared']) for fact in after[:3]] == [
        (fact['commit_id'], fact['prepared']) for fact in before]
    assert all(fact['status'] == 'acked' for fact in after)
    current = lance.dataset(uri)
    assert current.to_table()['id'].to_pylist() == ([99] if mode == 'append' else [1, 3] if selected else [])
    if mode == 'overwrite':
        assert current.schema == original_schema
        assert current.schema.metadata == original_schema.metadata
        assert current.to_table()['kept'].to_pylist() == ([None, None] if selected else [])
    assert current.version == (2 if mode == 'create' or mode == 'overwrite' and not selected
                               else 3 if mode == 'overwrite' else 1)


def test_resume_on_original_cut_uses_confirmed_batch_prefix(tmp_path, monkeypatch):
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.contracts import state_codec
    from demiflow.execution.kernels.operator import IMAGE_MEDIA_TYPE

    uri = str(tmp_path / 'table.lance')
    lines = tmp_path / 'calls'
    spec = LanceWriteSpec(uri, mode='create', schema=_SCHEMA, commit_scope='batch')
    limits = dict(memory_bytes=512*1024**2, checkpoint_rows=2, checkpoint_interval_ms=60000)
    original = DataflowCheckpointCoordinator.commit

    class Interrupted(RuntimeError):
        pass

    def plan():
        return data.range(16).map(_slow_trace_row, fn_kwargs={'path': str(lines)}).write(
            spec, mode='create')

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

    with pytest.raises(Interrupted), RunContext.start(tmp_path / 'run', limits=limits, execution=ExecutionConfig(
            workers=2, worker_mode='thread', batch_rows=2, memory_bytes=limits['memory_bytes'])) as run:
        ref = run.ref
        with monkeypatch.context() as patch:
            patch.setattr(DataflowCheckpointCoordinator, 'commit', stop_at_original_boundary)
            plan().take_all(max_rows=16, max_bytes=65536)
    before = lance.dataset(uri).to_table().column('id').to_pylist()
    assert 0 < len(before) < 16
    with RunContext.resume(ref, execution=ExecutionConfig(
            workers=2, worker_mode='thread', batch_rows=2, memory_bytes=limits['memory_bytes'])) as run:
        assert plan().take_all(max_rows=16, max_bytes=65536) == [{'id': value} for value in range(16)]
        scopes = _commit_scopes(run)
        assert all(fact['status'] == 'acked' for fact in scopes)
    assert lance.dataset(uri).version == 8
    assert lance.dataset(uri).to_table().column('id').to_pylist() == list(range(16))
    calls = lines.read_text().splitlines()
    assert all(calls.count(str(number)) == 1 for number in before)


@pytest.mark.parametrize('competing_write', [False, True])
def test_failed_next_batch_reuses_original_publication_and_rejects_foreign_effect(tmp_path, monkeypatch, competing_write):
    from demiflow.execution.checkpoint import commit
    from demiflow.execution.contracts.dataflow_errors import DataflowError

    uri = str(tmp_path / 'table.lance')
    lines = tmp_path / 'calls'
    spec = LanceWriteSpec(uri, mode='create', schema=_SCHEMA, commit_scope='batch')
    # Residency must yield on a real input wait, before the old 60s trigger.
    limits = dict(memory_bytes=512*1024**2, checkpoint_rows=1000, checkpoint_interval_ms=60000, timeout_s=45)

    def plan():
        return data.range(5).map(_trace_row, fn_kwargs={'path': str(lines)}).write(
            spec, mode='create')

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
            tmp_path / 'run', limits=limits, execution=ExecutionConfig(
                workers=2, worker_mode='thread', batch_rows=2, memory_bytes=limits['memory_bytes'])) as run:
        ref = run.ref
        with monkeypatch.context() as patch:
            patch.setattr(commit, 'fault_point', fail)
            plan().take_all(max_rows=5, max_bytes=65536)
    before = lines.read_bytes()
    assert lance.dataset(uri).version == 1
    assert lance.dataset(uri).to_table().column('id').to_pylist() == [0, 1]
    if competing_write:
        lance.write_dataset(pa.table({'id': [100]}), uri, mode='append')
    if competing_write:
        with pytest.raises(DataflowError) as failure, RunContext.resume(ref, execution=ExecutionConfig(
                workers=2, worker_mode='thread', batch_rows=2, memory_bytes=limits['memory_bytes'])) as run:
            plan().take_all(max_rows=5, max_bytes=65536)
        assert failure.value.code == 'UNKNOWN_EFFECT'
        assert lines.read_bytes() == before
        assert lance.dataset(uri).version == 2
        assert [fact['status'] for fact in _commit_scopes(run)] == ['acked', 'prepared']
    else:
        original = _commit_scopes(run)
        with RunContext.resume(ref, execution=ExecutionConfig(
                workers=2, worker_mode='thread', batch_rows=2, memory_bytes=limits['memory_bytes'])) as run:
            assert plan().take_all(max_rows=5, max_bytes=65536) == [{'id': i} for i in range(5)]
        final = _commit_scopes(run)
        # D14 permits upstream recomputation outside a parent cut. The original
        # prepared body, commit IDs and successful prefix cannot be replaced.
        assert [(fact['commit_id'], fact['prepared']) for fact in final[:2]] == [
            (fact['commit_id'], fact['prepared']) for fact in original]
        assert all(fact['status'] == 'acked' for fact in final)
        assert lance.dataset(uri).version == 3
        assert lance.dataset(uri, version=1).to_table().column('id').to_pylist() == [0, 1]
        assert lance.dataset(uri).to_table().column('id').to_pylist() == list(range(5))


@pytest.mark.parametrize('damage', [None, 'receipt', 'prepared_batch', 'prepared_finish'])
def test_cold_resume_keeps_an_acknowledged_finished_write_while_other_work_continues(
        tmp_path, monkeypatch, damage):
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.outputs.lance_sink import _BatchSink
    from dataclasses import replace
    from demiflow.execution.scheduler import native_limits

    class Interrupted(Exception):
        pass

    resolve = native_limits.resolve_runtime_policy
    def unfused(*args, **kwargs):
        policy, bounds = resolve(*args, **kwargs)
        return replace(policy, fusion=False), bounds
    monkeypatch.setattr(native_limits, 'resolve_runtime_policy', unfused)
    uri = str(tmp_path / 'table.lance')
    target = LanceWriteSpec(uri, mode='create', schema=_SCHEMA, commit_scope='batch')
    scope = dict(workers=10, worker_mode='thread', batch_rows=2, memory_bytes=512 * 1024**2)
    first = []
    accepted = DataflowExecution._accept_work_completion
    finished = DataflowExecution._finish_publication
    prepares = DataflowExecution._prepare_launch
    complete_inputs = WorkerGraphRunner._advance_input_completions

    def hold_terminal_finish(runner, **kwargs):
        # Keep a real downstream work unfinished until this attempt's cut.
        # Without this scheduling barrier the six-row graph may finish all
        # workers before the requested checkpoint, yielding only a final cut.
        if runner.e._node_specs and all(node.kind == 'terminal' for node in runner.e._node_specs.values()):
            return 0
        return complete_inputs(runner, **kwargs)

    def pipeline():
        # A local callback loads only its original business dependencies;
        # the containing pytest module is not an inline business program.
        def check_batch(row, *, uri):
            import lance
            if row['id'] not in lance.dataset(uri).to_table().column('id').to_pylist():
                raise AssertionError('Original batch must be visible before downstream delivery')
            return row
        return data.range(6).write(target, mode='create').map(
            check_batch, fn_kwargs={'uri': uri}, execution='inline')

    def write_occurrence(execution):
        return next(node.occurrence_id for node in execution._graph.nodes if node.kernel.kind == 'WriteOp')

    def write_stage(execution):
        occurrence = write_occurrence(execution)
        return next(stage for stage in execution._physical.stages if occurrence in stage.occurrences)

    def observe_completion(execution, event):
        accepted(execution, event)
        stage = write_stage(execution)
        member = execution._pending_completions[event.work_id]['completion']
        if member.stage_id == stage.stage_id:
            execution.request_checkpoint()

    def interrupt_after_write(execution, image):
        stage = write_stage(execution)
        work_id = compute_whole_work_id(execution._action.action_id,
            execution._physical.plan_revision, stage.stage_id, stage.partitions[0])
        whole_count = sum(len(item.partitions) for item in execution._physical.stages)
        if work_id in image.completed_work and len(image.completed_work) < whole_count and not image.cut.final:
            first.append(image)
            raise Interrupted
        return finished(execution, image)

    with pytest.raises(Interrupted), RunContext.start(tmp_path / 'run',
            limits={'memory_bytes': scope['memory_bytes'], 'checkpoint_interval_ms': 60000, 'timeout_s': 45}, execution=ExecutionConfig(**scope)) as run:
        ref = run.ref
        with monkeypatch.context() as patch:
            patch.setattr(DataflowExecution, '_accept_work_completion', observe_completion)
            patch.setattr(DataflowExecution, '_finish_publication', interrupt_after_write)
            patch.setattr(WorkerGraphRunner, '_advance_input_completions', hold_terminal_finish)
            pipeline().take_all(max_rows=128, max_bytes=256 * 1024)
    original = _commit_scopes(run)
    assert len(first) == 1
    assert lance.dataset(uri).version == 3

    def verify_launch(execution, lease, stage, *, deadline_ms):
        assert stage.stage_id != write_stage(execution).stage_id
        return prepares(execution, lease, stage, deadline_ms=deadline_ms)

    def no_write(*args, **kwargs):
        pytest.fail('An already confirmed Write must not prepare or publish a second time')

    recorded = original
    if damage == 'receipt':
        import json
        fact = original[0]
        marker = tmp_path / 'run' / 'materializations' / fact['action_id'] / 'lance' / (
                fact['commit_id'] + '.receipt.json')
        saved = json.loads(marker.read_bytes())
        saved['data']['input_rows'] += 1
        marker.write_text(json.dumps(saved))
        with pytest.raises(DataflowError) as corrupt, RunContext.resume(
                ref, execution=ExecutionConfig(**scope)) as run:
            with monkeypatch.context() as patch:
                patch.setattr(DataflowExecution, '_prepare_launch', no_write)
                patch.setattr(_BatchSink, 'prepare', no_write)
                patch.setattr(_BatchSink, 'commit', no_write)
                pipeline().take_all(max_rows=128, max_bytes=256 * 1024)
        assert corrupt.value.code == 'CORRUPT_ARTIFACT'
        assert _commit_scopes(run) == original and lance.dataset(uri).version == 3
        return
    if damage is not None:
        # A prepared scope with an original native receipt must reconcile
        # before parent recovery. Inspection does not repeat the write.
        import sqlite3
        index = 1 if damage == 'prepared_batch' else len(original) - 1
        fact = original[index]
        with sqlite3.connect(tmp_path / 'run' / 'run.sqlite') as db:
            db.execute("UPDATE runtime_commits SET status='prepared' WHERE commit_id=?", (fact['commit_id'],))
        recorded = [dict(item, status='prepared') if i == index else item for i, item in enumerate(original)]

    with RunContext.resume(ref, execution=ExecutionConfig(**scope)) as run:
        old = _commit_scopes(run)
        assert old == recorded and len(old) == 4 and _receipt(old[-1])['no_effect']['reason'] == 'finish'
        with monkeypatch.context() as patch:
            patch.setattr(DataflowExecution, '_prepare_launch', verify_launch)
            patch.setattr(_BatchSink, 'prepare', no_write)
            patch.setattr(_BatchSink, 'commit', no_write)
            rows = pipeline().take_all(max_rows=128, max_bytes=256 * 1024)
        assert [row['id'] for row in rows] == list(range(6))
        assert _commit_scopes(run) == original
    assert lance.dataset(uri).version == 3
