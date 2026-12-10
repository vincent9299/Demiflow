"""Actual independent durable phase rotation on the original worker budget."""
import json
import pytest
from demiflow import data
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from test_operator_checkpoint_execution import operator_store_capability
from test_operator_checkpoint_remote import independent_unfused


def test_source_wait_keeps_quiet_owner_without_empty_resume_or_plan_recheck(
        tmp_path, monkeypatch, operator_store_capability):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.contracts.execution_shares import ShareWait
    from demiflow.execution.scheduler.execution_shares import ExecutionShareState
    from test_operator_checkpoint_file_sources import limits
    from test_operator_checkpoint_finite_reader import force_original_finite_edges
    force_original_finite_edges(monkeypatch)
    lease = ExecutionShareState.lease_source_window
    capacity = dataflow.DataflowExecution._ensure_checkpoint_capacity
    resume = dataflow.DataflowExecution._resume_endpoint
    waits, empty, checked = [], [], []
    def blocked(owner, binding, *, operation_id, desired_rows, desired_bytes):
        if operation_id > 1 and len(waits) < 8:
            waits.append(operation_id)
            return ShareWait('capacity')
        return lease(owner, binding, operation_id=operation_id,
            desired_rows=desired_rows, desired_bytes=desired_bytes)
    def ensure(owner):
        if 0 < len(waits) < 8:
            checked.append(True)
        return capacity(owner)
    def send(owner, endpoint, **kwargs):
        credit = kwargs['source_credit']
        if credit is not None and not credit['units']:
            empty.append(endpoint.worker_identity)
        return resume(owner, endpoint, **kwargs)
    monkeypatch.setattr(ExecutionShareState, 'lease_source_window', blocked)
    monkeypatch.setattr(dataflow.DataflowExecution, '_ensure_checkpoint_capacity', ensure)
    monkeypatch.setattr(dataflow.DataflowExecution, '_resume_endpoint', send)
    declared = {**limits(), 'max_batch_bytes': 32 << 20, 'max_state_bytes': 2 << 20,
                'max_control_bytes': 32 << 20}
    with RunContext.start(tmp_path / 'run', limits=declared,
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread')):
        assert data.range(7).select_columns(['id']).take_all(max_rows=10, max_bytes=1048576) == [
            {'id': index} for index in range(7)]
    assert len(waits) == 8 and not empty and not checked


def test_completed_phase_waits_for_its_original_delayed_work_release(
        tmp_path, monkeypatch, operator_store_capability):
    from demiflow.execution.action_driver import dataflow, operator_residency
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from test_checkpoint_window_sdk import separated
    separated(monkeypatch, 'durable')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_unfused)
    release = dataflow.DataflowExecution._accept_work_released
    advance = operator_residency.advance_phase
    delayed, observed = {}, []
    allowed = False
    def delay(owner, event):
        if owner._works[event.work_id].source_split_ids and not allowed:
            delayed[event.operation_id] = event.allocation_id
            raise DataflowError('CAPACITY_PENDING', 'test delays original release', retryable=True)
        return release(owner, event)
    def phase(owner):
        nonlocal allowed
        active = owner._current_work_endpoints()
        ready = (delayed and not allowed and not owner._whole_pending
            and all(key in owner._operator_parks for key in active)
            and owner._exchange.independent_phase_drained())
        if not ready:
            return advance(owner)
        original = {key: owner._endpoints[key] for key in delayed.values()}
        advance(owner)
        assert all(owner._endpoints.get(key) is endpoint for key, endpoint in original.items())
        assert all(not owner._pending_completions[event.work_id]['released']
                   for event in owner._polled_events if event.operation_id in delayed)
        observed.append(tuple(original))
        allowed = True
    monkeypatch.setattr(dataflow.DataflowExecution, '_accept_work_released', delay)
    monkeypatch.setattr(operator_residency, 'advance_phase', phase)
    with RunContext.start(tmp_path / 'run', limits={
            'memory_bytes': 768 << 20, 'max_scratch_bytes': 256 << 20,
            'max_state_bytes': 1 << 20, 'max_control_bytes': 16 << 20,
            'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'timeout_s': 90,
            'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192},
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread')) as run:
        assert data.range(7).select_columns(['id']).take_all(max_rows=7, max_bytes=1048576) == [
            {'id': i} for i in range(7)]
        assert run.journal.execution_commits('action-1')[-1]['status'] == 'acked'
    assert observed and delayed


@pytest.mark.parametrize(('mode', 'count'), [('thread', 0), ('thread', 7), ('process', 7), ('thread', 129)])
def test_one_worker_rotates_durable_phases_without_global_cut(tmp_path, monkeypatch, operator_store_capability, mode, count):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from test_checkpoint_window_sdk import separated
    separated(monkeypatch, 'durable')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_unfused)
    def forbidden(*args, **kwargs):
        raise AssertionError('Independent phase rotation requested a global cut')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    births, gaps, restore_holders = [], [], []
    original = dataflow.DataflowExecution._dispatch_work
    def observe(owner, lease, stage, work, **kwargs):
        result = original(owner, lease, stage, work, **kwargs)
        if result is not False:
            births.append((work.work_id, lease.boot_id))
            assert len(owner._endpoints) == 1
            with owner._action.context.journal._connection() as db:
                heads = [json.loads(row[0]) for row in db.execute(
                    'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
                restore_holders.append(db.execute("SELECT count(*) FROM runtime_artifact_closures "
                    "WHERE status!='released' AND json_extract(root_document,'$.media_type')="
                    "'application/vnd.demiflow.operator_work_restore.v4'").fetchone()[0])
            by_occurrence = {head['candidate']['unit']['occurrence_id']: head for head in heads}
            for edge in owner._graph.edges:
                producer, consumer = by_occurrence.get(edge.producer), by_occurrence.get(edge.consumer)
                if producer is None:
                    continue
                produced = next((item['coverage'][-1][1] for item in producer['outputs']
                    if item['stream']['edge_id'] == edge.edge_id and item['coverage']), 0)
                represented = 0 if consumer is None else next((item['represented'][-1][1]
                    for item in consumer['inputs'] if item['stream']['edge_id'] == edge.edge_id
                    and item['represented']), 0)
                gap = produced-represented
                spec = next(spec for spec in owner._physical.exchanges if spec.edge_id == edge.edge_id)
                assert gap <= min(64, spec.credit_rows)
                gaps.append(gap)
        return result
    monkeypatch.setattr(dataflow.DataflowExecution, '_dispatch_work', observe)
    with RunContext.start(tmp_path / 'run', limits={
            'memory_bytes': 768 << 20, 'max_scratch_bytes': 256 << 20,
            'max_state_bytes': 1 << 20, 'max_control_bytes': 16 << 20,
            'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'timeout_s': 150,
            'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192},
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode=mode)) as run:
        assert data.range(count).select_columns(['id']).take_all(max_rows=140, max_bytes=1048576) == [
            {'id': index} for index in range(count)]
        with run.journal._connection() as db:
            assert db.execute('SELECT count(*) FROM runtime_commits').fetchone() == (1,)
            heads = [json.loads(row[0]) for row in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
            assert len(heads) == 3 and all(head['completion'] is not None for head in heads)
    assert len({work for work, _ in births}) == 3
    if count:
        assert len(set(births)) == len(births)
    if count <= 7:
        assert len(births) == 3  # Renew original grants within each live body.
    assert gaps and max(gaps) <= 64
    if count == 129:
        # More rows than the original aggregate output-credit ceiling still
        # require physical rotation. Local saves alone no longer force it.
        assert 3 < len(births) < 40
        # One live physical work owns one selected restore carrier. The
        # carrier's bounded index/segment pages are not extra work owners.
        assert max(restore_holders) == 1


def test_phase_restore_custody_survives_driver_exit_without_cleanup(
        tmp_path, monkeypatch, operator_store_capability):
    import os
    import subprocess
    import sys
    from pathlib import Path
    from demiflow.execution.contracts.recovery_contract import RunRef
    from demiflow.execution.action_driver import dataflow
    from test_checkpoint_window_sdk import separated
    separated(monkeypatch, 'durable')
    script = '''
import json, os, sys
from pathlib import Path
import pytest
from demiflow import data
from demiflow.execution.action_driver import dataflow
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.contracts.recovery_contract import RunRef
from demiflow.execution.contracts.operator_restore import BIRTH_MEDIA
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution.journal.operator_checkpoints import OperatorCheckpointJournal
from demiflow.execution.hosts.capacity import local_capacity_domain
from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
from test_operator_checkpoint_remote import independent_unfused
from test_checkpoint_window_sdk import separated
from test_host_domain_proofs import declaration
root, window = Path(sys.argv[1]), sys.argv[2]
patch = pytest.MonkeyPatch()
separated(patch, 'durable')
dataflow.compile_physical_dataflow = independent_unfused
def forbidden(*args, **kwargs):
    raise AssertionError('Phase recovery requested global cut or recompilation')
DataflowCheckpointCoordinator.begin = forbidden
DataflowCheckpointCoordinator.recover = forbidden
retain, end = RunJournal.retain_artifact_closure, OperatorCheckpointJournal.end_recovery_selection
held = False
def killed_retain(journal, fence, reference, **kwargs):
    global held
    result = retain(journal, fence, reference, **kwargs)
    if reference.media_type == BIRTH_MEDIA:
        with journal._connection() as db:
            held = db.execute("SELECT 1 FROM runtime_operator_checkpoints WHERE "
                "json_extract(head,'$.source_cursor.next_sequence')>0 LIMIT 1").fetchone() is not None
        if held and window == 'selection':
            os._exit(73)
    return result
def killed_end(ledger, owner):
    result = end(ledger, owner)
    if held and window == 'carrier':
        os._exit(73)
    return result
RunJournal.retain_artifact_closure = killed_retain
OperatorCheckpointJournal.end_recovery_selection = killed_end
config = ExecutionConfig(workers=1, partitions=1, worker_mode='thread')
with local_capacity_domain(str(root / 'capacity'), store_capabilities=declaration(root)):
    if window == 'selection':
        context = RunContext.start(root / 'run', limits={
            'memory_bytes': 768 << 20, 'max_scratch_bytes': 256 << 20,
            'max_state_bytes': 1 << 20, 'max_control_bytes': 16 << 20,
            'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'timeout_s': 150,
            'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192}, execution=config)
    else:
        dataflow.compile_physical_dataflow = forbidden
        context = RunContext.resume(RunRef(**json.loads((root / 'ref.json').read_text())), execution=config)
    with context as run:
        (root / 'ref.json').write_text(json.dumps(dict(directory=str(run.ref.directory), run_id=run.ref.run_id)))
        data.range(7).select_columns(['id']).take_all(max_rows=10, max_bytes=1048576)
raise AssertionError('Original restore handoff was not interrupted')
'''
    checkout = Path(__file__).resolve().parents[1]
    environment = {**os.environ, 'PYTHONPATH': os.pathsep.join((str(checkout), str(checkout / 'tests')))}
    for window in ('selection', 'carrier'):
        result = subprocess.run([sys.executable, '-B', '-c', script, str(tmp_path), window],
            capture_output=True, text=True, timeout=90, env=environment, cwd=checkout)
        assert result.returncode == 73, result.stdout + result.stderr
    reference = RunRef(**json.loads((tmp_path / 'ref.json').read_text()))
    def forbidden(*args, **kwargs):
        raise AssertionError('Phase recovery tried to recompile its original plan')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    with RunContext.resume(reference,
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread')) as run:
        assert data.range(7).select_columns(['id']).take_all(max_rows=10, max_bytes=1048576) == [
            {'id': index} for index in range(7)]
        with run.journal._connection() as db:
            assert db.execute('SELECT count(*) FROM runtime_commits').fetchone() == (1,)
            assert not db.execute("SELECT 1 FROM runtime_artifact_closures WHERE status!='released' "
                "AND json_extract(root_document,'$.media_type')="
                "'application/vnd.demiflow.operator_work_restore.v4'").fetchone()


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_phase_cold_recovery_keeps_confirmed_original_paid_results(
        tmp_path, monkeypatch, operator_store_capability, mode):
    from pathlib import Path
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from test_checkpoint_window_sdk import separated
    separated(monkeypatch, 'durable')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_unfused)
    audit = str(tmp_path / 'paid.jsonl')
    def paid(row):
        import json, time, uuid
        time.sleep(0.2)  # Keep a real unfinished call while the prior result saves.
        result = dict(id=row['id'], answer=uuid.uuid4().hex)
        with open(audit, 'a') as target:
            target.write(json.dumps(result) + '\n')
        return result
    def pipeline():
        return data.range(7).map(paid, concurrency=1, node_concurrency=1)
    execution = ExecutionConfig(workers=1, partitions=1, worker_mode=mode)
    original, selected = dataflow.DataflowExecution._pump_once, []
    def interrupt(owner, **kwargs):
        result = original(owner, **kwargs)
        with owner._action.context.journal._connection() as db:
            heads = [json.loads(row[0]) for row in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
        paid_head = next((head for head in heads if ('kernel' in head or 'kernel' in head['state_refs'])
            and any(item['completed'] for item in head['inputs'])), None)
        if paid_head is not None and paid_head['completion'] is None:
            selected.append(paid_head)
            raise RuntimeError('interrupt independent low-resource phase')
        return result
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
    with pytest.raises(RuntimeError, match='independent low-resource phase'):
        with RunContext.start(tmp_path / 'run', limits={
                'memory_bytes': 768 << 20, 'max_scratch_bytes': 256 << 20,
                'max_state_bytes': 1 << 20, 'max_control_bytes': 16 << 20,
                'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'timeout_s': 150,
                'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192},
                execution=execution) as run:
            reference = run.ref
            pipeline().take_all(max_rows=10, max_bytes=1048576)
    before = [json.loads(line) for line in Path(audit).read_text().splitlines()]
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', original)
    def forbidden(*args, **kwargs):
        raise AssertionError('Independent phase recovery requested a global cut or recompilation')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    with RunContext.resume(reference, execution=execution) as run:
        rows = pipeline().take_all(max_rows=10, max_bytes=1048576)
        with run.journal._connection() as db:
            assert db.execute('SELECT count(*) FROM runtime_commits').fetchone() == (1,)
    assert sorted(row['id'] for row in rows) == list(range(7))
    after = [json.loads(line) for line in Path(audit).read_text().splitlines()]
    for head in selected:
        for item in head['inputs']:
            for start, end in item['completed']:
                for index in range(start, end):
                    saved, = [row for row in before if row['id'] == index]
                    assert [row for row in after if row['id'] == index] == [saved]
                    assert [row for row in rows if row['id'] == index] == [saved]


def test_phase_restores_saved_partial_business_batch_without_double_absorption(
        tmp_path, monkeypatch, operator_store_capability):
    import threading
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    from test_checkpoint_window_sdk import separated
    separated(monkeypatch, 'durable')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_unfused)
    def batch(rows):
        return [{'members': [row['id'] for row in rows]}]
    def pipeline():
        return data.range(11).map_batches(batch, batch_size=3, batch_format='rows')
    release = threading.Event()
    push = WorkerGraphRunner._push_node_steps
    def partial(runner, occurrence, *args, **kwargs):
        yield from push(runner, occurrence, *args, **kwargs)
        kernel = runner.e._kernels.get((occurrence, runner.partition))
        if (kernel is not None and kernel._spec.kind == 'MapBatchesOp'
                and kernel._batch_ordinal == 0 and len(kernel._batch) == 2):
            # Delay the next input at an actual safe point. Coalescing may
            # otherwise finish this tiny batch before its first saved head.
            while not release.wait(.01):
                runner.services.check_stop()
    original, saved = dataflow.DataflowExecution._pump_once, []
    def interrupt(owner, **kwargs):
        result = original(owner, **kwargs)
        with owner._action.context.journal._connection() as db:
            head = db.execute("SELECT head FROM runtime_operator_checkpoints WHERE "
                "(json_extract(head,'$.state_refs.kernel') IS NOT NULL OR json_extract(head,'$.kernel') IS NOT NULL) AND "
                "json_array_length(head,'$.inputs[0].pending')>0 LIMIT 1").fetchone()
        if head is not None:
            saved.append(json.loads(head[0]))
            raise RuntimeError('interrupt independent partial phase batch')
        return result
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
    monkeypatch.setattr(WorkerGraphRunner, '_push_node_steps', partial)
    execution = ExecutionConfig(workers=1, partitions=1, worker_mode='thread')
    with pytest.raises(RuntimeError, match='independent partial phase batch') as interrupted:
        with RunContext.start(tmp_path / 'run', limits={
                'memory_bytes': 768 << 20, 'max_scratch_bytes': 256 << 20,
                'max_state_bytes': 1 << 20, 'max_control_bytes': 16 << 20,
                'max_row_bytes': 4096, 'max_batch_bytes': 16384, 'max_output_rows': 4,
                'timeout_s': 150, 'checkpoint_unconfirmed_rows': 2,
                'checkpoint_unconfirmed_bytes': 8192}, execution=execution) as run:
            reference = run.ref
            pipeline().take_all(max_rows=10, max_bytes=1048576)
    release.set()
    monkeypatch.setattr(WorkerGraphRunner, '_push_node_steps', push)
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(10)
    assert run._lease is None, getattr(interrupted.value, '__notes__', ())
    assert saved and saved[0]['inputs'][0]['pending'] == [[0, 2]]
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', original)
    def forbidden(*args, **kwargs):
        raise AssertionError('Independent batch phase attempted global cut or recompilation')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    with RunContext.resume(reference, execution=execution) as run:
        assert pipeline().take_all(max_rows=10, max_bytes=1048576) == [
            {'members': [0, 1, 2]}, {'members': [3, 4, 5]},
            {'members': [6, 7, 8]}, {'members': [9, 10]}]
        with run.journal._connection() as db:
            assert db.execute('SELECT count(*) FROM runtime_commits').fetchone() == (1,)


def test_original_global_cut_phase_retirement_keeps_its_existing_protocol(
        tmp_path, monkeypatch, operator_store_capability):
    from demiflow.execution.action_driver import dataflow
    from test_checkpoint_window_sdk import separated
    from _checkpoint_protocol_fixtures import select_legacy_checkpoint
    select_legacy_checkpoint(monkeypatch)
    separated(monkeypatch, 'durable')
    retire, phases = dataflow.DataflowExecution._retire_phase_workers, []
    def observed(owner, keep, *, parked_images):
        assert owner._physical.operator_checkpoint is None
        phases.append(len(owner._endpoints))
        return retire(owner, keep, parked_images=parked_images)
    monkeypatch.setattr(dataflow.DataflowExecution, '_retire_phase_workers', observed)
    with RunContext.start(tmp_path / 'run', limits={
            'memory_bytes': 768 << 20, 'max_scratch_bytes': 256 << 20,
            'max_state_bytes': 1 << 20, 'max_control_bytes': 16 << 20,
            'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'timeout_s': 150,
            'checkpoint_rows': 2, 'checkpoint_interval_ms': 60000,
            'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192},
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread')) as run:
        assert data.range(7).select_columns(['id']).take_all(max_rows=10, max_bytes=1048576) == [
            {'id': index} for index in range(7)]
        facts = run.journal.execution_commits('action-1')
        assert len(facts) > 1 and all(fact['status'] == 'acked' for fact in facts)
    assert phases and max(phases) == 1
