"""Public finite producer/consumer cuts use one original coordinator and seal."""
from demiflow.execution import ExecutionConfig
from dataclasses import replace

import pytest

from demiflow import data
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.pipeline.run_context import RunContext
from test_checkpoint_automatic_capture import LIMITS as CAPTURE_LIMITS, first_checkpoint_event, assert_checkpoint_lifetimes
from test_whole_work_sdk_recovery import InterruptedAfterAcknowledgement

# These three sequential stages produce more than ten real durable commits;
# cold restoration shares the run's total clock across both attempts. Keep
# the two-row trigger/four-entry window, with explicit integration-test time.
LIMITS = dict(CAPTURE_LIMITS, timeout_s=120, checkpoint_timeout_s=20)


def separated(monkeypatch):
    from demiflow.execution.scheduler import native_limits
    resolve = native_limits.resolve_runtime_policy
    def policy(*args, **kwargs):
        value, bounds = resolve(*args, **kwargs)
        return replace(value, fusion=False), bounds
    monkeypatch.setattr(native_limits, 'resolve_runtime_policy', policy)


def pipeline():
    return data.range(16).repartition(1)


def test_finite_producer_ordinary_partial_cut_restores_original_spool(tmp_path, monkeypatch):
    separated(monkeypatch)
    finish, interrupted = DataflowExecution._finish_publication, []
    def observe(execution, image):
        source = [cursor for item in image.contributions for cursor in item.sources]
        if any(0 < cursor.next_sequence < 16 for cursor in source):
            assert not image.cut.final
            assert not image.confirmed_sinks
            fact = execution._action.context.journal.execution_commit(image.commit_id)
            assert fact['status'] == 'acked' and fact['intent']['sinks'] == []
            assert fact['prepared']['sinks'] == fact['receipts'] == {}
            assert fact['prepared']['state']
            active = [item for item in image.contributions if item.completion_ref is None]
            assert active and all(item.local_boundary_ref is not None for item in active)
            from demiflow.execution.exchange.local_capture import read_saved_boundary
            for item in active:
                read_saved_boundary(item, work=image.cut.work_specs[item.work_id],
                    graph=execution._graph, physical=execution._physical,
                    store=execution._store, bounds=execution._bounds)
            assert all(spec.mode == 'finite_sealed' for spec in execution._physical.exchanges)
            interrupted.append(image)
            raise InterruptedAfterAcknowledgement()
        return finish(execution, image)
    with pytest.raises(InterruptedAfterAcknowledgement):
        with RunContext.start(tmp_path / 'run', limits=LIMITS, execution=ExecutionConfig(
                workers=1, partitions=1, worker_mode='thread')) as run:
            ref = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(DataflowExecution, '_finish_publication', observe)
                pipeline().take_all(max_rows=16, max_bytes=65536)
    assert len(interrupted) == 1
    with RunContext.resume(ref, execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread')) as run:
        before = run.journal.execution_commits('action-1')
        assert pipeline().take_all(max_rows=16, max_bytes=65536) == [{'id': i} for i in range(16)]
        assert run.journal.execution_commits('action-1')[:len(before)] == before


def finite_boundary(execution, image):
    from demiflow.execution.exchange.local_capture import read_saved_boundary
    for value in image.contributions:
        if (value.local_boundary_ref is None or value.completion_ref is not None
                or value.cut_id != image.cut.cut_id):
            continue
        boundary, _ = read_saved_boundary(value, work=image.cut.work_specs[value.work_id],
            graph=execution._graph, physical=execution._physical,
            store=execution._store, bounds=execution._bounds)
        # A kernel-owned repartition reader may already have consumed the
        # entire manifest. Select an actual unfinished consumer boundary.
        if any(item['coverage']['kind'] == 'finite'
               and len(item['coverage']['ranges']) == 1
               and item['coverage']['ranges'][0][0] == 0
               and 0 < item['coverage']['ranges'][0][1] < 16
               for item in boundary['inputs']):
            return value, boundary
    return None


@pytest.mark.parametrize('worker_mode,ack_index', [('thread', 1), ('thread', 2), ('process', 1)])
def test_finite_consumer_nonfinal_cut_cold_restores_original_manifest_without_duplicate_output(
        tmp_path, monkeypatch, worker_mode, ack_index):
    from demiflow.execution.contracts.dataflow import ArtifactRef, thaw_json
    separated(monkeypatch)
    finish, cuts, materials = DataflowExecution._finish_publication, [], {}
    def interrupt(execution, image):
        selected = finite_boundary(execution, image)
        if selected is not None:
            assert not image.cut.final
            value, boundary = selected
            finite_inputs = [item for item in boundary['inputs'] if item['coverage']['kind'] == 'finite']
            assert len(finite_inputs) == 1
            item, = finite_inputs
            ref = ArtifactRef(**item['coverage']['manifest_ref'])
            spec = next(s for s in execution._physical.exchanges if s.edge_id == item['stream']['edge_id'])
            assert spec.mode == 'finite_sealed' and 0 < ref.size_bytes <= spec.storage_bytes
            # The public exact boundary also covers kernel-owned finite
            # readers; those have no generic runner finite_reads entry.
            ranges = thaw_json(item['coverage']['ranges'])
            assert len(ranges) == 1 and ranges[0][0] == 0
            cursor = ranges[0][1]
            assert 0 < cursor < 16
            assert thaw_json(item['coverage']['ranges']) == [[0, cursor]]
            gap, = boundary['gaps']
            assert thaw_json(gap['coverage']['ranges']) == [[cursor, 16]]
            material, = gap['recovery']['materials']
            assert material['data_ref'] == item['coverage']['manifest_ref']
            assert (material['frame_start'], material['frame_end']) == (cursor, 16)
            body = b''.join(execution._store.read(ref, max_bytes=ref.size_bytes))
            assert materials.setdefault(ref, body) == body
            assert ref in image.material_roots
            cuts.append(cursor)
            if len(cuts) == ack_index:
                raise InterruptedAfterAcknowledgement()
        return finish(execution, image)
    with pytest.raises(InterruptedAfterAcknowledgement):
        with RunContext.start(tmp_path / 'run', limits=LIMITS, execution=ExecutionConfig(
                workers=1, partitions=1, worker_mode=worker_mode)) as run:
            ref = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(DataflowExecution, '_finish_publication', interrupt)
                pipeline().take_all(max_rows=16, max_bytes=65536)
    assert len(cuts) == ack_index and cuts == sorted(set(cuts)) and len(materials) == 1
    def resumed(execution, image):
        for ref, original in materials.items():
            assert b''.join(execution._store.read(ref, max_bytes=ref.size_bytes)) == original
        return finish(execution, image)
    with RunContext.resume(ref, execution=ExecutionConfig(workers=1, partitions=1, worker_mode=worker_mode)) as run:
        before = run.journal.execution_commits('action-1')
        with monkeypatch.context() as patch:
            patch.setattr(DataflowExecution, '_finish_publication', resumed)
            assert pipeline().take_all(max_rows=16, max_bytes=65536) == [{'id': i} for i in range(16)]
        assert run.journal.execution_commits('action-1')[:len(before)] == before


def test_finite_consumer_progresses_during_actual_save_and_stops_at_original_window(tmp_path, monkeypatch):
    import threading
    import time
    from demiflow.execution.storage.objects import RunArtifactStore
    from demiflow.execution.storage.staging import CheckpointArtifactPort
    from demiflow.execution.worker.finite_input import FiniteInputDrain
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    from demiflow.execution.worker import snapshot
    separated(monkeypatch)
    entered, unblock, returned = threading.Event(), threading.Event(), threading.Event()
    put, handle = RunArtifactStore.put, DataflowExecution._handle_event
    step, initialize = FiniteInputDrain._step_frame, WorkerGraphRunner.__init__
    events, after, windows, seen, full = [], [], [], {}, []
    persist, consumer_captures = snapshot.persist_snapshot, set()
    def selected(handle):
        if handle.terminal_spec is not None and any(
                item['coverage']['kind'] == 'finite' for item in handle.inputs):
            consumer_captures.add(handle.command.capture_id)
        return persist(handle)
    def initialized(runner, *args, **kwargs):
        initialize(runner, *args, **kwargs)
        if runner._checkpoint_window is not None:
            windows.append(runner._checkpoint_window)
    def paced(drain, *args, **kwargs):
        result = step(drain, *args, **kwargs)
        if result:
            time.sleep(.2)  # Let capture start before the four-entry window fills.
        return result
    def blocked(store, chunks, **kwargs):
        if (isinstance(store._journal, CheckpointArtifactPort)
                and store._journal._capture in consumer_captures and not entered.is_set()):
            entered.set()
            assert unblock.wait(5), 'Finite business made no bounded progress during its original save'
            value = put(store, chunks, **kwargs)
            returned.set()
            return value
        return put(store, chunks, **kwargs)
    def observed(execution, event):
        result = handle(execution, event)
        if first_checkpoint_event(seen, event):
            events.append(event.kind)
        if event.kind == 'terminal' and entered.is_set() and not returned.is_set():
            after.append(event.payload['block']['row_count'])
        if entered.is_set() and after and not unblock.is_set():
            used = []
            for window in windows:
                with window._lock:
                    count = window._next - window._confirmed + len(window._confirmed_pending)
                    assert count <= window.spec.admission_units == 4
                    used.append(count)
            if 4 in used:
                full.append(tuple(used))
                unblock.set()
        return result
    monkeypatch.setattr(WorkerGraphRunner, '__init__', initialized)
    monkeypatch.setattr(FiniteInputDrain, '_step_frame', paced)
    monkeypatch.setattr(snapshot, 'persist_snapshot', selected)
    monkeypatch.setattr(RunArtifactStore, 'put', blocked)
    monkeypatch.setattr(DataflowExecution, '_handle_event', observed)
    try:
        with RunContext.start(tmp_path / 'run', limits=LIMITS, execution=ExecutionConfig(
                workers=1, partitions=1, worker_mode='thread')):
            assert pipeline().take_all(max_rows=16, max_bytes=65536) == [{'id': i} for i in range(16)]
        assert windows and full and entered.is_set() and returned.is_set() and sum(after) > 0
        assert_checkpoint_lifetimes(seen)
    except BaseException as error:
        error.add_note('Original events: ' + repr(events))
        raise
    finally:
        unblock.set()
