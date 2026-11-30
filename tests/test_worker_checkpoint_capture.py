"""Fixed source/kernel values; async Worker assembly is tested separately."""
import gc
import hashlib
import weakref
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow import ArtifactRef, SourceSnapshot, SourceSplit
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.sources.source_readers import (
    RangeReader, capture_source_state, persist_source_state,
)
from demiflow.data.sources import RangeSource
from demiflow.planning.dataflow_policy import resolve_runtime_policy


class Files:
    """Source codec test store; no claim of journal/P authority."""
    def __init__(self, root):
        self.root, self.writes = root, 0

    def put(self, chunks, *, max_bytes, media_type):
        raw = b''.join(chunks)
        assert len(raw) <= max_bytes
        digest = hashlib.sha256(raw).hexdigest()
        (self.root / digest).write_bytes(raw)
        self.writes += 1
        return ArtifactRef(digest, len(raw), 'capture-tests', digest, media_type)

    def read(self, ref, *, max_bytes, **kwargs):
        raw = (self.root / ref.key).read_bytes()
        assert len(raw) <= max_bytes
        yield raw


def range_reader(store, bounds):
    source = 'a' * 64
    services = SimpleNamespace(store=store, bounds=bounds, assignment=None,
        check_stop=lambda: None, programs={source: SimpleNamespace(value=RangeSource(5))})
    snapshot = SourceSnapshot(source, 'RangeSource', {'count': 5}, True, 'seek', None)
    locator = {'start': 0, 'end': 5}
    split = SourceSplit(identity([source, locator]), source, locator, {'next': 0}, None, 'local')
    reader = RangeReader(snapshot, services=services)
    reader.open(split, None)
    return reader, snapshot, split, services


def test_source_capture_never_writes_and_saved_cursor_ignores_later_reader_progress(tmp_path):
    bounds = resolve_runtime_policy({}, {}, provider='local')[1]
    store = Files(tmp_path)
    reader, snapshot, split, services = range_reader(store, bounds)
    first = reader.next_record().record
    capture = capture_source_state(reader, bounds=bounds)
    assert store.writes == 0 and capture.pending_records == (first,)
    with pytest.raises(TypeError):
        capture.cursor.offset['next'] = 99
    assert reader.next_record().record.inline['id'] == 1
    current = reader._pending_record
    cursor, building, ready = persist_source_state(capture, store=store, bounds=bounds)
    assert building is None and ready == () and cursor.next_sequence == 1
    assert cursor.offset['next'] == 1 and len(cursor.pending_refs) == 1
    assert reader._pending_record is current and reader._next_sequence == 2
    restored = RangeReader(snapshot, services=services)
    restored.open(split, cursor)
    assert restored.next_record().record.record_id == first.record_id
    assert restored.next_record().record.inline['id'] == 1
    restored.close()
    reader.close()


def test_source_capture_keeps_no_reader_and_survives_its_real_close(tmp_path):
    bounds = resolve_runtime_policy({}, {}, provider='local')[1]
    store = Files(tmp_path)
    reader, _, _, _ = range_reader(store, bounds)
    reader.next_record()
    capture = capture_source_state(reader, bounds=bounds)
    owner = weakref.ref(reader)
    reader.close()
    del reader
    gc.collect()
    assert owner() is None and store.writes == 0
    cursor, _, _ = persist_source_state(capture, store=store, bounds=bounds)
    assert cursor.next_sequence == 1 and len(cursor.pending_refs) == 1


def test_source_snapshot_remains_a_synchronous_cursor_wrapper(tmp_path):
    bounds = resolve_runtime_policy({}, {}, provider='local')[1]
    store = Files(tmp_path)
    reader, _, _, _ = range_reader(store, bounds)
    reader.next_record()
    saved = reader.snapshot()
    assert reader._pending_record is None and reader._pending == saved.pending_refs
    assert reader.snapshot() == saved and store.writes == 1
    reader.close()


def test_spool_capture_keeps_typed_pending_without_flushing_live_port(tmp_path):
    from demiflow.execution.contracts.dataflow import Record
    from demiflow.execution.contracts.record_codec import row_bytes
    from demiflow.execution.kernels.operator import _SpoolPort
    bounds = resolve_runtime_policy({}, {}, provider='local')[1]
    store = Files(tmp_path)
    services = SimpleNamespace(store=store, bounds=bounds, assignment=None, check_stop=lambda: None)
    port = _SpoolPort('input', services, segment_rows=8)
    value = {'value': 3}
    record = Record('e' * 64, {'position': 0}, None, value,
                    row_bytes(value, max_bytes=bounds.max_row_bytes), 0)
    port.push(record)
    pending_bytes = tuple(port._pending)
    captured = port.snapshot()
    assert store.writes == 0 and tuple(port._pending) == pending_bytes
    assert captured['pending'][0].record_id == record.record_id
    port.push(record)
    assert len(captured['pending']) == 1 and port.count == 2
    restored = _SpoolPort('input', services, segment_rows=8)
    restored.restore(captured)
    assert [item.record_id for item in restored.records()] == [record.record_id]


def test_pure_kernel_format_bound_and_restored_counter_match_actual_bytes():
    from dataclasses import replace
    from demiflow import data
    from demiflow.planning.dataflow_compile import lower_action
    from demiflow.execution.contracts import state_codec
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.execution.kernels.operator import OperatorKernel, kernel_image_bound, PURE_IMAGE_VERSION
    from test_dataflow_compile_inputs import _request, BOUNDS
    from test_runtime_v3_k import services, program, rec

    def identity_row(value):
        return value
    graph = lower_action(_request(data.range(3).map(identity_row)), bounds=BOUNDS).graph
    node = next(node for node in graph.nodes if node.kind == 'transform')
    svc = services(programs={node.kernel.configuration['program']: program(identity_row)})
    kernel = OperatorKernel(node.kernel, services=svc, partition_id='p0')
    kernel.start()
    list(kernel.push('main', rec({'id': 1})))
    raw = kernel._snapshot_bytes()
    assert state_codec.loads(raw, max_bytes=svc.bounds.max_state_bytes)['schema_version'] == PURE_IMAGE_VERSION
    assert len(raw) <= kernel_image_bound(node.kernel, bounds=svc.bounds) < svc.bounds.max_state_bytes
    ref = svc.store.put(iter((raw,)), max_bytes=len(raw), media_type='application/x-demiflow-kernel-image-v3')
    restored = OperatorKernel(node.kernel, services=svc, partition_id='p0')
    restored.restore(ref)
    restored.start()
    assert restored._emitted == kernel._emitted and restored._task_frontier == kernel._task_frontier
    config = thaw_json(node.kernel.configuration)
    config['concurrency'] = 2
    asynchronous = replace(node.kernel, configuration=config)
    assert kernel_image_bound(asynchronous, bounds=svc.bounds) == svc.bounds.max_state_bytes
    kernel.close()
    restored.close()


def test_original_p_saver_call_must_really_return_before_completion_and_close(tmp_path, monkeypatch):
    """Original SQLite/P and file I/O; no claim of full SDK/13 proof here."""
    from dataclasses import replace
    from threading import Event
    import time
    from demiflow.execution.worker.snapshot import CheckpointSaver, SnapshotHandle
    from demiflow.execution.contracts.checkpoint_control import CheckpointCaptureCommand
    from demiflow.execution.contracts.dataflow import CutRequest
    from demiflow.execution.contracts.dataflow_codec import compute_participant_id
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.exchange.dataflow_state import ChannelSetState
    from test_release_work_authority import _bound_worker
    from test_checkpoint_capture_registration import _register, _scoped, _amounts

    with _bound_worker(tmp_path) as (_, service, lease, work, _, store):
        root, cut_key, capture_id, _ = _register(service, lease, work, size=2**20)
        bounds = service._bounds
        view = _scoped(store, root, capture_id)
        reader, _, _, _ = range_reader(view, bounds)
        original = reader.next_record().record
        source = capture_source_state(reader, bounds=bounds)
        cut = CutRequest(root['cut_id'], 0, 0, 0,
            (compute_participant_id(work.stage_id, work.partition_id),), False,
            schema='demiflow.dataflow_cut_request.v4', work_specs={work.work_id: work},
            work_assignments={work.work_id: (lease.allocation_id, lease.boot_id, 3)},
            chunk_frontiers={}, handoff_completions={})
        command = CheckpointCaptureCommand(cut, capture_id, 'business', work.work_id, 3, 5000, None)
        services = SimpleNamespace(store=view, bounds=bounds, assignment=SimpleNamespace(lease=lease, stages=()),
                                   check_stop=lambda: None)
        handle = SnapshotHandle(command, work, services, time.monotonic()+5, identity('fixed boundary'),
            (), (), {}, (source,), ChannelSetState((), bounds=bounds), b'{}',
            None, None, None, False, (), (), source.retained_bytes)
        entered, leave, wake = Event(), Event(), Event()
        from demiflow.execution.worker.frame_workspace import FrameWorkspace
        workspace = FrameWorkspace(bounds.max_resident_bytes, lambda owner: None)
        workspace.hold_capture(capture_id, handle.retained_bytes)
        handle = replace(handle, workspace=workspace)
        fixed_room = workspace.query()
        put = view.put
        def blocked(chunks, **kwargs):
            entered.set()
            assert leave.wait(3), 'test left real writer blocked'
            return put(chunks, **kwargs)
        monkeypatch.setattr(view, 'put', blocked)
        saver = CheckpointSaver(wake.set)
        try:
            saver.submit(handle)
            assert entered.wait(2)
            assert workspace.query() < fixed_room
            busy_room = workspace.query()
            # Real source continues while the original write call remains live.
            assert reader.next_record().record.inline['id'] == 1
            assert saver.take_completed() is None and saver.busy
            with pytest.raises(DataflowError, match='still owns its original I/O'):
                saver.stop(deadline=time.monotonic()+.02)
            assert saver._thread.is_alive() and saver.take_completed() is None
            assert workspace.query() == busy_room
            leave.set()
            assert wake.wait(2)
            finished, contribution, error = saver.take_completed()
            assert error is None and finished is handle
            assert workspace.query() == fixed_room  # Call exited, fixed capture still held.
            assert contribution.sources[0].next_sequence == 1
            assert contribution.local_boundary_ref.media_type == 'application/x-demiflow-local-boundary-v1'
            assert _amounts(service._journal)[0] == 2**20
            assert _amounts(service._journal)[1][cut_key] < 2**20
            restored = RangeReader(reader._snapshot, services=reader._services)
            restored.open(reader._split, contribution.sources[0])
            assert restored.next_record().record.record_id == original.record_id
            restored.close()
        finally:
            leave.set()
            saver.stop(deadline=time.monotonic()+3)
            reader.close()
        assert not saver._thread.is_alive()


def test_public_dataset_continues_while_original_capture_store_is_blocked(tmp_path, monkeypatch):
    """Real SDK/09/15 writer lifecycle; candidate commit/proof is a separate gate."""
    from threading import Event
    import time
    from demiflow import data
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.storage.objects import RunArtifactStore
    from demiflow.execution.storage.staging import CheckpointArtifactPort
    from demiflow.execution.contracts.dataflow import CutRequest
    from demiflow.execution.contracts.dataflow_codec import compute_participant_id, compute_physical_digest, wire_digest
    from demiflow.execution.contracts.local_boundary import checkpoint_logical_unit_id, checkpoint_capture_key
    from demiflow.execution.contracts.checkpoint_control import checkpoint_capture_command, decode_checkpoint_saved

    entered, resume_write = Event(), Event()
    observed = {'rows_while_saving': 0}
    marker = str(tmp_path / 'saved')
    # Pause business only after it has demonstrated progress during the blocked
    # actual write. This keeps the original work live while 03/08 integration is
    # still being joined; no test grants permission to an old physical owner.
    def callback(row):
        import os
        import time
        time.sleep(.02)
        if row['id'] == 6:
            end = time.monotonic() + 5
            while not os.path.exists(marker):
                if time.monotonic() >= end:
                    raise RuntimeError('actual saver did not return')
                time.sleep(.005)
        return row

    put, event, prepare = RunArtifactStore.put, DataflowExecution._handle_event, DataflowExecution.prepare
    def prepared(execution):
        result = prepare(execution)
        context = execution._action.context
        context.journal.reserve_checkpoint_plan(context.fence, execution._action.action_id,
            physical_digest=execution._physical.plan_id)
        return result
    def blocked(store, chunks, **kwargs):
        if isinstance(store._journal, CheckpointArtifactPort) and not entered.is_set():
            entered.set()
            assert resume_write.wait(4), 'driver observed no continued data flow'
        return put(store, chunks, **kwargs)

    def handle(execution, value):
        if value.kind == 'terminal' and 'capture_id' not in observed:
            result = event(execution, value)
            work = execution._works[value.work_id]
            bounds, context = execution._bounds, execution._action.context
            cut_id = identity(['sdk-lifecycle-capture', execution._action.action_id])
            unit = dict(stage_id=work.stage_id, partition_id=work.partition_id)
            unit['unit_id'] = checkpoint_logical_unit_id(plan_revision=execution._physical.plan_revision, **unit)
            root = dict(schema='demiflow.checkpoint_storage.v1', run_id=context.ref.run_id,
                action_id=execution._action.action_id, attempt=context.attempt, fence=context.fence,
                cut_id=cut_id, plan_id=execution._physical.plan_id, plan_revision=execution._physical.plan_revision,
                physical_digest=compute_physical_digest(execution._physical),
                reserved_bytes=execution._physical.checkpoint_storage_bytes,
                logical_units=[unit])
            key = context.journal.register_checkpoint_storage(context.fence, binding=root, bounds=bounds)
            cut = CutRequest(cut_id, 0, root['plan_revision'], 0,
                (compute_participant_id(work.stage_id, work.partition_id),), False,
                schema='demiflow.dataflow_cut_request.v4', work_specs={work.work_id: work},
                work_assignments={work.work_id: (value.allocation_id, value.boot_id, value.assignment_epoch)},
                chunk_frontiers={}, handoff_completions={})
            capture_id = checkpoint_capture_key(key, plan_revision=root['plan_revision'],
                                                stage_id=work.stage_id, partition_id=work.partition_id)
            binding = dict(schema='demiflow.checkpoint_capture.v1', cut_key=key, cut_id=cut_id,
                unit_id=unit['unit_id'], plan_revision=root['plan_revision'], role='business',
                request_digest=wire_digest(cut, 'CutRequest', bounds),
                works=[dict(work_id=work.work_id, work_digest=wire_digest(work, 'PartitionWork', bounds),
                    allocation_id=value.allocation_id, boot_id=value.boot_id,
                    assignment_epoch=value.assignment_epoch, allocation_scope_id=None)], completed=[], gap=None)
            context.journal.register_checkpoint_capture(context.fence, cut_key=key,
                capture_key=capture_id, binding=binding, bounds=bounds)
            observed.update(capture_id=capture_id, cut_key=key)
            execution._endpoints[value.allocation_id].request_capture(checkpoint_capture_command(cut,
                capture_id=capture_id, role='business', work_id=work.work_id,
                assignment_epoch=value.assignment_epoch, deadline_ms=5000, gap_binding=None, bounds=bounds))
            return result
        if value.kind == 'checkpoint_captured':
            observed['captured'] = value
            return
        if value.kind == 'checkpoint_saved':
            contribution = decode_checkpoint_saved(value, bounds=execution._bounds)
            assert resume_write.is_set() and observed['rows_while_saving'] >= 2
            observed['saved'] = contribution
            context = execution._action.context
            context.journal.close_checkpoint_storage(context.fence, cut_key=observed['cut_key'], bounds=execution._bounds)
            assert context.journal.retire_checkpoint_storage(context.fence, cut_key=observed['cut_key'],
                bounds=execution._bounds, contributions={observed['capture_id']: (contribution,)})
            # Inject only the trusted 03 receipt for this 09 lifecycle test;
            # it is deliberately not evidence of a 13 proof/commit.
            endpoint = execution._endpoints[value.allocation_id]
            from demiflow.execution.exchange.local_capture import read_saved_boundary
            from demiflow.execution.exchange.boundary_prefix import next_boundary_prefix
            from demiflow.execution.contracts.dataflow import thaw_json
            boundary, _ = read_saved_boundary(contribution, work=execution._works[value.work_id],
                graph=execution._graph, physical=execution._physical, store=execution._store, bounds=execution._bounds)
            endpoint.send_business(dict(kind='receipt', cut_id=contribution.cut_id,
                capture_id=observed['capture_id'], commit_id=identity('lifecycle-test-receipt'),
                work_id=value.work_id, assignment_epoch=value.assignment_epoch,
                next_prefix=thaw_json(next_boundary_prefix(boundary, bounds=execution._bounds))))
            endpoint.flush_business()
            from pathlib import Path
            Path(marker).touch()
            return
        if value.kind == 'checkpoint_released':
            assert 'saved' in observed
            endpoint = execution._endpoints[value.allocation_id]
            endpoint.acknowledge_checkpoint_release(value)
            assert value.payload['capture_id'] not in endpoint._checkpoint_captures
            observed['released'] = value
            return
        if value.kind == 'terminal' and entered.is_set() and 'saved' not in observed:
            observed['rows_while_saving'] += value.payload['block']['row_count']
            if observed['rows_while_saving'] >= 2:
                resume_write.set()
        return event(execution, value)

    monkeypatch.setattr(RunArtifactStore, 'put', blocked)
    monkeypatch.setattr(DataflowExecution, 'prepare', prepared)
    monkeypatch.setattr(DataflowExecution, '_handle_event', handle)
    try:
        with RunContext.start(tmp_path / 'sdk', limits={'timeout_s': 10}), data.local_execution(
                workers=1, partitions=1, worker_mode='thread'):
            assert data.range(8).map(callback).take_all(max_rows=8, max_bytes=65536) == [{'id': i} for i in range(8)]
        assert observed['captured'].payload['boundary_digest']
        assert observed['saved'].sources[0].next_sequence > 0
        assert observed['released'].payload['capture_id'] == observed['capture_id']
    finally:
        resume_write.set()


def test_actual_frame_codecs_cannot_both_claim_the_same_remaining_physical_memory():
    from threading import Event, Thread
    from demiflow.execution.contracts.record_codec import codec_workspace_scope, encode_frame
    from demiflow.execution.worker.frame_workspace import FrameWorkspace
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from test_runtime_v3_k import rec
    bounds = resolve_runtime_policy({}, {}, provider='local')[1]
    row = rec({'value': 'x' * 4096})
    peaks = []
    with codec_workspace_scope(lambda peak, retained, maximum: peaks.append(peak)):
        expected = encode_frame(row, bounds)
    workspace = FrameWorkspace(max(peaks) + 1024, lambda owner: None)
    workspace.hold_capture('original-capture', 1024)
    entered, release = Event(), Event()
    failures = []
    def business():
        try:
            with workspace.business_scope(), codec_workspace_scope(
                    lambda peak, retained, maximum: workspace.claim('business', peak, retained, maximum)):
                assert encode_frame(row, bounds) == expected
                entered.set()
                assert release.wait(2)
        except BaseException as error:
            failures.append(error)
            entered.set()
    thread = Thread(target=business)
    thread.start()
    try:
        assert entered.wait(2) and not failures
        with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
            with workspace.save_scope():
                encode_frame(row, bounds, retained=1024)
        assert workspace.query() == 0  # Failed save did not refund the business codec.
    finally:
        release.set()
        thread.join(2)
    assert not failures and not thread.is_alive()
    with workspace.save_scope():
        assert encode_frame(row, bounds, retained=1024) == expected
    assert workspace.query() == max(peaks)


def test_nonzero_terminal_boundary_reuses_its_actual_saved_manifest(tmp_path):
    """Actual terminal material and P writer; no fabricated sink ArtifactRef."""
    import json
    import time
    from demiflow.execution.worker.snapshot import SnapshotHandle, persist_snapshot
    from demiflow.execution.contracts.checkpoint_control import CheckpointCaptureCommand
    from demiflow.execution.contracts.dataflow import CutRequest
    from demiflow.execution.contracts.dataflow_codec import artifact_reference_fields, compute_participant_id
    from demiflow.execution.contracts.local_boundary import checkpoint_output_id, decode_local_boundary
    from demiflow.execution.exchange.dataflow_state import ChannelSetState
    from demiflow.execution.outputs.terminal_blocks import TerminalBlocks
    from demiflow.execution.storage.block_capture import capture_record_blocks
    from demiflow.execution.storage.segments import block_chunks
    from test_release_work_authority import _bound_worker
    from test_checkpoint_capture_registration import _register, _scoped
    from test_runtime_v3_c import make

    with _bound_worker(tmp_path) as (_, service, lease, work, _, store):
        root, _, capture_id, _ = _register(service, lease, work, size=2**20)
        bounds = service._bounds
        services = SimpleNamespace(store=store, bounds=bounds,
            assignment=SimpleNamespace(lease=lease, stages=()), check_stop=lambda: None)
        live = TerminalBlocks(services, work.partition_id, partitioned=False)
        live.retain_columns(['n'])
        live.append(make('Record'), b'{"n":1}\n')
        live.flush()
        frozen = capture_record_blocks(live, bounds=bounds)
        # Business owns a later row. The saver must keep the captured prefix.
        live.append(make('Record'), b'{"n":2}\n')
        live.flush()
        cut = CutRequest(root['cut_id'], 0, 0, 0,
            (compute_participant_id(work.stage_id, work.partition_id),), False,
            schema='demiflow.dataflow_cut_request.v4', work_specs={work.work_id: work},
            work_assignments={work.work_id: (lease.allocation_id, lease.boot_id, 3)},
            chunk_frontiers={}, handoff_completions={})
        command = CheckpointCaptureCommand(cut, capture_id, 'business', work.work_id, 3, 5000, None)
        terminal = identity('actual-terminal')
        output = dict(output_id='0'*64, occurrence_id=terminal, partition_id=work.partition_id,
            output_port='main', start_output=0, end_output=1, rows=1, input_slices=[], blocks=[])
        output['output_id'] = checkpoint_output_id(output, work_id=work.work_id, bounds=bounds)
        view = _scoped(store, root, capture_id)
        capture_services = SimpleNamespace(**{**vars(services), 'store': view})
        handle = SnapshotHandle(command, work, capture_services, time.monotonic()+5,
            identity('terminal-boundary'), (), (output,), {}, (), ChannelSetState((), bounds=bounds), b'{}',
            frozen, SimpleNamespace(kind='take_all', configuration={'sink_id': 'result'}), None,
            False, (), (), frozen.retained_bytes, terminal_occurrences=(terminal,))
        try:
            contribution = persist_snapshot(handle)
            raw = b''.join(view.read(contribution.local_boundary_ref, max_bytes=bounds.max_state_bytes))
            boundary = decode_local_boundary(raw, bounds=bounds)
            assert dict(boundary['outputs'][0]['data_ref']) == artifact_reference_fields(contribution.sinks['result'])
            manifest = json.loads(b''.join(view.read(contribution.sinks['result'], max_bytes=bounds.max_state_bytes)))
            assert manifest['rows'] == 1 and live.rows == 2
            body = ArtifactRef(**manifest['partitions'][0]['data_ref'])
            assert b''.join(block_chunks(view, body, bounds)) == b'{"n":1}\n'
        finally:
            view.close()
            live.close()


def test_natural_completion_seal_wins_capture_race_without_reentering_business(tmp_path):
    """The shared condition orders admission; the ref is actual original material."""
    from concurrent.futures import ThreadPoolExecutor
    from threading import Condition, Event
    from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
    from demiflow.execution.contracts.dataflow_codec import encode_wire
    from demiflow.execution.contracts.dataflow import WORK_COMPLETION_MEDIA
    from test_checkpoint_control import case
    from test_work_completion_contract import completion
    from test_runtime_v3_artifact_accounting import store_fixture

    command, assignment, work, bounds = case()
    with store_fixture(tmp_path) as (_, store, _):
        raw = encode_wire(completion(), type_name='WorkCompletion', bounds=bounds)
        ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=WORK_COMPLETION_MEDIA)
        executor = DataflowWorkerExecutor(services=SimpleNamespace(bounds=bounds, store=store,
            assignment=assignment), mailbox=SimpleNamespace())
        executor.assignment = assignment
        executor._work_binding = binding = work, command['assignment_epoch']
        runner = SimpleNamespace(_condition=Condition(), _inputs_sealed=False,
            _pending_completion_ref=None, wake=lambda: None)
        executor._runner = runner
        replies = []
        executor._emit_checkpoint_completed = lambda *values: replies.append(values)
        entered = Event()
        def request():
            entered.set()
            executor._request_checkpoint_capture(command)
        with ThreadPoolExecutor(max_workers=1) as pool:
            with runner._condition:
                accepted = pool.submit(request)
                assert entered.wait(1)
                # Exactly the original completion seal, before any material
                # exists. The requester cannot race past this condition.
                runner._inputs_sealed = True
            accepted.result(timeout=2)
        assert executor._checkpoint_command is None and not replies
        assert executor._checkpoint_completion_waiter is not None
        runner._pending_completion_ref = ref
        executor._publish_checkpoint_work_completion(binding, ref)
        assert len(replies) == 1 and replies[0][2] == ref
        assert executor._checkpoint_completion_waiter is None
        executor._request_checkpoint_capture(command)
        assert replies[-1] == replies[0]
        # The original released-work record answers the same late request;
        # no live runner or kernel is needed or reopened.
        executor._checkpoint_completed = None
        executor._last_released = ((work.work_id, binding[1], ref), None)
        executor._work_binding = None
        del executor._runner
        executor._request_checkpoint_capture(command)
        assert replies[-1] == replies[0]


def test_capture_admitted_before_natural_seal_keeps_original_deadline():
    from threading import Condition
    from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
    from test_checkpoint_control import case
    command, assignment, work, bounds = case()
    executor = DataflowWorkerExecutor(services=SimpleNamespace(bounds=bounds, store=SimpleNamespace(),
        assignment=assignment), mailbox=SimpleNamespace())
    executor.assignment = assignment
    executor._work_binding = work, command['assignment_epoch']
    executor._runner = SimpleNamespace(_condition=Condition(), _inputs_sealed=False,
        _pending_completion_ref=None, wake=lambda: None)
    executor._request_checkpoint_capture(command)
    original = executor._checkpoint_command
    executor._request_checkpoint_capture({**command, 'deadline_ms': command['deadline_ms']+1000})
    assert executor._checkpoint_command is original
    assert executor._checkpoint_completion_waiter is None


def test_completion_exact_coverage_uses_reachable_forward_members_including_empty_streams():
    from dataclasses import replace
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    from demiflow.execution.exchange.completion_coverage import project_completion_coverage, validate_completion_coverage
    from test_runtime_v3_c import make
    from test_runtime_v3_x import make_bounds
    limits = make_bounds()
    incoming = replace(make('ExchangeSpec'), channel_id='in', edge_id=identity('incoming'), routing='forward',
        producer_partitions=('a', 'b'), consumer_partitions=('work-0', 'work-1'))
    outgoing = replace(incoming, channel_id='out', edge_id=identity('outgoing'),
        producer_partitions=('work-0', 'work-1'), consumer_partitions=('u', 'v'))
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner.partition = 'work-1'
    runner.e = SimpleNamespace(_input_specs=(incoming,), _output_specs=(outgoing,))
    runner._checkpoint_prefix = {'inputs': [], 'outputs': [], 'output_positions': []}
    runner._checkpoint_input_blocks, runner._checkpoint_output_blocks = {}, {}
    coverage = runner.checkpoint_exchange_coverage()
    assert [(item['stream']['producer_partition'], item['stream']['target_partition'])
            for item in coverage['inputs']] == [('b', 'work-1')]
    assert [(item['stream']['producer_partition'], item['stream']['target_partition'])
            for item in coverage['outputs']] == [('work-1', 'v')]
    assert all(not item['coverage']['blocks'] for direction in ('inputs', 'outputs') for item in coverage[direction])
    projected = project_completion_coverage(coverage, specs=(incoming, outgoing), bounds=limits)
    for spec in (incoming, outgoing):
        validate_completion_coverage(projected[spec.channel_id], spec=spec, partition='work-1', bounds=limits)
