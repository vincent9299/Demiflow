"""Completion material is read by the real saver, never by the control receiver."""
from copy import deepcopy
from dataclasses import asdict, replace
from threading import Event, current_thread
from types import SimpleNamespace
import time

import pytest

from demiflow.execution.contracts.dataflow import ArtifactRef, WORK_COMPLETION_MEDIA
from demiflow.execution.contracts.dataflow_codec import encode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import admit_workspace
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.exchange.dataflow_state import ChannelSetState
from demiflow.execution.exchange.gap_capture import GapCapture
from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
from demiflow.execution.worker.snapshot import SnapshotHandle, CheckpointSaver
from test_runtime_v3_artifact_accounting import store_fixture
from test_d14_boundary_proof import fixture, completed_producer


def _completed_material(store):
    bounds, old_store, graph, physical, cut, works, boundaries = fixture()
    bounds = store._bounds
    physical = replace(physical, bounds=bounds)
    boundary = boundaries[works['c'].work_id]
    material = boundary['gaps'][0]['recovery']['materials'][0]
    old_ref = ArtifactRef(**material['data_ref'])
    raw = b''.join(old_store.read(old_ref, max_bytes=old_ref.size_bytes))
    material['data_ref'] = asdict(store.put(iter((raw,)), max_bytes=len(raw), media_type=old_ref.media_type))
    items = (bounds, store, graph, physical, cut, works, boundaries)
    completed = completed_producer(items)
    raw = encode_wire(completed, type_name='WorkCompletion', bounds=bounds)
    ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=WORK_COMPLETION_MEDIA)
    return completed, ref, deepcopy(boundary), items


@pytest.mark.parametrize('wrong_owner', [False, True])
def test_control_only_records_reference_and_actual_saver_reads_then_exits(tmp_path, monkeypatch, wrong_owner):
    from demiflow.execution.contracts.checkpoint_control import CheckpointCaptureCommand
    with store_fixture(tmp_path) as (_, store, _):
        completed, ref, boundary, items = _completed_material(store)
        bounds, _, graph, physical, cut, works, _ = items
        work = works['c']
        allocation, boot, epoch = cut.work_assignments[work.work_id]
        assignment = SimpleNamespace(run_id='another-run' if wrong_owner else completed.run_id, action_id=completed.action_id,
            plan_id=completed.plan_id, plan_revision=completed.plan_revision, stages=(),
            lease=SimpleNamespace(allocation_id=allocation, boot_id=boot))
        services = SimpleNamespace(bounds=bounds, store=store, assignment=assignment, check_stop=lambda: None)
        command = CheckpointCaptureCommand(cut, identity('registered receiver capture'), 'business', work.work_id, epoch, 5000, None)
        gap = GapCapture(cut_id=cut.cut_id, capture_id=command.capture_id, work_id=work.work_id,
            assignment_epoch=epoch, stream=boundary['inputs'][0]['stream'], downstream_boundary=identity('fixed receiver'),
            processed=boundary['inputs'][0]['coverage'], pending=dict(kind='edge',through_route=0,blocks=[]), bounds=bounds)
        gap.adopt_saved_gap(boundary['gaps'][0])
        outputs = tuple({key: value for key, value in output.items() if key != 'data_ref'} for output in boundary['outputs'])
        handle = SnapshotHandle(command, work, services, time.monotonic()+5, identity('fixed receiver'),
            tuple(boundary['inputs']), outputs, {}, (), ChannelSetState((), bounds=bounds), b'{}',
            None, None, None, False, (), (), gap.retained_bytes, gaps=(gap,), physical=physical)
        executor = DataflowWorkerExecutor(services=services, mailbox=SimpleNamespace())
        executor._checkpoint_handle, executor._graph = handle, graph
        control_thread = current_thread()
        entered, release, finished = Event(), Event(), Event()
        read = store.read
        seen = []
        def blocked(reference, **kwargs):
            assert current_thread() is not control_thread, 'control receive performed storage I/O'
            if reference == ref:
                seen.append(reference)
                entered.set()
                assert release.wait(3)
            yield from read(reference, **kwargs)
        monkeypatch.setattr(store, 'read', blocked)
        message = dict(kind='checkpoint_frontier', cut_id=cut.cut_id, capture_id=command.capture_id,
            work_id=work.work_id, assignment_epoch=epoch, completion_ref=asdict(ref))
        saver = CheckpointSaver(finished.set)
        try:
            executor.receive(message)
            executor.receive(message)
            assert not seen and len(handle.completion_refs) == 1
            generation = executor._checkpoint_generation
            saver.submit(handle)
            assert entered.wait(2) and saver.take_completed() is None
            executor.receive(message)  # Same ref remains idempotent while actual I/O is blocked.
            assert executor._checkpoint_generation == generation
            release.set()
            assert finished.wait(3)
            saved_handle, contribution, error = saver.take_completed()
            assert saved_handle is handle
            if wrong_owner:
                assert isinstance(error, DataflowError) and error.code == 'FENCED'
                assert not handle.completion_refs[ref] and contribution is None
                return
            assert error is None
            assert contribution.local_boundary_ref is not None and handle.completion_refs[ref]
            assert gap.snapshot()['coverage']['blocks'][0]['rows'] == ((1, 2),)
            assert len(seen) == 1
        finally:
            release.set()
            saver.stop(deadline=time.monotonic()+3)
            handle.close_roots()


def test_completed_projection_uses_actual_codec_hook_and_rejects_insufficient_physical_workspace(tmp_path):
    from demiflow.execution.exchange.finite_boundary import project_completed_streams
    from test_finite_boundary_proof import finite_fixture
    with store_fixture(tmp_path) as (_, store, _):
        items, completed = finite_fixture(store, total=4)
        bounds, _, _, physical, *_ = items
        measured = []
        def call(function, *args, retained=0, **kwargs):
            measured.append((function.__name__, retained))
            return function(*args, resident_bytes=bounds.max_resident_bytes, retained=retained, **kwargs)
        result = project_completed_streams(completed, physical=physical, store=store, bounds=bounds, frame_call=call)
        assert result['outputs'][0]['coverage']['ranges'] == ((0, 4),)
        assert any(name == 'decode_metadata' for name, _ in measured)
        assert any(name == 'decode_frame' for name, _ in measured)
        assert max(retained for _, retained in measured) > 0
        def constrained(function, *args, retained=0, **kwargs):
            return function(*args, resident_bytes=128, retained=retained, **kwargs)
        with pytest.raises(DataflowError, match='budget'):
            project_completed_streams(completed, physical=physical, store=store, bounds=bounds, frame_call=constrained)
