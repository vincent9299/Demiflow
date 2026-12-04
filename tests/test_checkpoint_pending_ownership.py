"""Receipts retire fixed logical work, never the original live output owner."""
from types import MappingProxyType

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.checkpoint_budget import (
    WorkCheckpointWindow, CheckpointEntryBound, CheckpointOutputBound,
)
from demiflow.execution.worker.checkpoint_window import CheckpointWindow


def window():
    entry = CheckpointEntryBound(('operator', 'main'), 1,
        (CheckpointOutputBound('edge', 1, 32, 1),))
    spec = WorkCheckpointWindow('stage', 2,
        MappingProxyType({entry.entry: entry}), 4, 1024, MappingProxyType({}))
    return CheckpointWindow(spec, wake=lambda: None, max_row_bytes=32)


def test_safe_pending_ack_retains_original_call_and_unused_output():
    value = window()
    slow = value.reserve(('operator', 'main'))
    actual_exit = slow.hold(snapshot_safe=True)
    slow.release()
    fast = value.reserve(('operator', 'main'))
    fast.release()
    assert value.reserve(('operator', 'main')) is None
    value.capture('cut-1', safe_pending=True)
    held = {edge: tuple(counts) for edge, counts in value._output_held.items()}
    value.acknowledge('cut-1')
    assert value.active == 1
    assert {edge: tuple(counts) for edge, counts in value._output_held.items()} == held
    another = value.reserve(('operator', 'main'))
    assert another is not None
    assert value.reserve(('operator', 'main')) is None
    another.release()
    # A real late response consumes its ORIGINAL output reservation. Its body
    # survives both iterator exit and the old receipt until transport releases.
    body_exit = slow.output('edge', 7)
    actual_exit()
    assert value.active == 0 and value._output_held['edge'] == [1, 7, 1]
    assert value.reserve(('operator', 'main')) is None  # Late result belongs next cut.
    value.capture('cut-2', safe_pending=True)
    value.acknowledge('cut-2')
    assert value._output_held['edge'] == [1, 7, 1]
    body_exit()
    assert value._output_held['edge'] == [0, 0, 0]
    assert value.reserve(('operator', 'main')) is not None


def test_unknown_mutable_owner_cannot_opt_into_pending_capture():
    value = window()
    call = value.reserve(('operator', 'main'))
    child_exit = call.hold()
    call.release()
    assert not value.snapshot_ready
    with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
        value.capture('cut', safe_pending=True)
    child_exit()
    value.capture('cut', safe_pending=True)
    value.acknowledge('cut')


def test_old_receipt_cannot_ack_late_work_or_refund_live_output():
    value = window()
    call = value.reserve(('operator', 'main'))
    actual_exit = call.hold(snapshot_safe=True)
    call.release()
    value.capture('cut', safe_pending=True)
    value.acknowledge('cut')
    with pytest.raises(DataflowError, match='FENCED'):
        value.acknowledge('cut')
    assert value.active == 1 and value._output_held['edge'] == [1, 32, 1]
    actual_exit()


def test_unstarted_restore_is_logical_pending_until_real_close_without_starting_io():
    from demiflow.execution.kernels.concurrent_calls import ConcurrentCalls
    from demiflow.execution.kernels.operator import OperatorKernel
    from test_runtime_v3_x import make_record
    calls = ConcurrentCalls(1, check_stop=lambda: None, snapshot_pending=True)
    invoked = []
    image = dict(slot=0, input=make_record({'value': 'original'}), scope='f' * 64, emitted=0)
    calls.restore([image], slots=[], compute=lambda slot, value: invoked.append(value), defer=True)
    kernel = OperatorKernel.__new__(OperatorKernel)
    kernel._calls = calls
    assert kernel.pending_calls and not kernel.physical_calls_pending
    assert calls.snapshot() == [image] and not invoked
    calls.close(timeout=1)
    assert not kernel.pending_calls and not kernel.physical_calls_pending and not invoked


def test_restored_call_without_original_output_occupancy_leaves_timer_and_control_live():
    from types import SimpleNamespace
    from demiflow.execution.kernels.concurrent_calls import ConcurrentCalls
    from demiflow.execution.kernels.operator import OperatorKernel
    from test_runtime_v3_x import make_record
    calls = ConcurrentCalls(1, check_stop=lambda: None, snapshot_pending=True)
    invoked = []
    original = make_record({'value': 'original'})
    image = dict(slot=0, input=original, scope='f' * 64, emitted=0)
    calls.restore([image], slots=[], compute=lambda slot, value: invoked.append(value) or iter(()), defer=True)
    kernel = OperatorKernel.__new__(OperatorKernel)
    kernel._calls, kernel._instances = calls, []
    kernel._recovery_buffering = False
    # Deliberately expired: polling must neither remove this complete next
    # batch nor enter a slot wait before the original recovery admission.
    kernel._batch, kernel._batch_deadline = [make_record({'value': 'next'})], 0
    kernel._spec = SimpleNamespace(kind='embedding', configuration={})
    try:
        assert not calls.activate_restored(lambda: None)
        assert not kernel.input_ready('main')
        assert list(kernel.poll()) == []
        assert len(kernel._batch) == 1 and kernel._batch_deadline == 0
        assert calls.snapshot() == [image] and not invoked
        # The original control can now grant occupancy and activate exactly
        # the saved call; no fresh scope or response is manufactured.
        assert calls.activate_restored()
        assert list(calls.finish()) == [] and invoked == [original]
        assert kernel.input_ready('main')
    finally:
        calls.close(timeout=1)


def test_unchanged_partial_batch_does_not_reacquire_and_wake_its_output_window():
    from types import SimpleNamespace
    from demiflow.execution.kernels.operator import OperatorKernel
    from test_runtime_v3_x import make_record
    kernel = OperatorKernel.__new__(OperatorKernel)
    kernel._calls, kernel._batch_membership = None, object()
    kernel._batch, kernel._batch_ordinal = [make_record({'x': 1})], 0
    kernel._batch_deadline = None
    kernel._services = SimpleNamespace(clock_ms=lambda: 10)
    assert kernel.needs_batch_poll
    # This exact membership was inspected once and remains a partial batch.
    kernel._batch_scan = (id(kernel._batch), 0, 1)
    assert not kernel.needs_batch_poll
    kernel._batch_deadline = 11
    assert not kernel.needs_batch_poll
    kernel._batch_deadline = 10
    assert kernel.needs_batch_poll
    kernel._batch_deadline = None
    kernel._batch.append(make_record({'x': 2}))
    assert kernel.needs_batch_poll  # Changed membership must be checked again.


def test_passive_pending_shape_cannot_grant_mutable_owner_snapshot_authority(tmp_path):
    from types import SimpleNamespace
    from compile_contract_corpus import Context
    from test_unified_operator_execution import _kernel
    from test_native_prompt_owners import FirstThree
    from demiflow.execution.operator_bindings.state import snapshot_ready
    context = Context(tmp_path)
    def model(**options):
        return _kernel(context.rows().map_prompt('enrich', config=context.pack,
            inputs={'payload': 'item'}, output='answer', **options))
    plain, mutable = model(), model(when=FirstThree(tmp_path/'predicate-events'))
    plain_fact = plain.configuration['execution_contract']['pending_image']
    mutable_fact = mutable.configuration['execution_contract']['pending_image']
    assert plain_fact['snapshot_pending'] is True
    assert mutable_fact['input_rows'] == plain_fact['input_rows'] == 1
    assert mutable_fact['snapshot_pending'] is False
    trusted = SimpleNamespace(_native_recovery=SimpleNamespace(row_local=True))
    assert snapshot_ready(trusted, spec=plain, pending=True)
    assert not snapshot_ready(trusted, spec=mutable, pending=True)
    assert snapshot_ready(trusted, spec=mutable, pending=False)
    assert not snapshot_ready(object(), spec=plain, pending=True)


@pytest.mark.parametrize('change', [
    {'input_rows': 2}, {'output_rows': 2}, {'concurrent_calls': 2},
    {'material_refs': 65}, {'snapshot_pending': 1}, {'unknown_authority': True},
])
def test_sealed_pending_fact_rejects_invented_members_and_authority(tmp_path, change):
    from dataclasses import replace
    from compile_contract_corpus import Context
    from test_unified_operator_execution import _kernel
    from demiflow.execution.contracts.dataflow import thaw_json
    context = Context(tmp_path)
    spec = _kernel(context.rows().map_prompt('enrich', config=context.pack,
        inputs={'payload': 'item'}, output='answer', concurrency=1))
    configuration = thaw_json(spec.configuration)
    configuration['execution_contract']['pending_image'].update(change)
    with pytest.raises(DataflowError, match='Invalid sealed operator execution contract'):
        replace(spec, configuration=configuration)


def test_sealed_mutable_state_cannot_claim_pending_snapshot(tmp_path):
    from dataclasses import replace
    from compile_contract_corpus import Context
    from test_unified_operator_execution import _kernel
    from test_native_prompt_owners import FirstThree
    from demiflow.execution.contracts.dataflow import thaw_json
    context = Context(tmp_path)
    spec = _kernel(context.rows().map_prompt('enrich', config=context.pack,
        inputs={'payload': 'item'}, output='answer', when=FirstThree(tmp_path/'predicate-events')))
    configuration = thaw_json(spec.configuration)
    configuration['execution_contract']['pending_image']['snapshot_pending'] = True
    with pytest.raises(DataflowError, match='Invalid sealed operator execution contract'):
        replace(spec, configuration=configuration)


def test_gap_admission_does_not_keep_released_stable_images_alive():
    import gc
    import weakref
    from types import SimpleNamespace
    from demiflow.execution.worker.snapshot import SnapshotHandle, _bind_gap_admission
    from demiflow.execution.worker.frame_workspace import FrameWorkspace
    from test_d14_gap_capture import capture
    from test_d11_transports import bounds
    limit = bounds.__wrapped__()
    gap = capture(limit)
    workspace = FrameWorkspace(65536, lambda _: None)
    handle = SnapshotHandle(SimpleNamespace(capture_id='capture'), None,
        SimpleNamespace(bounds=limit), 0, 'fixed', (), (), {'kernel': b'stable'}, (),
        None, b'{}', None, None, None, False, (), (), 100,
        gaps=(gap,), workspace=workspace)
    _bind_gap_admission(handle)
    callback = gap._capture_admission
    callback(1024)
    assert workspace.query() == 65536 - 1124
    reference = weakref.ref(handle)
    was_enabled = gc.isenabled()
    gc.disable()
    try:
        handle.close_roots()
        workspace.release_capture('capture')
        del handle
        assert reference() is None, 'physical release must not wait for cyclic GC'
        assert gap._capture_admission is None and workspace.query() == 65536
        with pytest.raises(DataflowError, match='FENCED'):
            callback(2048)
    finally:
        if was_enabled:
            gc.enable()
