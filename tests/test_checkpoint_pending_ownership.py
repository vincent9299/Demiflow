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
