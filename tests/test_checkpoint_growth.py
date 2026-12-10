"""Whole admission follows actual output jobs, not scalar execution permits."""
from types import SimpleNamespace
import threading
import time

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.kernels.concurrent_calls import ConcurrentCalls, invoke_callback, _CALL_COMPLETION
from demiflow.execution.worker.checkpoint_budget import (
    CheckpointEntryBound, CheckpointOutputBound, WorkCheckpointWindow,
)
from demiflow.execution.worker.checkpoint_window import CheckpointWindow, GROWTH_RESERVATION, growth_scope
from test_runtime_v3_inflight_calls import row


def window(size=2):
    entry = CheckpointEntryBound(('source', None), 1, (CheckpointOutputBound('edge', 2, 128, 2),))
    return CheckpointWindow(WorkCheckpointWindow('stage', size, {entry.entry: entry}, 4, 10000, {}), wake=lambda: None)


def test_input_waits_before_callback_and_only_original_captured_receipt_reopens_window():
    w = window()
    first, second = w.reserve(('source', None)), w.reserve(('source', None))
    assert w.reserve(('source', None)) is None
    assert w.pressure('partition')['sequence'] == 1
    assert w.pressure('partition') is None
    first.output('edge', 32)
    first.release()
    with pytest.raises(DataflowError, match='output owners'):
        w.capture('cut')
    second.release()
    w.capture('cut')
    assert w.reserve(('source', None)) is None
    with pytest.raises(DataflowError, match='original captured'):
        w.acknowledge('foreign')
    w.acknowledge('cut')
    third = w.reserve(('source', None))
    assert third is not None
    w.undo_empty(third)
    assert w.active == 0


@pytest.mark.parametrize('controlled', [False, True])
def test_queued_scalar_result_keeps_original_growth_until_downstream_handoff(controlled):
    returned, release_output = threading.Event(), threading.Event()
    from test_execution_slots_runtime import slots, OCCURRENCE
    owner, _ = slots()
    w = window(1)
    calls = ConcurrentCalls(1, check_stop=lambda: None,
        execution_slots=owner if controlled else None, occurrence_id=OCCURRENCE)
    reservation = w.reserve(('source', None))
    outputs = []
    def compute(slot):
        value = invoke_callback(lambda value: value, row(0))
        returned.set()
        yield value
        assert release_output.wait(3)
    try:
        with growth_scope(reservation):
            for value in calls.submit(compute, scope=lambda slot: 'a' * 64, input=row(0)):
                outputs.append(value)
                assert GROWTH_RESERVATION.get() is reservation
        reservation.release()
        assert returned.wait(2)
        assert w.active == 1 and w.reserve(('source', None)) is None
        release_output.set()
        deadline = time.monotonic() + 3
        while calls.pending and time.monotonic() < deadline:
            for value in calls.poll():
                outputs.append(value)
                assert GROWTH_RESERVATION.get() is reservation
        assert len(outputs) == 1 and not calls.pending and w.active == 0
    finally:
        release_output.set()
        calls.close(timeout=3)


def test_actual_child_outlives_result_end_without_freeing_growth():
    from test_execution_slots_runtime import slots, OCCURRENCE, wait_until
    owner, _ = slots()
    w, child_releases = window(1), []
    calls = ConcurrentCalls(1, check_stop=lambda: None, execution_slots=owner, occurrence_id=OCCURRENCE)
    reservation = w.reserve(('source', None))
    def compute(slot):
        child_releases.append(_CALL_COMPLETION.get().hold())
        yield invoke_callback(lambda value: value, row(0))
    try:
        with growth_scope(reservation):
            list(calls.submit(compute, scope=lambda slot: 'a' * 64, input=row(0)))
        reservation.release()
        wait_until(lambda: bool(child_releases))
        list(calls.poll(wait_for=True))
        # EOF of the outer callback cannot retire its actual child/input owner.
        assert calls.pending and w.active == 1 and not owner.callbacks_idle(OCCURRENCE)
        child_releases.pop()()
        list(calls.finish())
        assert not calls.pending and w.active == 0 and owner.callbacks_idle(OCCURRENCE)
    finally:
        for release in child_releases: release()
        calls.close(timeout=3)


def test_terminal_result_vector_is_charged_before_publish_without_releasing_window():
    entry = CheckpointEntryBound(('source', None), 1, (), 2, 128)
    w = CheckpointWindow(WorkCheckpointWindow('stage', 1, {entry.entry: entry}, 0, 0, {}), wake=lambda: None)
    call = w.reserve(entry.entry)
    call.output(None, 64)
    call.output(None, 64)
    with pytest.raises(DataflowError, match='whole invocation reservation'):
        call.output(None, 1)
    assert w.active == 1 and w.reserve(entry.entry) is None
    call.release()
    assert w.reserve(entry.entry) is None
    w.capture('original')
    w.acknowledge('original')
    assert w.reserve(entry.entry) is not None


def test_receipts_do_not_replenish_physical_outputs_or_live_unused_reservations():
    w, releases = window(1), []
    for cut in ('first', 'second'):
        call = w.reserve(('source', None))
        releases.extend(call.output('edge', 64) for _ in range(2))
        call.release()
        w.capture(cut)
        w.acknowledge(cut)
    assert w.active == 0 and w.reserve(('source', None)) is None
    releases[0]()
    releases[0]()  # The same original producer release is idempotent.
    assert w.reserve(('source', None)) is None
    releases[1]()
    call = w.reserve(('source', None))
    child = call.hold()
    last_output = call.output('edge', 16)
    call.release()
    assert w.active == 1
    child()
    # Its unused second result and unused bytes retire only with the child.
    w.capture('third')
    w.acknowledge('third')
    assert w.reserve(('source', None)) is None  # Three actual bodies remain.
    last_output()
    call = w.reserve(('source', None))
    assert call is not None
    w.undo_empty(call)


def test_physical_result_callback_does_not_retain_original_work_runner():
    import gc
    import weakref
    class Runner:
        def wake(self): pass
    runner = Runner()
    original = window(1)
    w = CheckpointWindow(original.spec, wake=runner.wake)
    call = w.reserve(('source', None))
    release = call.output('edge', 32)
    call.release()
    owner = weakref.ref(runner)
    del runner, call
    gc.collect()
    assert owner() is None
    release()


def test_original_restored_output_occupancy_is_initialized_once_and_only_retires():
    original = window(size=2)
    w = CheckpointWindow(original.spec, wake=lambda: None, restore_cut_id='a'*64, max_row_bytes=64)
    assert w.reserve(('source', None)) is None
    def projection(rows, sequence=1, generation='a'*64):
        return {'restore_cut_id': generation, 'sequence': sequence,
                'outputs': {'edge': {'rows': rows, 'deliveries': rows}}}
    w.restore_outputs(projection(8))
    assert w.reserve(('source', None)) is None
    for value in (projection(7, generation='b'*64), projection(7, sequence=0), projection(7)):
        with pytest.raises(DataflowError, match='generation|rewind'):
            w.restore_outputs(value)
    w.restore_outputs(projection(6, sequence=2))
    call = w.reserve(('source', None))
    assert call is not None and w.reserve(('source', None)) is None
    released = call.output('edge', 32)
    call.release()
    with pytest.raises(DataflowError, match='increase'):
        w.restore_outputs(projection(8, sequence=3))
    w.restore_outputs(projection(0, sequence=3))
    assert w._output_held['edge'] == [1, 32, 1]
    released()
    assert w._output_held['edge'] == [0, 0, 0]
    w.restore_outputs(projection(0, sequence=3))
    with pytest.raises(DataflowError, match='rewind'):
        w.restore_outputs(projection(6, sequence=2))


def test_restored_output_control_rejects_unknown_fields_and_bad_counts():
    from demiflow.execution.contracts.checkpoint_control import decode_restored_output_holds
    from test_runtime_v3_c import bounds
    value = {'restore_cut_id': 'a'*64, 'sequence': 1,
             'outputs': {'b'*64: {'rows': 2, 'deliveries': 2}}}
    assert decode_restored_output_holds(value, bounds=bounds())['outputs']['b'*64]['rows'] == 2
    for changed in ({**value, 'extra': 1}, {**value, 'sequence': True},
            {**value, 'outputs': {'b'*64: {'rows': 1, 'deliveries': 2}}}):
        with pytest.raises(DataflowError):
            decode_restored_output_holds(changed, bounds=bounds())


def test_failed_restored_output_projection_leaves_all_original_accounting_unchanged():
    from copy import deepcopy
    entry = CheckpointEntryBound(('source', None), 1, (
        CheckpointOutputBound('first', 1, 64, 1), CheckpointOutputBound('second', 1, 64, 1)))
    w = CheckpointWindow(WorkCheckpointWindow('stage', 2, {entry.entry: entry}, 4, 10000, {}),
        wake=lambda: None, restore_cut_id='a'*64, max_row_bytes=64)
    # A bad overlap discovered on the second edge must not install occupancy
    # on the first edge. This models a corrupt restored owner counter, not a
    # new business admission bypassing the original reserve guard.
    w._output_held['second'] = [3, 192, 3]
    original = deepcopy((w._output_held, w._restored_outputs, w._restore_sequence))
    with pytest.raises(DataflowError, match='one original window'):
        w.restore_outputs({'restore_cut_id': 'a'*64, 'sequence': 1, 'outputs': {
            'first': {'rows': 2, 'deliveries': 2}, 'second': {'rows': 2, 'deliveries': 2}}})
    assert (w._output_held, w._restored_outputs, w._restore_sequence) == original


def test_original_block_admission_is_atomic_and_keeps_each_row_output_owner():
    w = window(4)
    first = w.reserve(('source', None))
    before = (w._next, w._active, {k: tuple(v) for k, v in w._output_held.items()})
    assert w.reserve_many(('source', None), 4) is None
    assert before == (w._next, w._active, {k: tuple(v) for k, v in w._output_held.items()})
    batch = w.reserve_many(('source', None), 3)
    assert [value.sequence for value in batch] == [2, 3, 4]
    releases = [value.output('edge', 32) for value in batch]
    first.release()
    for value in batch:
        value.release()
    assert w._output_held['edge'] == [3, 96, 3]
    w.capture('cut')
    w.acknowledge('cut')
    for callback in releases:
        callback()
    assert w._output_held['edge'] == [0, 0, 0]
