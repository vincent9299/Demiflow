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
    class Slots:
        generation = 1
        def try_begin(self, occurrence): return object()
        def finish(self, permit): returned.set()
        def notify_demand(self, *args): pass
    w = window(1)
    calls = ConcurrentCalls(1, check_stop=lambda: None,
        execution_slots=Slots() if controlled else None, occurrence_id='node')
    reservation = w.reserve(('source', None))
    outputs = []
    def compute(slot):
        value = invoke_callback(lambda value: value, SimpleNamespace(encoded_bytes=1))
        returned.set()
        yield value
        assert release_output.wait(3)
    try:
        with growth_scope(reservation):
            for value in calls.submit(compute, scope=lambda slot: 'a' * 64):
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
    class Slots:
        generation = 1
        def try_begin(self, occurrence): return object()
        def finish(self, permit): pass
        def notify_demand(self, *args): pass
    w, child_releases = window(1), []
    calls = ConcurrentCalls(1, check_stop=lambda: None, execution_slots=Slots(), occurrence_id='node')
    reservation = w.reserve(('source', None))
    def compute(slot):
        child_releases.append(_CALL_COMPLETION.get().hold())
        yield invoke_callback(lambda value: value, SimpleNamespace(encoded_bytes=1))
    try:
        with growth_scope(reservation):
            list(calls.submit(compute, scope=lambda slot: 'a' * 64))
        reservation.release()
        list(calls.finish())
        assert not calls.pending and w.active == 1
        child_releases.pop()()
        assert w.active == 0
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
