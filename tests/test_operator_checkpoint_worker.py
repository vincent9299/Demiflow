"""Real saver/thread interleavings: slow neighbors, coalescing and exit custody."""
from copy import deepcopy
from types import SimpleNamespace
import threading
import time

import pytest

from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.frame_workspace import FrameWorkspace
from demiflow.execution.worker.operator_checkpoints import OperatorCheckpointSlot, OperatorCheckpoints
from demiflow.execution.worker.snapshot import CheckpointSaver
from test_operator_checkpoint_contract import unit
from test_runtime_v3_x import make_bounds


@pytest.mark.parametrize('retryable', [False, True])
def test_original_business_failure_prevents_a_second_driver_or_runner_step(monkeypatch, retryable):
    from contextlib import nullcontext
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    from demiflow.execution.worker import terminal_stop, work_frontier
    runner = object.__new__(WorkerGraphRunner)
    runner._step_lock = threading.Lock()
    runner.e = SimpleNamespace(_frame_workspace=SimpleNamespace(business_scope=nullcontext))
    calls = []
    error = DataflowError('CAPACITY_PENDING', 'original wait', retryable=True) if retryable else RuntimeError('original failure')
    def advance(**kwargs):
        calls.append(1)
        raise error
    runner._step_owned = advance
    monkeypatch.setattr(terminal_stop, 'apply_authorized_closes', lambda owner: None)
    monkeypatch.setattr(work_frontier, 'publish_frontiers', lambda owner: False)
    with pytest.raises(type(error), match='original'):
        runner.step(max_records=1, deadline_ms=50)
    if retryable:
        with pytest.raises(DataflowError, match='original wait'):
            runner.step(max_records=1, deadline_ms=50)
        assert len(calls) == 2
    else:
        result = runner.step(max_records=1, deadline_ms=50)
        assert result.processed == 0 and result.blocked and not result.end_of_input
        assert len(calls) == 1


def controller(*, saved=None, size=65536, register=None, bounds=None):
    wake = threading.Event()
    workspace = FrameWorkspace(size, lambda *args: wake.set())
    saver = CheckpointSaver(wake.set)
    received = []
    units = OperatorCheckpoints(saver=saver, workspace=workspace, bounds=bounds or make_bounds(),
        deadline=time.monotonic()+30, saved=saved or (lambda *args: received.append(args)), wake=wake.set,
        register=register)
    return units, workspace, wake, received


def slot(name, *, capture=None, persist=None, close=None, safe=None, confirmed_version=0, issued_version=None, bounds=None, unit_value=None, flush_delay_seconds=0):
    origin = dict(attempt=1, fence='fence', work_id='b'*64, allocation_id='allocation', boot_id='boot', assignment_epoch=1)
    return OperatorCheckpointSlot(unit(name) if unit_value is None else unit_value, bounds=bounds or make_bounds(), origin=origin,
        capture=capture or (lambda candidate: SimpleNamespace(value=name)),
        persist=persist or (lambda handle, **kwargs: handle.value),
        close_capture=close or (lambda handle: None), safe=safe or (lambda: True), capture_bytes=1024,
        confirmed_version=confirmed_version, issued_version=issued_version,
        flush_delay_seconds=flush_delay_seconds)


@pytest.mark.parametrize('shared', [False, True])
def test_frozen_body_returns_unused_capacity_while_original_write_is_still_active(shared):
    entered, release = threading.Event(), threading.Event()
    owner, workspace, wake, saved = controller(size=4096)
    def persist(handle, **kwargs):
        entered.set()
        assert release.wait(5)
        return handle.value
    members = [slot(name, capture=lambda candidate: SimpleNamespace(
        value=candidate['unit']['occurrence_id'], retained_bytes=256, capture_bytes=512), persist=persist)
        for name in ('a', 'b')[:2 if shared else 1]]
    for member in members:
        owner.add(member)
    if shared:
        owner.add_group(tuple(member.unit_id for member in members))
    try:
        with members[0].mutation():
            pass
        assert owner.schedule() and entered.wait(2)
        assert workspace.query() == workspace.limit - 512 * len(members)
        # Fits only after unused frozen capacity was returned. The actual
        # capture roots remain charged while physical I/O is still blocked.
        with workspace.business_scope():
            workspace.claim('business', workspace.limit - 512 * len(members))
            with pytest.raises(DataflowError, match='Physical codec'):
                workspace.claim('business', workspace.limit - 512 * len(members) + 1)
    finally:
        release.set()
        owner.stop(deadline=owner.deadline)
    assert workspace.query() == workspace.limit


def test_registration_wait_and_capture_pressure_keep_same_candidate_without_holding_business_lock():
    requests, captures, state = [], [], [0]
    def register(candidate):
        requests.append(candidate)
        changed = threading.Event()
        def business():
            with local.mutation():
                state[0] += 1
            changed.set()
        thread = threading.Thread(target=business)
        thread.start()
        try:
            assert changed.wait(2), 'Registration enqueue held the operator mutation lock'
        finally:
            thread.join(2)
        if len(requests) == 1:
            raise DataflowError('CAPACITY_PENDING', 'Original mailbox is full')
    def capture(candidate):
        captures.append(candidate)
        if len(captures) == 1:
            raise DataflowError('CAPACITY_PENDING', 'Temporary capture overlap')
        return SimpleNamespace(value=state[0])
    units, workspace, wake, saved = controller(register=register)
    local = slot('a', capture=capture, confirmed_version=2, issued_version=5)
    units.add(local)
    with local.mutation():
        pass
    try:
        assert not units.schedule() and not captures
        assert not units.schedule() and not captures
        assert requests[0] == requests[1]
        candidate = requests[0]
        assert candidate['version'] == 6 and candidate['expected_version'] == 2
        assert not units.schedule() and len(requests) == 2
        units.registered(candidate)
        assert not units.schedule() and local.current.candidate == candidate and not local.failed
        with local.mutation():
            state[0] = 7
        assert units.schedule()
        receive(units, wake)
        assert captures == [candidate, candidate] and saved[0][1] == 7
        units.confirm(candidate)
        units.registered(candidate)  # A duplicate response cannot reopen it.
        assert local.current is None and workspace.query() == workspace.limit
    finally:
        units.stop(deadline=units.deadline)


def receive(units, wake):
    deadline = time.monotonic()+5
    while time.monotonic() < deadline:
        wake.clear()
        if units.poll():
            return
        wake.wait(.05)
    pytest.fail('Original physical saver did not exit')


def test_dirty_tail_safe_point_and_completion_wake_without_new_business_input():
    ready = [False]
    units, workspace, wake, saved = controller()
    local = slot('a', safe=lambda: ready[0])
    units.add(local)
    try:
        with local.mutation():
            pass
        assert wake.is_set() and not units.schedule()
        wake.clear()
        with local.mutation():
            ready[0] = True
        assert wake.is_set()  # It was already dirty while its iterator ran.
        assert units.schedule()
        receive(units, wake)
        units.confirm(saved[-1][0])
        wake.clear()
        local.complete()
        assert wake.is_set() and local.final and local.dirty
    finally:
        units.stop(deadline=units.deadline)
    assert workspace.query() == workspace.limit


def test_capture_pressure_does_not_spin_on_its_own_workspace_release():
    calls = []
    units = None
    def register(candidate):
        units.registered(candidate)
    def capture(candidate):
        calls.append(candidate)
        if len(calls) == 1:
            raise DataflowError('CAPACITY_PENDING', 'Temporary original capture pressure')
        return SimpleNamespace(value='tail')
    units, workspace, wake, saved = controller(register=register)
    local = slot('tail', capture=capture)
    units.add(local)
    try:
        with local.mutation():
            pass
        assert not units.schedule()
        assert not units.schedule() and len(calls) == 1
        assert units.next_wakeup() > time.monotonic()
        assert not units.schedule() and len(calls) == 1
        with local.mutation():
            pass
        assert units.schedule()  # Actual progress can retry before the timer.
        receive(units, wake)
        assert calls[0] == calls[1]
        units.confirm(saved[-1][0])
        assert units.next_wakeup() is None
    finally:
        units.stop(deadline=units.deadline)
    assert workspace.query() == workspace.limit


@pytest.mark.parametrize('busy_first', [False, True])
def test_idle_operator_captures_while_neighbor_runs_and_dirty_tail_coalesces(tmp_path, busy_first):
    units, workspace, wake, received = controller()
    slow_entered, slow_release = threading.Event(), threading.Event()
    save_entered, save_release = threading.Event(), threading.Event()
    state, captures, writes = [1], [], []
    def capture(candidate):
        captures.append(state[0])
        return SimpleNamespace(value=state[0])
    def persist(handle, **kwargs):
        save_entered.set()
        assert save_release.wait(5)
        path = tmp_path / ('immutable-' + str(handle.value))
        path.write_text(str(handle.value))
        writes.append(handle.value)
        return path
    a, b = slot('a', capture=capture, persist=persist), slot('b')
    units.add(b if busy_first else a); units.add(a if busy_first else b)
    with a.mutation():
        pass
    def slow_business():
        with b.mutation():
            slow_entered.set()
            assert slow_release.wait(5)
    thread = threading.Thread(target=slow_business)
    thread.start()
    try:
        assert slow_entered.wait(1)
        assert units.schedule()  # B still owns its long-running mutation lock.
        assert save_entered.wait(1)
        for value in range(2, 102):
            with a.mutation():
                state[0] = value
        assert captures == [1] and not units.schedule()
        save_release.set()
        receive(units, wake)
        first = received[0][0]
        assert received[0][1].read_text() == '1'
        assert not units.saver.busy
        assert not units.schedule()  # A's previous local confirmation is pending.
        units.confirm(first)
        assert units.schedule()
        receive(units, wake)
        assert captures == [1, 101] and writes == [1, 101]
        units.confirm(received[1][0])
        assert workspace.query() == workspace.limit
    finally:
        slow_release.set(); save_release.set()
        thread.join(2)
        units.stop(deadline=time.monotonic()+2)
    assert not thread.is_alive()


def test_downstream_waiting_for_confirmation_does_not_occupy_upstream_saver():
    units, workspace, wake, received = controller()
    downstream, upstream = slot('downstream'), slot('upstream')
    units.add(downstream); units.add(upstream)
    with downstream.mutation():
        pass
    with upstream.mutation():
        pass
    try:
        assert units.schedule()
        receive(units, wake)
        waiting = downstream.current
        assert waiting.state == 'saved'
        assert units.schedule()
        receive(units, wake)
        assert [value[1] for value in received] == ['downstream', 'upstream']
        units.confirm(received[1][0])
        assert downstream.current is waiting
        units.confirm(received[0][0])
        assert workspace.query() == workspace.limit
    finally:
        units.stop(deadline=time.monotonic()+2)


def test_save_timeout_retains_memory_until_actual_writer_exit(tmp_path):
    units, workspace, wake, _ = controller()
    entered, release, exited = threading.Event(), threading.Event(), threading.Event()
    closed = []
    def persist(handle, **kwargs):
        try:
            entered.set()
            assert release.wait(5)
            (tmp_path / 'finished').write_text(handle.value)
            return 'durable'
        finally:
            exited.set()
    a = slot('a', persist=persist, close=lambda handle: closed.append(handle.value))
    units.add(a)
    with a.mutation():
        pass
    assert units.schedule() and entered.wait(1)
    try:
        with pytest.raises(DataflowError, match='still owns'):
            units.stop(deadline=time.monotonic()+.02)
        assert not exited.is_set() and not closed
        assert workspace.query() < workspace.limit
        assert a.current.handle is not None
    finally:
        release.set()
        units.stop(deadline=time.monotonic()+2)
    assert exited.is_set() and closed == ['a']
    assert workspace.query() == workspace.limit


def test_transient_capture_pressure_unwinds_without_poisoning_business():
    units, workspace, wake, received = controller()
    attempts = []
    def capture(candidate):
        attempts.append(candidate['version'])
        if len(attempts) == 1:
            raise DataflowError('CAPACITY_PENDING', 'temporary capture overlap')
        return SimpleNamespace(value='original')
    a = slot('a', capture=capture)
    units.add(a)
    with a.mutation():
        pass
    try:
        assert not units.schedule()
        assert workspace.query() == workspace.limit
        assert a.current is None and a.dirty and not a.failed
        assert units.schedule()
        receive(units, wake)
        units.confirm(received[0][0])
        assert workspace.query() == workspace.limit
    finally:
        units.stop(deadline=time.monotonic()+2)


def test_saved_notification_retry_keeps_one_original_save_and_fences_wrong_receipts():
    sent, writes = [], []
    def saved(candidate, result):
        sent.append(candidate)
        if len(sent) == 1:
            raise ConnectionError('saved notification outcome unknown')
    units, workspace, wake, _ = controller(saved=saved)
    a = slot('a', persist=lambda handle, **kwargs: writes.append(handle.value))
    units.add(a)
    a.complete()  # An empty/tail unit must save without waiting for another row.
    try:
        assert units.schedule()
        with pytest.raises(ConnectionError):
            receive(units, wake)
        assert units.poll() and len(writes) == 1 and sent[0] == sent[1]
        candidate = sent[0]
        forged = thaw_json(candidate); forged['origin']['boot_id'] = 'foreign'
        with pytest.raises(DataflowError, match='changed its binding'):
            units.confirm(forged)
        units.confirm(candidate)
        units.confirm(candidate)
        with pytest.raises(DataflowError, match='no original local candidate'):
            units.confirm(forged)
        assert not units.schedule() and a.final
    finally:
        units.stop(deadline=time.monotonic()+2)


def test_failed_capture_close_keeps_original_hold_until_physical_cleanup():
    units, workspace, wake, _ = controller()
    attempts = []
    def close(handle):
        attempts.append(handle.value)
        if len(attempts) == 1:
            raise OSError('capture close has not exited')
    a = slot('a', close=close)
    units.add(a)
    with a.mutation():
        pass
    assert units.schedule()
    try:
        with pytest.raises(OSError, match='has not exited'):
            receive(units, wake)
        assert a.current.handle is not None
        assert workspace.query() < workspace.limit
        assert not units.schedule()
    finally:
        units.stop(deadline=time.monotonic()+2)
    assert attempts == ['a', 'a']
    assert workspace.query() == workspace.limit
