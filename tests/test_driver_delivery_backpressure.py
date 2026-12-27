"""Bounded deferred business events must not block original release receipts."""
from collections import deque
from types import SimpleNamespace
import time

from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.contracts.dataflow_errors import DataflowError


def event(kind, owner='producer'):
    return SimpleNamespace(kind=kind, allocation_id=owner, work_id=owner, assignment_epoch=1)


def test_deferred_data_preserves_eoi_order_and_original_global_ack_slot():
    driver = DataflowExecution.__new__(DataflowExecution)
    data, eoi, ack = event('data'), event('eoi'), event('ack', 'consumer')
    driver._polled_events = deque((data, eoi))
    driver._control_poll_rotation = 0
    driver._control_residency = None
    # Two retained business events plus one actual receipt share the original
    # global ceiling. A full two-slot deque cannot authorize a third read.
    driver._bounds = SimpleNamespace(max_pending_events=3)
    driver._services = SimpleNamespace(execution_shares=None, journal_service=SimpleNamespace(
        poll_replies=lambda **kw: ()))
    polls, handled = [], []
    outgoing = deque((ack,))
    def poll_consumer(**kwargs):
        polls.append(kwargs['max_events'])
        return (outgoing.popleft(),) if outgoing else ()
    def poll_full(**kwargs):
        assert kwargs['max_events'] == 1
        return ()  # Original producer events are already owned by the driver.
    driver._endpoints = {'producer': SimpleNamespace(poll=poll_full),
                         'consumer': SimpleNamespace(poll=poll_consumer)}
    driver._validate_event = lambda value: None
    driver._update_checkpoint_wait_clock = lambda: None
    def handle(value):
        if value is data and ack not in handled:
            raise DataflowError('CAPACITY_PENDING', 'Original lane needs its receipt', retryable=True)
        handled.append(value)
    driver._handle_event = handle
    driver._poll_control(time.monotonic() + 1)
    assert handled == [ack] and list(driver._polled_events) == [data, eoi]
    driver._poll_control(time.monotonic() + 1)
    assert handled == [ack, data, eoi] and not driver._polled_events
    assert polls == [1, 1]


def test_busy_independent_idle_retries_once_per_poll_and_keeps_ack_live():
    driver = DataflowExecution.__new__(DataflowExecution)
    idle, finished, ack = event('idle'), event('work_finished'), event('ack')
    driver._polled_events = deque((idle, finished))
    driver._control_poll_rotation = 0
    driver._control_residency = None
    driver._bounds = SimpleNamespace(max_pending_events=4)
    driver._services = SimpleNamespace(execution_shares=None, journal_service=SimpleNamespace(
        poll_replies=lambda **kw: ()))
    replies, attempts = [ack], []
    driver._endpoints = {'producer': SimpleNamespace(poll=lambda **kw: [replies.pop()] if replies else []),
                         'receiver': SimpleNamespace(poll=lambda **kw: [])}
    driver._validate_event = lambda value: None
    driver._update_checkpoint_wait_clock = lambda: None

    def handle(value):
        attempts.append(value)
        if value is idle and len(attempts) == 1:
            raise DataflowError('CAPACITY_PENDING', 'workspace busy', retryable=True)

    driver._handle_event = handle
    driver._poll_control(time.monotonic() + 1)
    assert attempts == [idle, ack] and list(driver._polled_events) == [idle, finished]
    driver._poll_control(time.monotonic() + 1)
    assert attempts == [idle, ack, idle, finished] and not driver._polled_events


def test_received_only_control_turn_never_rearms_mailbox_but_handles_original_event():
    driver = DataflowExecution.__new__(DataflowExecution)
    driver._polled_events = deque()
    driver._control_poll_rotation = 0
    driver._control_residency = None
    driver._bounds = SimpleNamespace(max_pending_events=3)
    driver._services = SimpleNamespace(execution_shares=None, journal_service=SimpleNamespace(
        poll_replies=lambda **kw: ()))
    original = event('progress')
    outgoing, handled = deque((original,)), []
    def forbidden(**kwargs):
        raise AssertionError('Original receive drain started another mailbox read')
    def received(**kwargs):
        return (outgoing.popleft(),) if outgoing else ()
    driver._endpoints = {'producer': SimpleNamespace(poll=forbidden, poll_received=received)}
    driver._validate_event = lambda value: None
    driver._update_checkpoint_wait_clock = lambda: None
    driver._handle_event = handled.append
    driver._poll_control(time.monotonic() + 1, received_only=True)
    assert handled == [original] and not driver._polled_events


def test_ray_route_binding_settles_original_receive_window_without_extending_deadline():
    import pytest
    from demiflow.execution.contracts.recovery_contract import MAX_DOCUMENT_BYTES
    from demiflow.execution.scheduler.control_budget import ControlBudget
    budget = ControlBudget(capacity_bytes=16 << 20, completion_bytes=2 << 20,
        ingress_bytes=4 << 20, failure_bytes=2 << 20, optional_bytes=65536)
    original = budget.acquire(('original', 'pull'), 4096 + 3 * MAX_DOCUMENT_BYTES, lane='ingress')
    driver = DataflowExecution.__new__(DataflowExecution)
    driver._policy = SimpleNamespace(provider='ray_core')
    driver._control_residency = SimpleNamespace(budget=budget)
    driver._check_stop = lambda: None
    driver._endpoints = driver._by_partition = {}
    driver._physical = SimpleNamespace(operator_checkpoint=object(), stages=(), exchanges=())
    observed = []
    driver._terminal = SimpleNamespace(closed=False)
    driver._exchange = SimpleNamespace(wait_routes=False, bind_admission=lambda *args, **kwargs: observed.append('bound'))
    driver._graph = SimpleNamespace(terminals=())
    deadline = time.monotonic() + 1
    def settle(until, *, received_only):
        assert received_only and until <= deadline and not original.released
        observed.append('received')
        original.release()
    driver._poll_control = settle
    driver._bind_live_transport(deadline=deadline)
    assert observed == ['received', 'bound'] and not any(budget.usage().values())
    original = budget.acquire(('original', 'pull'), 4096 + 3 * MAX_DOCUMENT_BYTES, lane='ingress')
    try:
        with pytest.raises(DataflowError, match='DEADLINE_EXCEEDED'):
            driver._bind_live_transport(deadline=time.monotonic() - 1)
        assert not original.released and observed == ['received', 'bound']
    finally:
        original.release()
