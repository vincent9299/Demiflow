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
