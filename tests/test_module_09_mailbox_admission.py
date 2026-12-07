"""The nonblocking notification port has the same original byte boundary."""
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow import WorkerEvent, thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.mailbox import ControlMailbox
from demiflow.planning.dataflow_policy import resolve_runtime_policy


@pytest.mark.parametrize('method', ['send', 'try_send'])
@pytest.mark.parametrize('full', [False, True])
def test_actual_oversized_notification_cannot_change_original_outbox(method, full):
    bounds = replace(resolve_runtime_policy({}, {}, provider='local')[1],
                     max_control_bytes=2048, max_pending_events=2)
    mailbox = ControlMailbox(bounds=bounds, check_stop=lambda: None)
    value = WorkerEvent(schema='demiflow.dataflow_event.v4', kind='progress',
        operation_id='a'*64, run_id='run', attempt=1, fence='fence',
        allocation_id='allocation', boot_id='boot', plan_revision=0,
        scope_id='scope', controller_epoch=1, work_id='b'*64,
        assignment_epoch=1, payload_ref=None, payload={'occurrence_id': 'd'*64, 'partition_id': 'p',
            'metrics': {'rows_output': 0}})
    oversized = replace(value, operation_id='c'*64, payload={'padding': 'x'*bounds.max_control_bytes})
    try:
        if full:
            assert mailbox.try_send(value)
        before = tuple(mailbox._outbox)
        with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
            getattr(mailbox, method)(oversized)
        assert tuple(mailbox._outbox) == before
        assert not mailbox._pending
        assert mailbox.drain(max_events=2) == before
    finally:
        mailbox.close()


def test_original_return_lane_preserves_all_business_event_order():
    from dataclasses import asdict
    from demiflow.execution.contracts.control_memory import control_completion
    from demiflow.execution.contracts.execution_shares import ExecutionShareReturn
    bounds = replace(resolve_runtime_policy({}, {}, provider='local')[1], max_pending_events=4)
    mailbox = ControlMailbox(bounds=bounds, check_stop=lambda: None)
    value = WorkerEvent(schema='demiflow.dataflow_event.v4', kind='progress',
        operation_id='a'*64, run_id='run', attempt=1, fence='fence',
        allocation_id='allocation', boot_id='boot', plan_revision=0,
        scope_id='scope', controller_epoch=1, work_id='b'*64,
        assignment_epoch=1, payload_ref=None, payload={'occurrence_id': 'd'*64,
            'partition_id': 'p', 'metrics': {'rows_output': 0}})
    ordinary = tuple(replace(value, operation_id=str(i)*64, payload=thaw_json(value.payload)) for i in (1, 2, 3))
    returned = replace(value, kind='execution_share_return', operation_id='4'*64,
        payload={'occurrence_id': 'd'*64, 'command': asdict(ExecutionShareReturn('1', 1, '1', 1))})
    try:
        for event in ordinary:
            assert mailbox.try_send(event)
        assert not mailbox.try_send(replace(value, operation_id='5'*64, payload=thaw_json(value.payload)))
        assert mailbox.try_send(returned)
        # Only an actually admitted return may pass when ordinary capacity is
        # exhausted. This local predicate does not grant or refund any slots.
        assert mailbox.drain(max_events=4,
            admission=lambda event: control_completion(event.kind, event.payload)) == (returned,)
        assert mailbox.drain(max_events=4) == ordinary
    finally:
        mailbox.close()


@pytest.mark.parametrize('arrival', ['send', 'request', 'close'])
def test_readiness_wait_wakes_without_transferring_original_outbox(arrival):
    import threading
    bounds = resolve_runtime_policy({}, {}, provider='local')[1]
    mailbox = ControlMailbox(bounds=bounds, check_stop=lambda: None)
    value = WorkerEvent(schema='demiflow.dataflow_event.v4', kind='read_action',
        operation_id='a'*64, run_id='run', attempt=1, fence='fence',
        allocation_id='allocation', boot_id='boot', plan_revision=0,
        scope_id='scope', controller_epoch=1, work_id='b'*64,
        assignment_epoch=1, payload_ref=None,
        payload={'action_id': 'action', 'operation_id': 'original-read'})
    ready, failures = [], []
    waiter = threading.Thread(target=lambda: ready.append(mailbox.wait_ready(deadline_ms=1000)))
    requester = None
    try:
        assert mailbox.wait_ready(deadline_ms=1) is False
        waiter.start()
        if arrival == 'close':
            mailbox.close()
        elif arrival == 'send':
            mailbox.send(value)
        else:
            def request():
                try:
                    mailbox.request(value, deadline_ms=2000)
                except DataflowError as error:
                    failures.append(error.code)
            requester = threading.Thread(target=request)
            requester.start()
        waiter.join(1)
        assert not waiter.is_alive() and ready == [arrival != 'close']
        assert tuple(mailbox._outbox) == (() if arrival == 'close' else (value,))
        assert len(mailbox._pending) == int(arrival == 'request')
        assert mailbox.drain(max_events=1) == (() if arrival == 'close' else (value,))
    finally:
        mailbox.close()
        waiter.join(1)
        if requester is not None:
            requester.join(1)
            assert not requester.is_alive() and failures == ['UNKNOWN_EFFECT']


def test_reply_admission_keeps_canonical_duplicate_identity_and_original_waiter():
    from demiflow.execution.contracts.dataflow import ControlReply
    from test_operator_checkpoint_control import request, sample_candidate
    bounds = resolve_runtime_policy({}, {}, provider='local')[1]
    box = ControlMailbox(bounds=bounds, check_stop=lambda: None)
    event = request(sample_candidate())
    reply = ControlReply(operation_id=event.operation_id,status='ok',payload={'value':1},
                         payload_ref=None,error_code=None)
    try:
        assert box.begin_request(event)
        assert box.drain(max_events=1) == (event,)
        box.deliver(reply)
        box.deliver(replace(reply,payload={'value':1}))
        # Python equality alone conflates these values; original canonical
        # bytes distinguish them and must still reject a conflicting retry.
        for value in (True, 1.0, 2):
            with pytest.raises(DataflowError,match='conflicting duplicate'):
                box.deliver(replace(reply,payload={'value':value}))
        assert box.take_reply(event.operation_id) is reply
        assert not box._pending
    finally:
        box.close()


@pytest.mark.parametrize('method',['send','try_send','deliver'])
def test_mailbox_keeps_frozen_dto_boundary(method):
    bounds = resolve_runtime_policy({}, {}, provider='local')[1]
    box = ControlMailbox(bounds=bounds,check_stop=lambda:None)
    try:
        with pytest.raises(DataflowError,match='frozen'):
            getattr(box,method)({})
        assert not box._pending and not box._outbox
    finally:
        box.close()
