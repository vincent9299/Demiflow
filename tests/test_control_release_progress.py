"""Original received requests wait while independent returns still progress."""
from collections import deque
from dataclasses import replace
import json
import socket
from types import SimpleNamespace
import pytest

from demiflow.execution.action_driver.control_residency import DriverControlResidency, _RETAINED_FIELDS
from demiflow.execution.contracts.control_memory import control_completion
from demiflow.execution.contracts.dataflow_codec import encode_wire, event_from_dict
from demiflow.execution.hosts.worker_bootstrap import ControlFrameReader, send_message
from demiflow.execution.scheduler.control_budget import ControlBudget
from demiflow.execution.worker.mailbox import ControlMailbox
from test_runtime_v3_journal_wakeup import event, service_env, wait_dispatched, authenticate


def owner_for(env):
    execution = SimpleNamespace(_action=env.action, _polled_events=deque(),
        **{field: None if field == '_chunk_gc_cursor' else {} for field in _RETAINED_FIELDS})
    budget = ControlBudget(capacity_bytes=16 << 20, completion_bytes=2 << 20,
                           ingress_bytes=4 << 20, failure_bytes=2 << 20, optional_bytes=65536)
    owner = DriverControlResidency(execution, budget)
    env.service.bind_control_budget(budget)
    env.service._control_ingress = owner
    return owner, budget


def release_event(env, index=99):
    value = event(env, index)
    return authenticate(env, replace(value, kind='effect', payload={'operation_id': value.operation_id,
        'kind': 'unknown', 'effect_id': 'external-request', 'actor_id': 'sender', 'request_digest': '1'*64}))


def test_original_deque_reserves_return_slot_and_preserves_business_order(tmp_path):
    with service_env(tmp_path) as env:
        owner, budget = owner_for(env)
        mailbox = ControlMailbox(bounds=replace(env.bounds, max_pending_events=4), check_stop=lambda: None)
        ordinary = [event(env, i) for i in range(3)]
        for value in ordinary:
            assert mailbox.try_send(value)
        assert not mailbox.try_send(event(env, 4))
        release = release_event(env)
        assert mailbox.try_send(release) and len(mailbox._outbox) == 4
        blocker = budget.acquire(('held','ordinary'), budget.capacities['control']-budget.usage()['control'])
        got = mailbox.drain(max_events=4, admission=owner.admit_event)
        assert got == (release, *ordinary)
        assert owner._events[id(release)].lane == 'completion'
        assert all(owner._events[id(value)].lane == 'ingress' for value in ordinary)
        assert budget.usage()['control'] == budget.capacities['control']
        owner.close()
        blocker.release()
        assert not any(budget.usage().values())


def test_received_backpressure_keeps_original_input_until_real_ack_without_reexecuting_effect(tmp_path, monkeypatch):
    with service_env(tmp_path) as env:
        owner, budget = owner_for(env)
        first = event(env, 1)
        assert owner.admit_event(first) and env.service.submit(first)
        wait_dispatched(env.service)
        assert env.run.journal.budget_consumed('requests') == 1
        blocker = budget.acquire(('held','ordinary'), budget.capacities['control']-budget.usage()['control'])
        calls=[]
        dispatch=env.service.dispatch
        def counted(value):
            calls.append(value.operation_id)
            return dispatch(value)
        monkeypatch.setattr(env.service,'dispatch',counted)
        refused=event(env,2)
        assert owner.admit_event(refused) and not env.service.submit(refused)
        assert not env.service.submit(refused)  # Still the same deferred receive.
        assert [x.reply.operation_id for x in env.service.poll_replies(max_replies=8)] == [first.operation_id]
        assert not calls and refused.operation_id not in env.service._pending_payloads
        original_hold = owner._events[id(refused)]
        assert not original_hold.released and original_hold.lane == 'ingress'
        assert env.run.journal.budget_consumed('requests') == 1
        from demiflow.execution.contracts.dataflow import EffectCommand
        original=EffectCommand(event(env,20).operation_id,'reserve','external-request','sender','1'*64,None,{'requests':1})
        assert env.service.effect(original,lease=None).status=='reserved'
        assert env.service.effect(replace(original,kind='mark_sent'),lease=None).status=='sent'
        release=release_event(env)
        assert owner.admit_event(release) and env.service.submit(release)
        wait_dispatched(env.service)
        assert calls==[release.operation_id]
        assert not original_hold.released  # Real return progressed while admission waits.
        for reply in env.service.poll_replies(max_replies=8):
            env.service.acknowledge_reply(reply)
        blocker.release()
        assert env.service.submit(refused) and env.service.submit(refused)
        assert env.service._control_holds[refused.operation_id] is original_hold
        wait_dispatched(env.service)
        resumed, = env.service.poll_replies(max_replies=8)
        assert resumed.reply.status == 'ok' and calls == [release.operation_id, refused.operation_id]
        assert not original_hold.released
        env.service.acknowledge_reply(resumed)
        assert original_hold.released and env.run.journal.budget_consumed('requests') == 3
        assert env.service.effect(replace(original,kind='lookup'),lease=None).status=='unknown'
        owner.close()
        assert not any(budget.usage().values())


def test_one_socket_decodes_full_ordinary_then_real_return_on_original_owner(tmp_path):
    with service_env(tmp_path) as env:
        owner,budget=owner_for(env)
        blocker=budget.acquire(('held','ordinary'),budget.capacities['control']-budget.usage()['control'])
        endpoint=object()
        admission=owner.frame_admission(endpoint)
        receiver,sender=socket.socketpair()
        reader=ControlFrameReader(receiver,timeout_s=2)
        try:
            ordinary,release=event(env,1),release_event(env)
            for value in (ordinary,release):
                send_message(sender,{'type':'worker_event','event':json.loads(encode_wire(
                    value,type_name='WorkerEvent',bounds=env.bounds))['payload']})
            frames=reader.read_ready(max_messages=2,admission=admission)
            assert len(frames)==1  # The refused original frame leaves room for handoff.
            received=owner.event_from_frame(frames[0],event_from_dict(frames[0]['event'],bounds=env.bounds))
            deferred = received
            assert deferred.kind == 'reserve' and not env.service.submit(deferred)
            deferred_hold = owner._events[id(deferred)]
            # The same socket still delivers the actual return, although the
            # first request remains in the original driver receive ownership.
            frames=reader.read_ready(max_messages=2,admission=admission)
            assert len(frames)==1
            received=owner.event_from_frame(frames[0],event_from_dict(frames[0]['event'],bounds=env.bounds))
            assert received.kind=='effect' and env.service.submit(received)
            wait_dispatched(env.service)
            replies=env.service.poll_replies(max_replies=8)
            assert len(replies) == 1 and replies[0].reply.operation_id == release.operation_id
            assert env.run.journal.budget_consumed('requests') == 0 and not deferred_hold.released
            for reply in replies: env.service.acknowledge_reply(reply)
            blocker.release()
            assert env.service.submit(deferred)
            assert env.service._control_holds[deferred.operation_id] is deferred_hold
            wait_dispatched(env.service)
            resumed, = env.service.poll_replies(max_replies=8)
            assert resumed.reply.status == 'ok'
            env.service.acknowledge_reply(resumed)
            assert env.run.journal.budget_consumed('requests') == 1
            assert budget.usage()['ingress'] == 0 and budget.usage()['completion'] == 0
        finally:
            receiver.close();sender.close()
            blocker.release();owner.close()


def test_only_closed_returns_receive_priority():
    assert control_completion('effect', {'kind':'unknown'})
    assert control_completion('artifact', {'kind':'release_closure'})
    assert control_completion('request_share_return', {})
    assert not control_completion('effect', {'kind':'mark_sent'})
    assert not control_completion('work_released', {})
    assert not control_completion('native_request', {'kind':'release_closure'})


def test_original_request_waiters_keep_one_slot_for_completion_under_slow_reply(tmp_path):
    import time
    from concurrent.futures import ThreadPoolExecutor
    with service_env(tmp_path) as env:
        owner,budget=owner_for(env)
        mailbox=ControlMailbox(bounds=replace(env.bounds,max_pending_events=2),check_stop=lambda:None)
        blocker=budget.acquire(('held','ordinary'),budget.capacities['control']-budget.usage()['control'])
        with ThreadPoolExecutor(2) as pool:
            pending=pool.submit(mailbox.request,event(env,1),deadline_ms=3000)
            until=time.monotonic()+2
            while len(mailbox._pending)<1 and time.monotonic()<until:time.sleep(.001)
            returning=pool.submit(mailbox.request,release_event(env),deadline_ms=3000)
            try:
                until=time.monotonic()+2
                while len(mailbox._pending)<2 and time.monotonic()<until:time.sleep(.001)
                assert len(mailbox._pending)==2
                received=mailbox.drain(max_events=2,admission=owner.admit_event)
                assert received==(release_event(env),event(env,1))
                assert env.service.submit(received[0])
                assert not env.service.submit(received[1])
                wait_dispatched(env.service)
                assert not pending.done() and not returning.done()
                for reply in env.service.poll_replies(max_replies=2):
                    mailbox.deliver(reply.reply)
                    env.service.acknowledge_reply(reply)
                assert returning.result(1).operation_id == release_event(env).operation_id
                assert not pending.done()
                blocker.release()
                assert env.service.submit(received[1])
                wait_dispatched(env.service)
                resumed, = env.service.poll_replies(max_replies=2)
                mailbox.deliver(resumed.reply)
                env.service.acknowledge_reply(resumed)
                assert pending.result(1).status == 'ok'
                assert env.run.journal.budget_consumed('requests') == 1
                assert not mailbox._pending
            finally:
                mailbox.close()
                blocker.release();owner.close()
        assert not any(budget.usage().values())


def test_received_identity_cannot_be_reused_while_its_original_hold_is_owned(tmp_path):
    import gc
    import weakref
    with service_env(tmp_path) as env:
        owner,budget=owner_for(env)
        value=event(env,1)
        assert owner.admit_event(value)
        original=weakref.ref(value)
        hold=owner._events[id(value)]
        del value
        gc.collect()
        assert original() is not None and not hold.released
        owner.discard_event(original())
        gc.collect()
        assert original() is None and hold.released
        owner.close()
        assert not any(budget.usage().values())


def test_exact_transport_repeat_retires_only_new_receive_copy_before_original_ack(tmp_path):
    with service_env(tmp_path) as env:
        owner,budget=owner_for(env)
        original=event(env,1)
        assert owner.admit_event(original) and env.service.submit(original)
        wait_dispatched(env.service)
        held=env.service._control_holds[original.operation_id]
        before=budget.usage()
        from demiflow.execution.contracts.dataflow import thaw_json
        repeated=replace(original,payload=thaw_json(original.payload))
        assert repeated is not original and owner.admit_event(repeated)
        copy_hold=owner._events[id(repeated)]
        assert env.service.submit(repeated)
        assert copy_hold.released and not held.released and budget.usage()==before
        assert env.service._pending_payloads[original.operation_id] is original
        reply,=env.service.poll_replies(max_replies=4)
        env.service.acknowledge_reply(reply)
        assert held.released and env.run.journal.budget_consumed('requests')==1
        owner.close()
        assert not any(budget.usage().values())


@pytest.mark.parametrize('frame_first', (False, True))
def test_final_transport_acks_share_reply_until_both_consumers_finish(tmp_path, frame_first):
    from demiflow.execution.hosts.endpoints import _EndpointBase
    with service_env(tmp_path) as env:
        owner, budget = owner_for(env)
        endpoint = _EndpointBase.__new__(_EndpointBase)
        endpoint._services = SimpleNamespace(bounds=env.bounds)
        endpoint._control_residency = owner
        received = []
        endpoint._early_event = received.append
        originals = [replace(event(env, i), schema='demiflow.dataflow_event.v4',
            work_id='c' * 64, assignment_epoch=1, kind='ack', payload={
            'phase': 'producer_released', 'delivery_id': f'{i:064x}',
            'producer_partition': 'p0'}) for i in range(1, 5)]
        response = {'receipt': {'state': 'Drained'}, 'final_transport_acks': [
            json.loads(encode_wire(value, type_name='WorkerEvent', bounds=env.bounds))['payload']
            for value in originals]}
        blocker = budget.acquire(('held', 'other-completion'),
            budget.available('completion'), lane='completion')
        owner.frame_admission(endpoint).admit_owned_reply(response)
        hold = owner._frames[id(response)]
        assert hold.lane == 'ingress'
        before = budget.usage()
        endpoint._accept_final_observations(response)
        assert received == originals and budget.usage() == before
        assert not owner._events  # No second per-ACK response reservation.
        if frame_first:
            owner.finish_frame(response)
        for value in received[:-1]:
            owner.finish_event(value)
            assert not hold.released
        owner.finish_event(received[-1])
        assert hold.released is frame_first
        if not frame_first:
            owner.finish_frame(response)
        assert hold.released and not owner._event_frames and not owner._frame_consumers
        blocker.release()
        owner.close()
        assert not any(budget.usage().values())


def test_final_ack_decode_cannot_escape_original_reply_space(tmp_path, monkeypatch):
    import demiflow.execution.hosts.endpoints as endpoints
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    with service_env(tmp_path) as env:
        owner, budget = owner_for(env)
        endpoint = endpoints._EndpointBase.__new__(endpoints._EndpointBase)
        endpoint._services = SimpleNamespace(bounds=env.bounds)
        endpoint._control_residency = owner
        response = {'receipt': {}, 'final_transport_acks': [{'untrusted': 'value'}]}
        hold = owner.acquire(1024, lane='completion')
        owner.frame_admission(endpoint).accept(response, hold)
        blocker = budget.acquire(('held', 'other-completion'),
            budget.available('completion'), lane='completion')
        def forbidden(*args, **kwargs):
            raise AssertionError('DTO allocation occurred before original workspace admission')
        monkeypatch.setattr(endpoints, '_event_from_dict', forbidden)
        with pytest.raises(DataflowError, match='original reply workspace'):
            endpoint._accept_final_observations(response)
        assert not hold.released and owner._received_values[id(hold)] is response
        blocker.release()
        owner.close()
        assert not any(budget.usage().values())


def test_same_unconsumed_thread_failure_reply_keeps_one_original_hold(tmp_path):
    with service_env(tmp_path) as env:
        owner, budget = owner_for(env)
        response = {'error': {'code': 'UNKNOWN_EFFECT'}, 'final_transport_acks': []}
        port = owner.frame_admission(object())
        port.admit_owned_reply(response)
        original, before = owner._frames[id(response)], budget.usage()
        # A retry of the same completed cleanup Future does not create a new
        # received object or abandon the original UNKNOWN response charge.
        port.admit_owned_reply(response)
        assert owner._frames[id(response)] is original and budget.usage() == before
        assert owner._received_values[id(original)] is response and not original.released
        owner.close()
        assert original.released and not any(budget.usage().values())


def test_indivisible_received_request_cannot_wait_forever_above_lane_capacity(tmp_path):
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    with service_env(tmp_path) as env:
        owner, budget = owner_for(env)
        value = event(env, 1)
        assert owner.admit_event(value)
        held = owner._events[id(value)]
        with pytest.raises(DataflowError, match='Control transfer exceeds'):
            owner.claim_event(value, size=budget.capacities['control'] + 1, lane='control')
        assert owner._events[id(value)] is held and not held.released
        owner.discard_event(value)
        owner.close()
        assert not any(budget.usage().values())
