"""Original parent envelopes isolate actual child sender state and cleanup."""
from dataclasses import asdict, replace
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.request_shares import (
    RequestIdentity, RequestPolicyDeclaration, RequestResourceDeclaration, QuotaLimit,
    RequestSenderBinding, RequestShareRequest, RequestShareReturn, RequestShareCancel,
    RequestShareWakeup, RequestShareReclaim, ShareWait,
    decode_worker_request_share, encode_request_share_reply,
    encode_worker_request_share_wakeup, encode_worker_request_share_reclaim,
)
from demiflow.execution.journal.request_shares import RequestShareState
from test_module_09_child_journal import client, birth, exit_proof

OCCURRENCE = 'c'*64


def ready(*, quota=3):
    root, view, work, events, failures = client()
    root.bind_request_policy_refs({OCCURRENCE: ('policy',)})
    authority = RequestShareState(run_id='run', fence='fence', quota_epoch=1, bounds=root._bounds,
        policies={'policy': RequestPolicyDeclaration()}, resources={
            'endpoint': RequestResourceDeclaration('target', 'endpoint', limit=QuotaLimit(quota),
                                                    origins=('https://endpoint.example',))})
    lifecycle_request = root._transport.request
    bindings, controls, notices = {}, [], {}
    def binding(sender, event):
        return RequestSenderBinding('run', 1, 'fence', 'action', sender,
            (root._lease.allocation_id, root._lease.boot_id), ('policy',),
            work_id=event.work_id, assignment_epoch=event.assignment_epoch, scope_id='scope')
    def transport(event, *, deadline_ms):
        if event.kind.startswith('request_share_'):
            intent, occurrence, command = decode_worker_request_share(event.kind, thaw_json(event.payload), bounds=root._bounds)
            controls.append((intent, event, command))
            original = bindings[intent]
            assert original.sender_id == command.sender_id
            result = authority.dispatch_authenticated(replace(original, work_id=event.work_id,
                assignment_epoch=event.assignment_epoch), command)
            return NS(operation_id=event.operation_id, status='ok', payload={
                'result': None if result is None else encode_request_share_reply(result, bounds=root._bounds)})
        reply = lifecycle_request(event, deadline_ms=deadline_ms)
        if event.kind in ('child_process_birth', 'bind_child_request_scope'):
            value = dict(reply.payload)
            value['request_binding'] = asdict(binding(value['sender_id'], event))
            intent = value['intent_id']
            bindings[intent] = binding(value['sender_id'], event)
            authority.register_sender(bindings[intent])
            reply.payload = value
        return reply
    root._transport.request = transport
    def attach(view, intent=None):
        if intent is None:
            sender, epoch = view.request_share_sender()
            bindings[intent] = binding(sender, NS(work_id=work.work_id, assignment_epoch=1))
            authority.register_sender(bindings[intent])
        else:
            view.child_process_intent(intent_id=intent, occurrence_id=OCCURRENCE)
            view.child_process_birth(intent_id=intent, birth=birth(root, intent))
        notices[intent] = ([], [])
        view.bind_request_share_receiver(notices[intent][0].append, child_intent_id=intent)
        view.bind_request_share_wakeup(notices[intent][1].append, child_intent_id=intent)
    attach(view)
    attach(view, 'one')
    attach(view, 'two')
    return root, view, work, authority, bindings, controls, notices, failures


def request(view, intent, sequence, *, wait=None):
    sender, epoch = view.request_share_sender(child_intent_id=intent)
    return RequestShareRequest(sender, epoch, str(sequence),
        RequestIdentity('policy', None, None, 'endpoint', None), 1, {},
        str(sequence if wait is None else wait), 'demiflow.request_share_request.v2')


def wake(root, binding, command):
    value = RequestShareWakeup(1, command.operation_id, command.wait_id, 'demiflow.request_share_wakeup.v2')
    root.receive_request_share_wakeup(encode_worker_request_share_wakeup(binding, value, bounds=root._bounds))


def test_parent_two_children_same_sequence_get_distinct_actual_grants_and_envelopes():
    root, view, _, _, bindings, controls, notices, _ = ready()
    grants = {}
    for intent in (None, 'one', 'two'):
        value = request(view, intent, 1)
        grants[intent] = view.request_quota_shares(OCCURRENCE, value, child_intent_id=intent)[0]
    assert len({entry[1].operation_id for entry in controls}) == 3
    assert len({g.sender_id for g in grants.values()}) == 3
    for intent, grant in grants.items():
        reclaim = RequestShareReclaim(1, grant.grant_id, ('concurrency',))
        root.receive_request_share_reclaim(encode_worker_request_share_reclaim(bindings[intent], reclaim, bounds=root._bounds))
        assert notices[intent][0] == [reclaim]
    child = request(view, 'one', 2)
    with pytest.raises(DataflowError, match='original sender'):
        view.request_quota_shares(OCCURRENCE, child)  # no implicit child authority
    root._sealed_request_policy_refs['other'] = ('policy',)
    with pytest.raises(DataflowError, match='current original work occurrence'):
        view.request_quota_shares('other', child, child_intent_id='one')


def test_child_waits_route_and_cancel_without_touching_other_sender():
    root, view, _, _, bindings, controls, notices, _ = ready(quota=1)
    view.request_quota_shares(OCCURRENCE, request(view, None, 1))
    waiting = {name: request(view, name, 1) for name in ('one', 'two')}
    for name, value in waiting.items():
        assert isinstance(view.request_quota_shares(OCCURRENCE, value, child_intent_id=name), ShareWait)
        wake(root, bindings[name], value)
    assert [len(notices[name][1]) for name in ('one', 'two')] == [1, 1]
    a = waiting['one']
    view.cancel_quota_wait(RequestShareCancel(a.sender_id, 1, '2', a.wait_id), child_intent_id='one')
    wake(root, bindings['one'], a)
    assert len(root._share_waits) == 1
    assert next(iter(root._share_waits))[0] == waiting['two'].sender_id
    assert not any(event.kind == 'request_share_return' for _, event, _ in controls)
    with pytest.raises(DataflowError, match='original request'):
        wake(root, bindings['two'], request(view, 'two', 3, wait=1))


def test_old_work_can_return_and_receive_reclaim_but_cannot_wake_or_acquire():
    root, old, work, _, bindings, controls, notices, failures = ready()
    grant = old.request_quota_shares(OCCURRENCE, request(old, 'one', 1), child_intent_id='one')[0]
    old_binding = bindings['one']
    old.close_work()
    new = root.bind_work(replace(work, work_id='b'*64), assignment_epoch=2)
    new.bind_child_request_scope(intent_id='one', occurrence_id=OCCURRENCE)
    assert new.request_share_sender(child_intent_id='one') == (grant.sender_id, 1)
    old.return_quota_shares(RequestShareReturn(grant.sender_id, 1, '2', grant.grant_id, 1, False), child_intent_id='one')
    reclaim = RequestShareReclaim(1, grant.grant_id, ('concurrency',))
    root.receive_request_share_reclaim(encode_worker_request_share_reclaim(old_binding, reclaim, bounds=root._bounds))
    assert notices['one'][0] == [reclaim]
    with pytest.raises(DataflowError, match='retired'):
        wake(root, old_binding, request(old, 'one', 1))
    with pytest.raises(DataflowError, match='current Worker work'):
        old.request_quota_shares(OCCURRENCE, request(old, 'one', 3), child_intent_id='one')
    # The second child's scope was never rebound; the new work cannot use it.
    with pytest.raises(DataflowError, match='current original work'):
        new.request_quota_shares(OCCURRENCE, request(new, 'two', 1), child_intent_id='two')
    with pytest.raises(DataflowError, match='cannot be replaced'):
        new.bind_request_share_receiver(lambda value: None, child_intent_id='one')
    new.request_quota_shares(OCCURRENCE, request(new, 'one', 3), child_intent_id='one')
    failures.append('child_process_retired')
    with pytest.raises(DataflowError, match='UNKNOWN_EFFECT'):
        old.child_process_retired(intent_id='one', exit_proof=exit_proof(birth(root, 'one')))
    assert 'one' in root._child_share_receivers and grant.sender_id in root._share_controls
    old.child_process_retired(intent_id='one', exit_proof=exit_proof(birth(root, 'one')))
    assert 'one' not in root._child_share_receivers and grant.sender_id not in root._share_controls
    assert 'two' in root._child_share_receivers


def test_no_quota_birth_has_physical_identity_without_inventing_request_authority():
    root, view, _, _, _ = client()
    view.child_process_intent(intent_id='free', occurrence_id=OCCURRENCE)
    reply = view.child_process_birth(intent_id='free', birth=birth(root, 'free'))
    assert view.request_share_sender(child_intent_id='free') == (reply['sender_id'], 1)
    assert not root._share_controls
    with pytest.raises(DataflowError, match='no confirmed original request sender'):
        view.bind_request_share_receiver(lambda value: None, child_intent_id='free')
    assert not root._child_share_receivers
