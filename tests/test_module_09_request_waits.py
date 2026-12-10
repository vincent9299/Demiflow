"""Independent original waits share one physical control sequence."""
from dataclasses import replace
import asyncio
import time
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow import PartitionWork
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.request_shares import (
    RequestIdentity, RequestSenderBinding, RequestShareCancel, RequestShareRequest,
    RequestShareWakeup, ShareWait, encode_request_share_reply, encode_worker_request_share_wakeup,
)
from demiflow.execution.worker.runtime import WorkerJournalClient
from test_runtime_v3_c import make
from test_runtime_v3_x import make_bounds


def client(monkeypatch, *, maximum=8):
    bounds = make_bounds(max_pending_events=maximum)
    lease = replace(make('WorkerLease'), expires_at_ms=int(time.time()*1000)+60000)
    assignment = make('WorkerAssignment', lease=lease, bounds=bounds, action_id='action',
        stages=(make('StageSpec', stage_id=lease.stage_id, partitions=lease.partition_ids),))
    root = WorkerJournalClient(transport=object(), lease=lease, bounds=bounds, action_id='action',
        assignment=assignment)
    root._grant_doc = dict(run_id='run', attempt=1, fence='fence', scope_id='scope')
    root.bind_request_policy_refs({'occurrence': ('policy',)})
    work = PartitionWork('demiflow.partition_work.v1', 'a' * 64, lease.stage_id,
                         lease.partition_ids[0], (), ())
    view = root.bind_work(work, assignment_epoch=1)
    seen, requests = [], []
    view.bind_request_share_receiver(lambda notice: None)
    view.bind_request_share_wakeup(seen.append)
    def request(self, kind, operation_id, payload):
        requests.append((kind, operation_id, payload))
        result = ShareWait('capacity') if kind == 'request_share_request' else None
        return {'result': encode_request_share_reply(result, bounds=bounds) if result is not None else None}
    monkeypatch.setattr(WorkerJournalClient, '_request', request)
    return root, view, seen, requests


def command(view, operation, wait=None, *, target='A'):
    sender, epoch = view.request_share_sender()
    return RequestShareRequest(sender, epoch, str(operation), RequestIdentity('policy', None, None, target, None),
        1, {}, str(operation if wait is None else wait), 'demiflow.request_share_request.v2')


def notice(view, command):
    root = view._root
    binding = RequestSenderBinding(run_id='run', quota_epoch=1, fence='fence',
        sender_id=command.sender_id, holder=(root._lease.allocation_id, root._lease.boot_id),
        action_id='action', scope_id='scope', policy_refs=('policy',), work_id=view._work_binding[0],
        assignment_epoch=view._work_binding[1])
    wake = RequestShareWakeup(1, command.operation_id, command.wait_id, 'demiflow.request_share_wakeup.v2')
    return encode_worker_request_share_wakeup(binding, wake, bounds=root._bounds)


def test_later_independent_request_does_not_suppress_earlier_wait(monkeypatch):
    root, view, seen, _ = client(monkeypatch)
    a, b = command(view, 1), command(view, 2, target='B')
    view.request_quota_shares('occurrence', a)
    view.request_quota_shares('occurrence', b)
    for value in (a, b, a):
        root.receive_request_share_wakeup(notice(view, value))
    assert [(value.wait_id, value.operation_id) for value in seen] == [('1', '1'), ('2', '2')]
    assert len(root._share_waits) == 2


def test_cancel_one_wait_keeps_other_and_late_request_cannot_revive(monkeypatch):
    root, view, seen, sent = client(monkeypatch)
    a, b = command(view, 1), command(view, 2, target='B')
    view.request_quota_shares('occurrence', a)
    view.request_quota_shares('occurrence', b)
    view.cancel_quota_wait(RequestShareCancel(a.sender_id, 1, '3', a.wait_id))
    for value in (a, b):
        root.receive_request_share_wakeup(notice(view, value))
    assert [value.wait_id for value in seen] == ['2']
    with pytest.raises(DataflowError, match='retired'):
        view.request_quota_shares('occurrence', command(view, 4, 1))
    assert len(sent) == 3 and len(root._share_waits) == 1
    assert all(kind != 'request_share_return' for kind, *_ in sent)


def test_cancel_before_request_and_repeated_cancel_use_original_sequence(monkeypatch):
    root, view, _, sent = client(monkeypatch)
    a = command(view, 1)
    cancel = RequestShareCancel(a.sender_id, 1, '2', '1')
    view.cancel_quota_wait(cancel)
    view.cancel_quota_wait(cancel)
    with pytest.raises(DataflowError, match='sequence'):
        view.request_quota_shares('occurrence', a)
    with pytest.raises(DataflowError, match='retired'):
        view.request_quota_shares('occurrence', command(view, 3, 1))
    assert len(sent) == 2 and not root._share_waits


def test_wait_retry_retains_identity_and_rejects_wrong_or_future_wakeup(monkeypatch):
    root, view, seen, _ = client(monkeypatch)
    original = command(view, 1)
    view.request_quota_shares('occurrence', original)
    retry = command(view, 2, 1)
    view.request_quota_shares('occurrence', retry)
    root.receive_request_share_wakeup(notice(view, original))
    assert not seen
    root.receive_request_share_wakeup(notice(view, retry))
    assert [value.operation_id for value in seen] == ['2']
    with pytest.raises(DataflowError, match='identity'):
        view.request_quota_shares('occurrence', command(view, 3, 1, target='other'))
    with pytest.raises(DataflowError, match='original request'):
        root.receive_request_share_wakeup(notice(view, command(view, 3, 1)))


def test_wait_table_is_bounded_and_work_release_requires_confirmed_cancellation(monkeypatch):
    root, view, seen, _ = client(monkeypatch, maximum=1)
    original = command(view, 1)
    view.request_quota_shares('occurrence', original)
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        view.request_quota_shares('occurrence', command(view, 2, target='B'))
    assert len(root._share_waits) == 1 and root._share_controls[original.sender_id][0] == 1
    with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
        view.close_work()
    view.cancel_quota_wait(RequestShareCancel(original.sender_id, 1, '2', '1'))
    view.close_work()
    assert view._work_closed and root._active_work is None
    with pytest.raises(DataflowError, match='retired'):
        root.receive_request_share_wakeup(notice(view, original))
    with pytest.raises(DataflowError, match='retired'):
        view.cancel_quota_wait(RequestShareCancel(original.sender_id, 1, '3', '1'))
    assert not seen


@pytest.mark.asyncio
async def test_actual_sender_worker_and_authority_cancel_only_one_wait(monkeypatch):
    from demiflow.execution.journal.request_shares import RequestShareState
    from demiflow.execution.contracts.request_shares import (
        QuotaLimit, RequestPolicyDeclaration, RequestResourceDeclaration, decode_worker_request_share,
    )
    from demiflow.services.sender_requests import SenderRequestAccess, SenderRequestControl
    root, view, _, sent = client(monkeypatch)
    state = RequestShareState(run_id='run', fence='fence', quota_epoch=1, bounds=root._bounds,
        policies={'policy': RequestPolicyDeclaration()}, resources={
            name: RequestResourceDeclaration('target', name, limit=QuotaLimit(1),
                origins=(f'https://{name}.example',)) for name in ('a', 'b')})
    sender, epoch = view.request_share_sender()
    binding = RequestSenderBinding('run', epoch, 'fence', 'action', sender,
        (root._lease.allocation_id, root._lease.boot_id), ('policy',),
        work_id=view._work_binding[0], assignment_epoch=1, scope_id='scope')
    other = replace(binding, sender_id='other', holder=('other', 'boot'))
    state.register_sender(binding)
    state.register_sender(other)
    identities = {name: RequestIdentity('policy', None, None, name, None) for name in ('a', 'b')}
    state.dispatch_authenticated(other, RequestShareRequest('other', epoch, '1', identities['a'], 1, {}))
    def request(self, kind, operation_id, payload):
        child, occurrence, value = decode_worker_request_share(kind, payload, bounds=root._bounds)
        assert child is None
        sent.append(kind)
        result = state.dispatch_authenticated(binding, value)
        return {'result': None if result is None else encode_request_share_reply(result, bounds=root._bounds)}
    monkeypatch.setattr(WorkerJournalClient, '_request', request)
    # The earlier fixture callbacks are not owners in this composed exercise.
    root._request_share_receiver = root._request_share_wakeup = None
    control = SenderRequestControl(view, 'run', state.keys.bindings, root._bounds)
    access = SenderRequestAccess(lambda: view.check_request_share_work('occurrence', 'policy'),
        lambda command: view.request_quota_shares('occurrence', command),
        view.return_quota_shares, view.cancel_quota_wait)
    control.attach()
    route = lambda name: (identities[name], state.keys.matching(identities[name]))
    due = asyncio.get_running_loop().time() + 3
    a = asyncio.create_task(control.wait_ready(access, route('a'), due))
    permit = None
    try:
        async with asyncio.timeout(2):
            while len(root._share_waits) != 1:
                await asyncio.sleep(.001)
        await control.wait_ready(access, route('b'), due)
        permit = control.try_start(access, route('b'), due)
        assert permit is not None and not a.done()
        a.cancel()
        await asyncio.gather(a, return_exceptions=True)
        async with asyncio.timeout(2):
            while root._share_waits:
                await asyncio.sleep(.001)
        assert 'request_share_cancel' in sent and 'request_share_return' not in sent
        view.close_work()  # No wait revives; a real late return still has original authority.
        control.local_closed(permit)
        permit = None
    finally:
        if not a.done():
            a.cancel()
        await asyncio.gather(a, return_exceptions=True)
        if permit is not None:
            control.local_closed(permit)
        await control.detach()
    assert not root._share_waits and not control._permits
