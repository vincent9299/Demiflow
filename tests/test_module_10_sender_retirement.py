"""Actual share replies/HTTP exits remain owned through partial retirement."""
import asyncio
from threading import Event
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.request_shares import (
    QuotaLimit, RequestIdentity, RequestShareRequest, ShareWait,
)
from demiflow.services.sender_requests import SenderRequestAccess, SenderRequestControl
from test_runtime_v3_request_shares import authority, binding


def sender(state):
    original = binding(state, 'worker')
    state.register_sender(original)
    journal = SimpleNamespace(request_share_sender=lambda: (original.sender_id, state.quota_epoch),
        bind_request_share_receiver=lambda callback: None, bind_request_share_wakeup=lambda callback: None)
    control = SenderRequestControl(journal, 'run', state.keys.bindings, state._bounds)
    returned = []
    def release(command):
        result = state.dispatch_authenticated(original, command)
        returned.append(command)
        return result
    access = SenderRequestAccess(lambda: None,
        lambda command: state.dispatch_authenticated(original, command), release,
        lambda command: state.dispatch_authenticated(original, command))
    identity = RequestIdentity('request-policy', None, None, 'target', None)
    return control, access, (identity, state.keys.matching(identity)), original, returned


async def until(predicate):
    async with asyncio.timeout(2):
        while not predicate():
            await asyncio.sleep(.001)


@pytest.mark.asyncio
async def test_idle_part_returns_before_active_http_and_each_close_retires_only_its_slot():
    state = authority(limit=QuotaLimit(3))
    control, access, route, original, returned = sender(state)
    other = binding(state, 'other')
    state.register_sender(other)
    control.attach(desired_concurrency=3)
    deadline = asyncio.get_running_loop().time()+5
    await control.wait_ready(access, route, deadline)
    permits = [control.try_start(access, route, deadline) for _ in range(2)]
    assert all(permits)
    command = RequestShareRequest(other.sender_id, state.quota_epoch, '1', route[0], 2, {})
    assert isinstance(state.dispatch_authenticated(other, command), ShareWait)
    ((owner, notice),) = state.poll_reclaims(max_replies=4)
    assert owner == original
    control.reclaim(notice)
    await until(lambda: len(returned) == 1)
    assert returned[0].idle_concurrency == 1 and len(control._permits) == 2
    assert next(iter(state._senders[original.sender_id].grants.values())).concurrency == 2
    assert control.try_start(access, route, deadline) is None
    control.local_closed(permits[0])
    await until(lambda: len(returned) == 2)
    assert returned[1].idle_concurrency == 1 and len(control._permits) == 1
    control.local_closed(permits[1])
    await control.detach()
    assert [r.idle_concurrency for r in returned] == [1, 1, 1]
    assert not control._shares and not control._permits


@pytest.mark.asyncio
async def test_cancelled_acquire_keeps_true_late_reply_then_returns_revoked_new_share():
    state = authority(limit=QuotaLimit(2))
    control, access, route, original, returned = sender(state)
    entered, finish = Event(), Event()
    active = True
    def acquire(command):
        reply = state.dispatch_authenticated(original, command)
        entered.set()
        assert finish.wait(3)
        return reply
    def check():
        if not active:
            raise DataflowError('FENCED', 'original work revoked')
    access = SenderRequestAccess(check, acquire, access.release, access.cancel_wait)
    control.attach(desired_concurrency=2)
    pending = asyncio.create_task(control.wait_ready(access, route, asyncio.get_running_loop().time()+5))
    try:
        await until(entered.is_set)
        pending.cancel()
        with pytest.raises(asyncio.CancelledError):
            await pending
        active = False
        job = control._job
        job.cancel()
        await asyncio.sleep(0)
        job.cancel()
        await asyncio.sleep(0)
        assert not job.done() and not returned
        assert next(iter(state._senders[original.sender_id].grants.values())).concurrency == 2
        finish.set()
        await until(lambda: returned and control._job is None)
        assert returned[0].idle_concurrency == 2
        assert not control._shares and not control._permits and control._failed is None
    finally:
        finish.set()
        await asyncio.gather(pending, return_exceptions=True)
        await control.detach()


@pytest.mark.asyncio
async def test_early_reclaim_matches_actual_inflight_acquisition_only():
    from demiflow.execution.contracts.request_shares import RequestShareReclaim
    state = authority(limit=QuotaLimit(1))
    control, access, route, original, returned = sender(state)
    reclaimed = []
    def acquire(command):
        reply = state.dispatch_authenticated(original, command)
        grant, = reply
        # A real authority notice may precede installation of this RPC reply.
        if not reclaimed:
            reclaimed.append(grant.grant_id)
            control.reclaim(RequestShareReclaim(state.quota_epoch, grant.grant_id, ('concurrency',)))
        return reply
    control.attach()
    access = SenderRequestAccess(access.check_active, acquire, access.release, access.cancel_wait)
    pending = asyncio.create_task(control.wait_ready(access, route, asyncio.get_running_loop().time()+5))
    try:
        await until(lambda: bool(returned))
        assert returned[0].idle_concurrency == 1
        await pending
        assert control._failed is None and not control._early_reclaims
        pending.cancel()
        await asyncio.gather(pending, return_exceptions=True)
    finally:
        pending.cancel()
        await asyncio.gather(pending, return_exceptions=True)
        await control.detach()


def test_unknown_future_reclaim_without_actual_rpc_is_rejected():
    from demiflow.execution.contracts.request_shares import RequestShareReclaim
    state = authority(limit=QuotaLimit(1))
    control, _, _, _, _ = sender(state)
    with pytest.raises(DataflowError, match='in-flight acquisition'):
        control.reclaim(RequestShareReclaim(state.quota_epoch, '100', ('concurrency',)))
    assert not control._early_reclaims


@pytest.mark.asyncio
async def test_early_reclaim_for_another_grant_fences_after_true_reply():
    from demiflow.execution.contracts.request_shares import RequestShareReclaim
    state = authority(limit=QuotaLimit(1))
    control, access, route, original, returned = sender(state)
    def acquire(command):
        reply = state.dispatch_authenticated(original, command)
        control.reclaim(RequestShareReclaim(state.quota_epoch, '100', ('concurrency',)))
        return reply
    control.attach()
    access = SenderRequestAccess(access.check_active, acquire, access.release, access.cancel_wait)
    with pytest.raises(DataflowError, match='authority was not confirmed'):
        await control.wait_ready(access, route, asyncio.get_running_loop().time()+2)
    assert 'actual acquired grants' in str(control._failed)
    assert not returned
    assert state._senders[original.sender_id].grants  # No false release/exit proof.
    await control.detach()
