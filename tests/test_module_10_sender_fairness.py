"""Actual authority wait sets, one sender, independent routes and exact cancel."""
import asyncio
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.request_shares import (
    QuotaLimit, RequestIdentity, RequestPolicyDeclaration, RequestResourceDeclaration,
    RequestShareRequest, RequestShareReturn, RequestShareWakeup, ShareWait)
from demiflow.execution.journal.request_shares import RequestShareState
from demiflow.services.sender_requests import SenderRequestAccess, SenderRequestControl
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from test_runtime_v3_request_shares import binding


async def until(predicate):
    async with asyncio.timeout(2):
        while not predicate():
            await asyncio.sleep(.001)


def original_sender():
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    state = RequestShareState(run_id='run', fence='fence', quota_epoch=1, bounds=bounds,
        policies={'p': RequestPolicyDeclaration()}, resources={
            name: RequestResourceDeclaration('target', name, limit=QuotaLimit(1),
                origins=(f'https://{name}.example',)) for name in ('a', 'b')})
    sender, other = binding(state, 'worker', policies=('p',)), binding(state, 'other', policies=('p',))
    state.register_sender(sender); state.register_sender(other)
    routes = {name: RequestIdentity('p', None, None, name, None) for name in ('a', 'b')}
    notices, commands = [], []
    journal = SimpleNamespace(request_share_sender=lambda:(sender.sender_id, 1),
        bind_request_share_receiver=lambda fn: None, bind_request_share_wakeup=notices.append)
    control = SenderRequestControl(journal, 'run', state.keys.bindings, bounds)
    def dispatch(command):
        commands.append(command)
        return state.dispatch_authenticated(sender, command)
    access = SenderRequestAccess(lambda: None, dispatch, dispatch, dispatch)
    return state, control, access, other, routes, commands


@pytest.mark.asyncio
async def test_blocked_a_allows_independent_b_and_cancels_only_a():
    state, control, access, other, identities, commands = original_sender()
    state.dispatch_authenticated(other, RequestShareRequest(other.sender_id, 1, '1', identities['a'], 1, {}))
    control.attach()
    route = lambda name: (identities[name], state.keys.matching(identities[name]))
    deadline = asyncio.get_running_loop().time()+5
    a = asyncio.create_task(control.wait_ready(access, route('a'), deadline))
    try:
        await until(lambda: len(commands) == 1 and control._job is None)
        await control.wait_ready(access, route('b'), deadline)
        b = control.try_start(access, route('b'), deadline)
        assert b is not None and not a.done()
        count = len(commands)
        await asyncio.sleep(.03)
        assert len(commands) == count  # An unnotified blocked identity never polls.
        a.cancel()
        with pytest.raises(asyncio.CancelledError):
            await a
        await until(lambda: not control._demands and control._job is None)
        assert len(control._permits) == 1
        assert not any(isinstance(c, RequestShareReturn) for c in commands)
        control.local_closed(b)
    finally:
        if not a.done():
            a.cancel()
            await asyncio.gather(a, return_exceptions=True)
        await control.detach()
    assert not control._shares and not control._permits
    assert [int(c.operation_id) for c in commands] == sorted({int(c.operation_id) for c in commands})


@pytest.mark.asyncio
async def test_precise_wakeup_reuses_only_its_original_wait_identity():
    state, control, access, other, identities, commands = original_sender()
    held = {}
    for sequence, name in enumerate(('a','b'), 1):
        held[name], = state.dispatch_authenticated(other,
            RequestShareRequest(other.sender_id, 1, str(sequence), identities[name], 1, {}))
    control.attach()
    deadline = asyncio.get_running_loop().time()+5
    tasks = {name: asyncio.create_task(control.wait_ready(access,
        (identity, state.keys.matching(identity)), deadline)) for name, identity in identities.items()}
    try:
        await until(lambda: len(commands) == 2 and control._job is None)
        original = {c.identity.target: c for c in commands}
        state.dispatch_authenticated(other, RequestShareReturn(other.sender_id, 1, '3', held['b'].grant_id, 1, False))
        b = original['b']
        control.wakeup(RequestShareWakeup(1, b.operation_id, b.wait_id, 'demiflow.request_share_wakeup.v2'))
        await tasks['b']
        assert not tasks['a'].done()
        retried = [c for c in commands if isinstance(c, RequestShareRequest) and c.identity.target=='b']
        assert len(retried)==2 and retried[0].wait_id == retried[1].wait_id
        assert retried[0].operation_id != retried[1].operation_id
        # A stale operation/wait does not create another RPC.
        count = len(commands)
        control.wakeup(RequestShareWakeup(1, b.operation_id, b.wait_id, 'demiflow.request_share_wakeup.v2'))
        await asyncio.sleep(.02)
        assert len(commands)==count
    finally:
        for task in tasks.values():
            if not task.done():task.cancel()
        await asyncio.gather(*tasks.values(),return_exceptions=True)
        await control.detach()


@pytest.mark.asyncio
@pytest.mark.parametrize('reply_waits', [False, True])
async def test_cancel_during_rpc_retires_late_grant_or_cancels_exact_wait(reply_waits):
    import threading
    from demiflow.execution.contracts.request_shares import RequestShareCancel
    state, control, original, other, identities, commands = original_sender()
    if reply_waits:
        state.dispatch_authenticated(other,
            RequestShareRequest(other.sender_id, 1, '1', identities['a'], 1, {}))
    entered, finish = threading.Event(), threading.Event()
    def delayed(command):
        entered.set()
        assert finish.wait(3)
        return original.acquire(command)
    access = SenderRequestAccess(original.check_active, delayed, original.release, original.cancel_wait)
    control.attach()
    task = asyncio.create_task(control.wait_ready(access,
        (identities['a'], state.keys.matching(identities['a'])), asyncio.get_running_loop().time()+5))
    try:
        await until(entered.is_set)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        finish.set()
        await until(lambda: control._job is None and not control._demands and not control._shares)
        assert not control._permits
        first, cleanup = commands
        if reply_waits:
            assert isinstance(cleanup, RequestShareCancel)
            assert cleanup.wait_id == first.wait_id
        else:
            assert isinstance(cleanup, RequestShareReturn)
        assert int(cleanup.operation_id) > int(first.operation_id)
    finally:
        finish.set()
        await control.detach()
