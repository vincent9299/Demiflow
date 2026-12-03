"""A larger local request demand never enlarges or releases an active grant."""
import asyncio
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.request_shares import RequestIdentity,QuotaLimit
from demiflow.services.sender_requests import SenderRequestAccess,SenderRequestControl
from test_runtime_v3_request_shares import authority,binding


@pytest.mark.asyncio
async def test_larger_attached_demand_reborrows_only_after_original_response_closes():
    state=authority(limit=QuotaLimit(4));sender=binding(state,'worker');state.register_sender(sender)
    journal=SimpleNamespace(request_share_sender=lambda:(sender.sender_id,state.quota_epoch),
        bind_request_share_receiver=lambda callback:None,bind_request_share_wakeup=lambda callback:None)
    control=SenderRequestControl(journal,'run',state.keys.bindings,state._bounds)
    sent=[];returned=[]
    def acquire(command):
        sent.append(command)
        return state.dispatch_authenticated(sender,command)
    def release(command):
        returned.append(command)
        return state.dispatch_authenticated(sender,command)
    access=SenderRequestAccess(lambda:None,acquire,release, lambda command: state.dispatch_authenticated(sender, command))
    identity=RequestIdentity('request-policy',None,None,'target',None)
    route=(identity,state.keys.matching(identity));deadline=asyncio.get_running_loop().time()+5
    control.attach()
    await control.wait_ready(access,route,deadline)
    held=control.try_start(access,route,deadline)
    assert held is not None and sent[0].desired_concurrency==1
    control.attach(desired_concurrency=3)
    assert control.try_start(access,route,deadline) is None
    assert not returned
    waiter=asyncio.create_task(control.wait_ready(access,route,deadline))
    await asyncio.sleep(0)
    assert not waiter.done() and not returned
    control.local_closed(held)
    await waiter
    assert len(returned)==1 and returned[0].idle_concurrency==1
    assert sent[-1].desired_concurrency==3
    permits=[control.try_start(access,route,deadline) for _ in range(3)]
    assert all(permit is not None for permit in permits)
    assert control.try_start(access,route,deadline) is None
    for permit in permits:control.local_closed(permit)
    await control.detach();await control.detach()
    assert returned[-1].idle_concurrency==3 and not control._shares


@pytest.mark.asyncio
async def test_original_hard_limit_below_local_demand_is_not_retired_as_insufficient():
    state=authority(limit=QuotaLimit(1));sender=binding(state,'worker');state.register_sender(sender)
    journal=SimpleNamespace(request_share_sender=lambda:(sender.sender_id,state.quota_epoch),
        bind_request_share_receiver=lambda callback:None,bind_request_share_wakeup=lambda callback:None)
    control=SenderRequestControl(journal,'run',state.keys.bindings,state._bounds)
    commands=[]
    def dispatch(command):
        commands.append(command)
        return state.dispatch_authenticated(sender,command)
    access=SenderRequestAccess(lambda:None,dispatch,dispatch,dispatch)
    identity=RequestIdentity('request-policy',None,None,'target',None)
    route=(identity,state.keys.matching(identity));deadline=asyncio.get_running_loop().time()+5
    control.attach(desired_concurrency=4)
    for _ in range(3):
        await control.wait_ready(access,route,deadline)
        permit=control.try_start(access,route,deadline)
        assert permit is not None
        assert control.try_start(access,route,deadline) is None
        control.local_closed(permit)
    assert len(commands)==1 and commands[0].desired_concurrency==4
    await control.detach()
    assert len(commands)==2 and commands[1].idle_concurrency==1


@pytest.mark.asyncio
async def test_reclaimed_multi_slot_grant_stays_owned_until_every_started_response_closes():
    from demiflow.execution.contracts.request_shares import RequestShareRequest,ShareWait
    state=authority(limit=QuotaLimit(3));sender=binding(state,'worker');other=binding(state,'other')
    state.register_sender(sender);state.register_sender(other)
    journal=SimpleNamespace(request_share_sender=lambda:(sender.sender_id,state.quota_epoch),
        bind_request_share_receiver=lambda callback:None,bind_request_share_wakeup=lambda callback:None)
    control=SenderRequestControl(journal,'run',state.keys.bindings,state._bounds)
    returns=[]
    def release(command):
        returns.append(command)
        return state.dispatch_authenticated(sender,command)
    access=SenderRequestAccess(lambda:None,lambda command:state.dispatch_authenticated(sender,command),release,lambda command:state.dispatch_authenticated(sender,command))
    identity=RequestIdentity('request-policy',None,None,'target',None)
    route=(identity,state.keys.matching(identity));deadline=asyncio.get_running_loop().time()+5
    control.attach(desired_concurrency=3)
    await control.wait_ready(access,route,deadline)
    first=control.try_start(access,route,deadline);second=control.try_start(access,route,deadline)
    assert first is not None and second is not None
    request=RequestShareRequest(other.sender_id,state.quota_epoch,'1',identity,2,{})
    assert isinstance(state.dispatch_authenticated(other,request),ShareWait)
    (owner,notice),=state.poll_reclaims(max_replies=4)
    assert owner==sender
    control.reclaim(notice)
    assert control.try_start(access,route,deadline) is None
    async def returned_slots(count):
        async with asyncio.timeout(2):
            while sum(item.idle_concurrency for item in returns) != count:
                await asyncio.sleep(.001)
        assert sum(held.concurrency for held in state._senders[sender.sender_id].grants.values()) == 3 - count
    await returned_slots(1)  # The idle slot can return while two responses live.
    assert len(control._permits) == 2
    control.local_closed(first)
    await returned_slots(2)
    assert len(control._permits) == 1
    control.local_closed(second)
    await control.detach()
    assert [item.idle_concurrency for item in returns] == [1, 1, 1]
    request=RequestShareRequest(other.sender_id,state.quota_epoch,'2',identity,2,{})
    grant,=state.dispatch_authenticated(other,request)
    assert grant.concurrency==2
    assert not control._permits and not control._shares
