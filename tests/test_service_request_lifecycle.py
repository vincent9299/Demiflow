"""Service startup ownership and admission join the original execution owners."""
import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace
import time

import httpx
import pytest

from demiflow.services.contracts import ServiceSelection, bind_service_tasks
from demiflow.services.group import _GroupLease
from demiflow.services.request_limits import RequestGate


def test_shared_start_uses_real_instance_task_owner_after_first_waiter_cancels():
    from demiflow.execution.kernels.async_instance import AsyncInstance, _CALLBACK_WORK, _CallbackWork
    instance=AsyncInstance(lambda value:value, SimpleNamespace(
        bounds=SimpleNamespace(timeout_ms=5000),check_stop=lambda:None))
    instance.start()
    async def exercise():
        started, release=asyncio.Event(),asyncio.Event()
        observed=[]
        class Dependency:
            async def ensure_ready(self):
                observed.append(_CALLBACK_WORK.get())
                started.set()
                await release.wait()
            async def aclose(self): observed.append('closed')
        owner=_GroupLease([Dependency()])
        bind_service_tasks(owner,create_task=instance.create_service_task)
        work=_CallbackWork()
        token=_CALLBACK_WORK.set(work)
        try:
            first=asyncio.create_task(owner.ensure_ready())
        finally:
            _CALLBACK_WORK.reset(token)
        await started.wait()
        assert owner._startup in instance._service_tasks
        assert owner._startup not in work.tasks and observed==[None]
        first.cancel()
        with pytest.raises(asyncio.CancelledError): await first
        assert not owner._startup.done()
        second=asyncio.create_task(owner.ensure_ready())
        release.set()
        await second
        await owner.aclose()
        assert observed[-1]=='closed' and owner._startup.done()
    try:
        instance.resolve(exercise())
    finally:
        instance.close()
    assert not instance.thread.is_alive() and not instance._service_tasks


@pytest.mark.asyncio
async def test_service_task_binding_rejects_partial_takeover():
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    one,two=_GroupLease([]),_GroupLease([])
    root=_GroupLease([one,two])
    create=asyncio.create_task
    bind_service_tasks(two,create_task=create)
    other=lambda coro:asyncio.create_task(coro)
    with pytest.raises(DataflowError,match='another task owner'):
        bind_service_tasks(root,create_task=other)
    assert not hasattr(root,'_create_service_task') and not hasattr(one,'_create_service_task')
    assert two._create_service_task is create
    bind_service_tasks(two,create_task=None)
    assert two._create_service_task is create
    started=_GroupLease([])
    await started.ensure_ready()
    with pytest.raises(DataflowError,match='another task owner'):
        bind_service_tasks(started,create_task=create)
    await started.aclose()


@pytest.mark.asyncio
async def test_replica_selection_preserves_identity_and_declared_capacity():
    from demiflow.services.replicas import _ReplicaLease
    class Member:
        def __init__(self,index,capacity):
            self.index,self.request_capacity=index,capacity
            self.base_url=f'https://member-{index}.example/v1'
        @asynccontextmanager
        async def request_slot(self): yield ServiceSelection(self.base_url,f'replica-{self.index}')
        async def aclose(self): pass
    pool=_ReplicaLease([Member(0,2),Member(1,3)])
    release,full=asyncio.Event(),asyncio.Event()
    selections=[]
    async def use():
        async with pool.request_slot() as selected:
            selections.append(selected)
            if len(selections)==5:full.set()
            await release.wait()
    tasks=[asyncio.create_task(use()) for _ in range(6)]
    await asyncio.wait_for(full.wait(),1)
    assert pool.active==[2,3] and len(selections)==5
    assert [s.resource_id for s in selections].count('replica-0')==2
    assert all(s.endpoint==f'https://member-{s.resource_id[-1]}.example/v1' for s in selections)
    tasks[-1].cancel()
    release.set()
    await asyncio.gather(*tasks,return_exceptions=True)
    assert pool.active==[0,0]
    await pool.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize('blocked',['local','shared'])
async def test_waiting_sender_holds_no_local_rate_ticket_or_service_slot(blocked):
    from demiflow.execution.contracts.request_shares import QuotaLimit, RequestIdentity
    from demiflow.execution.operator_bindings.http_request_route import HttpRequestRoute
    from demiflow.execution.operator_bindings.model_request_sender import ModelRequestSender
    from demiflow.services.sender_requests import SenderRequestAccess,SenderRequestControl
    from test_runtime_v3_request_shares import authority,binding
    state=authority(clock=time.monotonic,limit=QuotaLimit(1))
    identity=RequestIdentity('request-policy',None,None,'target',None)
    worker=binding(state,'worker');state.register_sender(worker)
    journal=SimpleNamespace(request_share_sender=lambda:(worker.sender_id,state.quota_epoch),
        bind_request_share_receiver=lambda callback:None,bind_request_share_wakeup=lambda callback:None)
    control=SenderRequestControl(journal,'run',state.keys.bindings,state._bounds)
    access=SenderRequestAccess(lambda:None,lambda command:state.dispatch_authenticated(worker,command),
        lambda command:state.dispatch_authenticated(worker,command),
        lambda command:state.dispatch_authenticated(worker,command))
    control.attach()
    route=(identity,state.keys.matching(identity));deadline=asyncio.get_running_loop().time()+5
    sender=ModelRequestSender(None,None,'request-policy',1)
    sender.route=HttpRequestRoute(control,access,'request-policy',select_resources=False,keys=control.keys)
    gate=RequestGate(1,interval_s=.01)
    held=None
    if blocked=='shared':
        await control.wait_ready(access,route,deadline)
        held=control.try_start(access,route,deadline)
    else:
        local=gate.try_enter();assert await local.__aenter__()
    before=gate.admitted,gate.next_start
    slots=0;requests=[]
    @asynccontextmanager
    async def select():
        nonlocal slots
        slots+=1
        try:yield ServiceSelection('https://native.example')
        finally:slots-=1
    async def transport(request):
        requests.append(request)
        assert gate.active==1 and slots==1
        return httpx.Response(200,content=b'ok')
    async with httpx.AsyncClient(transport=httpx.MockTransport(transport)) as client:
        async def send():
            async with sender.stream(client,'GET','https://native.example/models',timeout=3,
                    gate=gate,select=select) as response:
                assert await response.aread()==b'ok'
        waiting=asyncio.create_task(send())
        await asyncio.sleep(.05)
        assert not requests and slots==0 and (gate.admitted,gate.next_start)==before
        waiting.cancel()
        with pytest.raises(asyncio.CancelledError):await waiting
        assert not requests and slots==0 and (gate.admitted,gate.next_start)==before
        if held is not None:control.local_closed(held)
        else:await local.__aexit__(None,None,None)
        await send()
        assert len(requests)==1 and gate.active==0 and not sender.pending_close
    await control.detach()
    assert not control._shares and not control._permits


def test_same_endpoint_requires_original_replica_identity():
    from demiflow.execution.contracts.request_shares import RequestPolicyDeclaration,RequestResourceDeclaration,QuotaLimit
    from demiflow.execution.journal.request_shares import RequestShareState
    from demiflow.execution.operator_bindings.http_request_route import HttpRequestRoute
    from demiflow.services.sender_requests import SenderRequestAccess,SenderRequestControl
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from test_runtime_v3_request_shares import authority,binding
    bounds=authority()._bounds
    state=RequestShareState(run_id='run',fence='fence',quota_epoch=1,bounds=bounds,
        policies={'p':RequestPolicyDeclaration(services=('one','two'))},
        resources={name:RequestResourceDeclaration('replica',name,endpoint='https://native.example/v1',
            limit=QuotaLimit(2)) for name in ('one','two')})
    worker=binding(state,'worker',policies=('p',));state.register_sender(worker)
    journal=SimpleNamespace(request_share_sender=lambda:(worker.sender_id,state.quota_epoch),
        bind_request_share_receiver=lambda callback:None,bind_request_share_wakeup=lambda callback:None)
    control=SenderRequestControl(journal,'run',state.keys.bindings,bounds)
    route=HttpRequestRoute(control,SenderRequestAccess(lambda:None,lambda value:None,lambda value:None,lambda value:None),
        'p',select_resources=False,keys=control.keys)
    request=dict(origin='https://native.example',path='/v1/models',credentials={},other_auth=False,
        interface=None,proxy=None)
    with pytest.raises(DataflowError,match='unambiguous'):route.for_request(request)
    assert route.for_request(request,resource_id='two')[0][0].replica=='two'
    with pytest.raises(DataflowError,match='declared endpoint'):
        route.for_request({**request,'origin':'https://another.example'},resource_id='two')
    with pytest.raises(DataflowError,match='declared endpoint'):
        route.for_request(request,resource_id='missing')
