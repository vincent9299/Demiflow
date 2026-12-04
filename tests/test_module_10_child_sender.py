"""Real 08 child, 09 authenticated envelopes, 15 share algorithm and curl.

The durable journal transport is a test fixture; physical birth is observed by
08 and the request-sender identity is derived by16, never a fabricated grant.
"""
import asyncio
from dataclasses import asdict, replace
from types import SimpleNamespace as NS
import time
import threading
import pytest

from demiflow.collect import SearchConfig
from demiflow.collect.native_search.runtime import NativeSearchSession
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.request_shares import (
    RequestBindings, RequestPolicyDeclaration, RequestResourceDeclaration,
    QuotaLimit, RateLimit, RequestSenderBinding, child_request_sender_id,
    RequestIdentity, RequestShareRequest, RequestShareReturn, ShareWait, encode_worker_request_share_wakeup,
    decode_worker_request_share, encode_request_share_reply,
)
from demiflow.execution.contracts.worker_process import decode_child_process_fact, child_process_birth_digest
from demiflow.execution.journal.request_shares import RequestShareState
from demiflow.execution.hosts.managed_http_child import _OwnedProcessControl
from demiflow.execution.operator_bindings.http_request_route import HttpRequestRoute
from demiflow.execution.contracts.request_quota_keys import RequestQuotaKeys
from demiflow.services.sender_requests import SenderRequestAccess
from test_module_08_guarded_process import original
from test_module_09_child_journal import client
from test_module_10_managed_search import Effects
from test_native_search_runtime import server, engines


@pytest.mark.parametrize('query,status,hops', [('redirect','ok',2), ('status503','http_error',1),
                                               ('oversize','response_too_large',1), ('reset','network_error',1), ('wakeup','ok',1)])
def test_actual_child_consumes_redirect_rate_and_keeps_one_sender_on_rebind(original, tmp_path, engines, server, query, status, hops,
        *, source_config=None, verify=None, block_first=False, extra_origins=(), exercise=None):
    root, view, work, events, failures = client()
    physical = original.control._assignment
    root._physical_lease = replace(root._lease, allocation_id=physical.lease.allocation_id, boot_id=physical.lease.boot_id,
                         host_id=physical.lease.host_id)
    from demiflow.execution.contracts.dataflow_codec import runtime_scope_id
    scope = runtime_scope_id(physical.plan_id, physical.attempt)
    root._grant_doc['scope_id'] = scope
    root.bind_request_policy_refs({'c'*64: ('policy',)})
    resources = {'endpoint':RequestResourceDeclaration('target', 'endpoint',
        origins=(server[0], server[0].replace('127.0.0.1','localhost'), *extra_origins),
        limit=QuotaLimit(1, RateLimit(1, .12)))}
    policies = {'policy':RequestPolicyDeclaration()}
    authority = RequestShareState(run_id='run', fence='fence', quota_epoch=1, bounds=root._bounds,
                                  policies=policies, resources=resources)
    waiting = threading.Event()
    blocker = held = None
    if query == 'wakeup' or block_first:
        blocker = RequestSenderBinding('run',1,'fence','action','other-sender',('other','boot'),('policy',))
        authority.register_sender(blocker)
        identity = RequestIdentity('policy',None,None,'endpoint',None)
        keys = RequestQuotaKeys('run',RequestBindings(policies,resources,{})).matching(identity)
        held = authority.dispatch_authenticated(blocker, RequestShareRequest('other-sender',1,'1',identity,1,
            {key:1 for key in keys}))[0]
    bindings, births, commands = {}, {}, []
    def transport(event, *, deadline_ms):
        payload = thaw_json(event.payload)
        if event.kind.startswith('request_share_'):
            intent, occurrence, command = decode_worker_request_share(event.kind, payload, bounds=root._bounds)
            assert intent in births
            commands.append((intent, command, time.monotonic()))
            result = authority.dispatch_authenticated(bindings[intent], command)
            if type(result) is ShareWait:
                waiting.set()
            value = {'result':None if result is None else encode_request_share_reply(result,bounds=root._bounds)}
        else:
            intent = payload['intent_id']
            if event.kind == 'child_process_intent': value = {'intent_id':intent}
            elif event.kind == 'child_process_retired':
                proof = decode_child_process_fact(payload['exit_proof'],bounds=root._bounds)
                assert proof.kind == 'tree_exited' and proof.birth_digest == child_process_birth_digest(births[intent])
                authority.confirm_sender_exit(bindings[intent])
                value = None
            else:
                if event.kind == 'child_process_birth':
                    births[intent] = decode_child_process_fact(payload['birth'],bounds=root._bounds)
                birth = births[intent]
                sender = child_request_sender_id(run_id='run',quota_epoch=1,scope_id=scope,
                    allocation_id=root._lease.allocation_id,boot_id=root._lease.boot_id,intent_id=intent,birth=birth)
                binding = RequestSenderBinding('run',1,'fence','action',sender,
                    (root._lease.allocation_id,root._lease.boot_id),('policy',),
                    work_id=event.work_id,assignment_epoch=event.assignment_epoch,scope_id=scope)
                authority.register_sender(binding)
                bindings[intent] = binding
                value = dict(intent_id=intent,birth_digest=child_process_birth_digest(birth),sender_id=sender,
                             request_binding=asdict(binding))
        return NS(operation_id=event.operation_id,status='ok',payload=value)
    root._transport.request = transport
    def effects_for(view):
        control = _OwnedProcessControl(constants={},occurrence_id='c'*64,check=lambda:None,
            assignment=physical,journal=view,file_slots=original.control._file_slots,
            control_memory=original.control._control_memory)
        effects = Effects(control,view)
        effects.services.bounds = root._bounds
        effects.request_bindings = RequestBindings(policies,resources,{})
        effects.route = HttpRequestRoute(object(), SenderRequestAccess(lambda:None,None,None,None), 'policy',
            keys=RequestQuotaKeys('run',effects.request_bindings))
        effects.child_policy = lambda: {'credential_headers':[]}
        async def open_http(request):
            selected, grant = effects.route.for_request(request)
            effects.requests.append(request)
            return NS(selected=selected, route_grant=grant)
        effects.open_http = open_http
        return effects
    async def run():
        effects = effects_for(view)
        session = NativeSearchSession(cache_path=tmp_path/'cache.sqlite',
            config=SearchConfig(engines=(source_config or {**engines[0],'module':'tests.native_search_fixtures.adapter'},),
                workers=1,host_interval_s=0,language='en',max_bytes=65536,retries=0), execution_control=effects)
        try:
            if exercise is not None:
                await exercise(session, effects, authority, commands, bindings)
                return
            async def unblock():
                assert await asyncio.to_thread(waiting.wait,5)
                assert server[1] == []
                authority.dispatch_authenticated(blocker, RequestShareReturn('other-sender',1,'2',held.grant_id,1,True))
                await asyncio.sleep(.15)
                notices = authority.poll_waiter_wakeups(max_replies=8)
                assert notices
                for binding, notice in notices:
                    root.receive_request_share_wakeup(encode_worker_request_share_wakeup(binding,notice,bounds=root._bounds))
            pending = asyncio.create_task(unblock()) if blocker is not None else None
            result = await session.search(query)
            if pending is not None:
                await pending
            assert result['engine_receipts'][0]['status'] == status, result
            assert len(server[1]) == hops
            assert len(effects.requests) == len(effects.finished) == hops
            if verify is not None:
                verify(result, commands)
            if hops == 2:
                assert server[1][1]['time']-server[1][0]['time'] >= .09
            worker = session.workers[0]
            process = worker.process
            assert len(births) == 1
            view.close_work()
            new = root.bind_work(replace(work,work_id='b'*64),assignment_epoch=2)
            next_effects = effects_for(new)
            session.execution_control = next_effects
            result = await session.search('new work same child')
            assert result['status'] == 'ok', result
            assert worker.process is process and len(births) == 1
            assert len({command.sender_id for _,command,_ in commands}) == 1
            assert all(command.sender_id != view.request_share_sender()[0] for _,command,_ in commands)
        finally:
            await session.aclose()
            await effects.io.aclose()
        assert original.counts == dict(files=0,memory=0)
    asyncio.run(run())
