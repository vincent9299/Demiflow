"""Consume the original passive stage bindings independently of quota control."""
from types import SimpleNamespace
import asyncio

import httpx
import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.request_shares import (
    RequestBindings, RequestPolicyDeclaration, RequestResourceDeclaration, QuotaLimit,
)
from demiflow.execution.operator_bindings.model_request_sender import ModelRequestSender
from test_request_client_resource import server


def services(origin, *, limited=False):
    calls = []
    def forbidden(*args, **kwargs):
        pytest.fail('no-quota routing consulted a quota/configuration authority')
    def check(occurrence, reference):
        calls.append((occurrence, reference))
    journal = SimpleNamespace(check_request_share_work=check,
        request_quota_shares=forbidden, return_quota_shares=forbidden,
        sender_request_control=forbidden, read_configuration=forbidden)
    bindings = RequestBindings({'p': RequestPolicyDeclaration()}, {'target': RequestResourceDeclaration(
        'target', 'target', limit=QuotaLimit(1) if limited else None, origins=(origin,))}, {})
    return SimpleNamespace(assignment=SimpleNamespace(run_id='run'), journal=journal,
        check_stop=lambda: None, request_bindings=bindings, request_control=None), calls


@pytest.mark.asyncio
async def test_noquota_policy_routes_actual_http_without_synthetic_permits():
    with server() as (origin, requests):
        svc, checked = services(origin)
        sender = ModelRequestSender(svc, 'node', 'p', 1)
        await sender.start()
        try:
            assert sender.route.keys.bindings is svc.request_bindings
            assert sender.route.control is None
            async with httpx.AsyncClient(trust_env=False) as client:
                async with sender.stream(client, 'GET', origin+'/ok', timeout=2) as response:
                    assert await response.aread() == b'xx'
            assert sender.pending_close == set()
            assert len(requests) == 1 and len(checked) >= 3
        finally:
            await sender.close()


@pytest.mark.asyncio
async def test_sender_close_keeps_original_authority_until_detach_confirmed():
    svc, _ = services('http://127.0.0.1:1')
    entered, finish = asyncio.Event(), asyncio.Event()
    attempts = []
    async def detach():
        attempts.append(1)
        if len(attempts) == 1:
            raise DataflowError('UNKNOWN_EFFECT', 'return not confirmed')
        entered.set()
        await finish.wait()
    svc.request_control = SimpleNamespace(attach=lambda **kwargs: None, detach=detach)
    sender = ModelRequestSender(svc, 'node', 'p', 1)
    await sender.start()
    route, pool = sender.route, sender.pool
    with pytest.raises(DataflowError):
        await sender.close()
    assert sender.route is route and sender.pool is pool
    closing = asyncio.create_task(sender.close())
    await entered.wait()
    closing.cancel()
    await asyncio.sleep(0)
    closing.cancel()
    await asyncio.sleep(0)
    assert not closing.done() and sender.route is route
    another = asyncio.create_task(sender.close())
    finish.set()
    with pytest.raises(asyncio.CancelledError):
        await closing
    await another
    assert len(attempts) == 2 and sender.route is None and sender.pool is None


@pytest.mark.asyncio
@pytest.mark.parametrize('damage', ['limited', 'credential', 'stale'])
async def test_noquota_path_preserves_policy_and_current_work_checks(damage):
    with server() as (origin, requests):
        svc, _ = services(origin, limited=damage == 'limited')
        sender = ModelRequestSender(svc, 'node', 'p', 1)
        await sender.start()
        if damage == 'stale':
            def stale(*args):
                raise DataflowError('FENCED', 'old work')
            svc.journal.check_request_share_work = stale
        try:
            async with httpx.AsyncClient(trust_env=False) as client:
                with pytest.raises(DataflowError):
                    async with sender.stream(client, 'GET', origin+'/ok', timeout=2,
                        headers={'Authorization': 'undeclared'} if damage == 'credential' else {}):
                        pytest.fail('unapproved HTTP request was sent')
            assert requests == []
        finally:
            await sender.close()
