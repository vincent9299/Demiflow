"""Explicit resources use real HTTP, original shares and the necessary run ledger."""
from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileInputs
import asyncio
from contextlib import asynccontextmanager, contextmanager
from dataclasses import replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import pickle
import threading
import time
from types import SimpleNamespace

import httpx
import pytest

from demiflow import RequestClient, data
from demiflow.data.plan import CallableSpec, MapOp, MapBatchesOp
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.request_shares import (
    QuotaLimit, RequestPolicyDeclaration, RequestResourceDeclaration,
)
from demiflow.execution.journal.request_shares import RequestShareState
from demiflow.execution.operator_bindings.work import bind_explicit_resources
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.planning.dataflow_compile import compile_kernel_spec, lower_action
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from demiflow.services.sender_requests import SenderRequestControl
from test_runtime_v3_codec_profile_groups import request
from test_runtime_v3_request_shares import binding


async def fetch(row, *, client):
    return {'value': (await client.request('GET', row['url'])).text}


def test_passive_identity_compiler_and_explicit_aliases():
    from demiflow.execution.seal.program_identity import describe
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.operator_bindings.request_client import request_client_facts
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    client = RequestClient('policy')
    declaration = CallableSpec(fetch, call_kwargs={'client': client})
    digest = identity(describe(declaration))
    assert identity(describe(pickle.loads(pickle.dumps(declaration)))) == digest
    assert identity(describe(CallableSpec(fetch, call_kwargs={'client': RequestClient('other')}))) != digest
    aliases = replace(declaration, call_args=(client, [client]))
    assert request_client_facts(aliases) == (('policy',), 1)
    kernel = compile_kernel_spec(MapOp(declaration), program_ref=None, bounds=bounds)
    assert kernel.state == 'none' and kernel.effect == 'unknown_replay_forbidden'
    assert kernel.configuration['request_policy_refs'] == ('policy',)
    assert kernel.configuration['explicit_request_resources']['count'] == 1
    assert kernel.configuration['instance_resident_bytes'] > 3 * bounds.max_row_bytes
    batch = MapBatchesOp(declaration, request_policy='policy')
    assert compile_kernel_spec(batch, program_ref=None, bounds=bounds).configuration['request_policy_refs'] == ('policy',)
    with pytest.raises(DataflowError, match='explicit controlled'):
        compile_kernel_spec(replace(batch, request_policy='missing'), program_ref=None, bounds=bounds)
    graph = lower_action(request(data.from_items([{'url': 'http://localhost'}]).map(fetch,
        fn_kwargs={'client': client})), bounds=bounds, inputs=CompileInputs()).graph
    assert next(n.kernel for n in graph.nodes if n.kernel.kind == 'MapOp').effect == 'unknown_replay_forbidden'
    with pytest.raises(DataflowError, match='current work'):
        client.stream('GET', 'https://example.invalid')
    assert client._runtime is None


@contextmanager
def server():
    calls = []
    class Handler(BaseHTTPRequestHandler):
        protocol_version = 'HTTP/1.1'
        def do_GET(self):
            calls.append((self.path, dict(self.headers)))
            if self.path == '/redirect':
                self.send_response(307)
                self.send_header('Location', '/ok')
                body = b''
            else:
                self.send_response(200)
                body = b'x' * (4097 if self.path == '/large' else 2)
            if self.path == '/large':
                self.send_header('Transfer-Encoding', 'chunked')
            else:
                self.send_header('Content-Length', str(len(body)))
            if self.path == '/encoded':
                self.send_header('Content-Encoding', 'gzip')
            self.send_header('Set-Cookie', 'credential=must-not-be-replayed')
            self.end_headers()
            if self.path == '/large':
                self.wfile.write(b'1001\r\n' + body + b'\r\n0\r\n\r\n')
            else:
                self.wfile.write(body)
        def log_message(self, *args):
            pass
    http = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    http.daemon_threads = True
    thread = threading.Thread(target=lambda: http.serve_forever(poll_interval=.01), daemon=True)
    thread.start()
    try:
        yield f'http://127.0.0.1:{http.server_address[1]}', calls
    finally:
        http.shutdown(); http.server_close(); thread.join(2)
        assert not thread.is_alive()


@asynccontextmanager
async def resources(tmp_path, origin, *, max_requests=20, accounts=False, monkeypatch=None, diagnostics=None):
    from demiflow.secrets import Secret
    with RunContext.start(tmp_path / 'run') as run:
        _, bounds = resolve_runtime_policy({}, {}, provider='local')
        bounds = replace(bounds, max_row_bytes=4096, timeout_ms=5000)
        declared = {'site': RequestResourceDeclaration('target', 'target', limit=QuotaLimit(2), origins=(origin,))}
        if accounts:
            monkeypatch.setenv('DEMI_TEST_REQUEST_RESOURCE', 'known-secret')
            declared['account'] = RequestResourceDeclaration('account', 'account',
                credential_ref=Secret('DEMI_TEST_REQUEST_RESOURCE'), origins=(origin,))
        state = RequestShareState(run_id=run.ref.run_id, fence=run.fence, quota_epoch=1,
            bounds=bounds, clock=time.monotonic,
            policies={'policy': RequestPolicyDeclaration(accounts=('account',) if accounts else ())},
            resources=declared)
        worker = binding(state, 'worker', policies=('policy',)); state.register_sender(worker)
        active = [True]
        def check():
            if not active[0]:
                raise DataflowError('FENCED', 'Original work exited')
        def check_work(occurrence, reference):
            check(); assert occurrence == 'node' and reference == 'policy'
        journal = SimpleNamespace(
            request_share_sender=lambda: (worker.sender_id, state.quota_epoch),
            bind_request_share_receiver=lambda callback: None,
            bind_request_share_wakeup=lambda callback: None,
            check_request_share_work=check_work,
            request_quota_shares=lambda occurrence, command: state.dispatch_authenticated(worker, command),
            return_quota_shares=lambda command: state.dispatch_authenticated(worker, command),
            reserve=lambda operation, amounts: run.journal.reserve_budgets(run.fence, operation,
                {name: (value, max_requests) for name, value in amounts.items()}))
        control = SenderRequestControl(journal, run.ref.run_id, state.keys.bindings, bounds)
        journal.sender_request_control = lambda: control
        services = SimpleNamespace(journal=journal, bounds=bounds, check_stop=check, diagnostics=diagnostics,
            work=SimpleNamespace(work_id='work'), assignment_epoch=1,
            assignment=SimpleNamespace(run_id=run.ref.run_id, action_id='action-1', attempt=1,
                lease=SimpleNamespace(allocation_id='worker', boot_id='boot-worker')))
        declaration = CallableSpec(fetch, call_kwargs={'client': RequestClient('policy')})
        kernel = compile_kernel_spec(MapOp(declaration), program_ref=None, bounds=bounds)
        bound, owner = bind_explicit_resources(declaration, spec=kernel, services=services, occurrence='node')
        owner.bind_tasks(create_task=asyncio.create_task)
        await owner.astart()
        try:
            yield SimpleNamespace(client=bound.call_kwargs['client'], owner=owner, active=active,
                run=run, control=control, declaration=declaration, spec=kernel, services=services)
        finally:
            active[0] = True
            await owner.aclose()
        assert not control._permits and not control._shares


@pytest.mark.asyncio
async def test_real_request_stream_redirect_and_same_scope_instances_charge_separately(tmp_path):
    with server() as (origin, calls):
        async with resources(tmp_path, origin) as r:
            response = await r.client.request('GET', origin + '/ok?q=1')
            assert response.is_closed and response.content == b'xx'
            async with r.client.stream('GET', origin + '/ok') as response:
                assert r.control._permits
                assert b''.join([c async for c in response.aiter_bytes()]) == b'xx'
            assert response.is_closed and not r.control._permits
            assert (await r.client.request('GET', origin + '/redirect')).status_code == 307
            bound, other = bind_explicit_resources(r.declaration, spec=r.spec, services=r.services, occurrence='node')
            other.bind_tasks(create_task=asyncio.create_task); await other.astart()
            try:
                await bound.call_kwargs['client'].request('GET', origin + '/ok')
            finally:
                await other.aclose()
            assert len(calls) == 4 and r.run.journal.budget_consumed('requests') == 4
            assert all('cookie' not in {key.lower() for key in h} for _, h in calls)
            assert r.owner.resources[0].manager.metrics['clients_created'] == 1


@pytest.mark.asyncio
@pytest.mark.parametrize('reader', ['request', 'bytes', 'raw'])
async def test_actual_chunked_response_bound_cannot_be_bypassed(tmp_path, reader):
    with server() as (origin, calls):
        async with resources(tmp_path, origin) as r:
            with pytest.raises(DataflowError, match='byte bound'):
                if reader == 'request':
                    await r.client.request('GET', origin + '/large')
                else:
                    async with r.client.stream('GET', origin + '/large') as response:
                        iterator = response.aiter_bytes() if reader == 'bytes' else response.aiter_raw()
                        async for _ in iterator:
                            pass
            assert len(calls) == 1 and r.run.journal.budget_consumed('requests') == 1
            assert not r.control._permits


@pytest.mark.asyncio
async def test_credentials_body_encoding_and_current_work_fail_before_or_at_real_send(tmp_path, monkeypatch):
    with server() as (origin, calls):
        async with resources(tmp_path, origin, accounts=True, monkeypatch=monkeypatch) as r:
            await r.client.request('GET', origin + '/ok')
            assert {k.lower(): v for k, v in calls[0][1].items()}['authorization'] == 'Bearer known-secret'
            for headers in ({'Authorization': 'Bearer stranger'}, {'Cookie': 'stolen'},
                            {'Host': 'different'}, {'Accept-Encoding': 'gzip'}):
                with pytest.raises(DataflowError):
                    await r.client.request('GET', origin + '/ok', headers=headers)
            with pytest.raises(DataflowError):
                await r.client.request('POST', origin, content=b'x' * 4097)
            r.active[0] = False
            with pytest.raises(DataflowError, match='work exited'):
                await r.client.request('GET', origin + '/ok')
            r.active[0] = True
            assert len(calls) == 1 and r.run.journal.budget_consumed('requests') == 1
            with pytest.raises(DataflowError, match='Encoded HTTP'):
                await r.client.request('GET', origin + '/encoded')
            assert len(calls) == 2 and not r.control._permits


@pytest.mark.asyncio
async def test_total_budget_stops_before_second_http_and_detach_closes_real_owner(tmp_path):
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    with server() as (origin, calls):
        async with resources(tmp_path, origin, max_requests=1) as r:
            await r.client.request('GET', origin + '/ok')
            with pytest.raises(RecoveryContractError):
                await r.client.request('GET', origin + '/ok')
            assert len(calls) == 1 and r.run.journal.budget_consumed('requests') == 1
            runtime = r.owner.resources[0]
            manager = runtime.manager
            await r.owner.detach_work(deadline=time.monotonic() + 2)
            assert manager.maintenance.done() and manager.reserved == 0 and runtime.sender.route is None
            with pytest.raises(DataflowError, match='lifetime'):
                await r.client.request('GET', origin + '/ok')


@pytest.mark.asyncio
async def test_work_rebind_preserves_proxy_but_never_reuses_prior_authorization(tmp_path):
    with server() as (origin, calls):
        async with resources(tmp_path, origin) as r:
            original = r.client
            first = r.owner.resources[0].sender
            with pytest.raises(DataflowError, match='detached'):
                await r.owner.rebind_work(r.services, deadline=time.monotonic() + 2)
            await r.client.request('GET', origin + '/ok')
            await r.owner.detach_work(deadline=time.monotonic() + 2)
            await r.owner.rebind_work(r.services, deadline=time.monotonic() + 2)
            assert r.client is original and r.owner.resources[0].sender is not first and first.route is None
            await r.client.request('GET', origin + '/ok')
            assert len(calls) == 2 and r.run.journal.budget_consumed('requests') == 2


@pytest.mark.asyncio
async def test_failed_transport_close_retains_original_share_until_actual_retry(tmp_path, monkeypatch):
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    with server() as (origin, calls):
        async with resources(tmp_path, origin, max_requests=1) as r:
            await r.client.request('GET', origin + '/ok')
            with pytest.raises(RecoveryContractError):
                await r.client.request('GET', origin + '/ok')
            runtime = r.owner.resources[0]
            client = next(iter(runtime.manager.clients.values()))['client']
            real_close = client.aclose
            async def failed_close():
                raise OSError('actual transport has not closed')
            monkeypatch.setattr(client, 'aclose', failed_close)
            with pytest.raises(BaseExceptionGroup):
                await r.owner.aclose()
            assert runtime.manager.reserved == 1 and r.control._permits and runtime.sender.route is not None
            monkeypatch.setattr(client, 'aclose', real_close)
            await r.owner.aclose()
            assert client.is_closed and runtime.manager.reserved == 0 and not r.control._permits
            assert len(calls) == 1


@pytest.mark.asyncio
async def test_metadata_context_is_data_and_uses_original_sender_binding(tmp_path):
    from demiflow.operator_llm.client import AsyncOperatorLLMClient
    from demiflow.services.contracts import bounded_metadata_get
    with server() as (origin, calls):
        async with resources(tmp_path, origin) as r:
            runtime = r.owner.resources[0]
            model = AsyncOperatorLLMClient.__new__(AsyncOperatorLLMClient)
            model._request_sender, model._request_gate = runtime.sender, runtime.gate
            model.base, model.options = origin, {'timeout_s': 2}
            model.model = SimpleNamespace(deployment=None)
            model.transport_context, model._diagnostics = None, None
            model.client = runtime.manager.client(None, proxy=None, capacity=1, keepalive=1,
                timeout=2, headers={})
            context = model._metadata_request_context()
            assert not callable(context)
            assert (await bounded_metadata_get(model, origin + '/ok', request_context=context)).content == b'xx'
            with pytest.raises(TypeError, match='bound client'):
                await bounded_metadata_get(model, origin + '/ok', request_context=model._http_stream)
            with pytest.raises(DataflowError, match='original bound sender'):
                await bounded_metadata_get(model, origin + '/ok', request_context=replace(context, bindings=object()))
            assert len(calls) == 1 and not r.control._permits


@pytest.mark.asyncio
async def test_explicit_client_samples_only_real_sends_on_original_optional_ring(tmp_path):
    from demiflow.execution.journal.diagnostic_buffer import DiagnosticBuffer, SAMPLE
    ring = DiagnosticBuffer(probabilities=(('request_timing', 1.),), capacity_bytes=65536,
                            assignment_epoch=1, occurrence_count=1)
    try:
        with server() as (origin, calls):
            async with resources(tmp_path, origin, diagnostics=SimpleNamespace(
                    buffer=ring, occurrences={'node': 0})) as r:
                with pytest.raises(DataflowError):
                    await r.client.request('GET', origin + '/ok', headers={'Authorization': 'undeclared'})
                assert ring.drain(max_bytes=65536, assignment_epoch=1) == b''
                await r.client.request('GET', origin + '/ok')
                values = list(SAMPLE.iter_unpack(ring.drain(max_bytes=65536, assignment_epoch=1)))
                assert len(values) == len(calls) == 1
                node, category, duration, members, error, epoch = values[0]
                assert (node, category, members, error, epoch) == (0, 2, 0, 0, 1) and duration >= 0
                assert r.run.journal.budget_consumed('requests') == 1
    finally:
        ring.close()
