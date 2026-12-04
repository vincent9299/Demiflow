"""Only a completed and closed current HTTP error grants a paid retry."""
import asyncio
from contextlib import asynccontextmanager

import httpx
import pytest

from demiflow.embeddings.config import embedding_options
from demiflow.operator_llm.errors import PromptBudgetExceededError
from demiflow.operator_llm.http_retry import http_error_retry_policy
from test_module_10_embedding_http import server
from test_module_10_embedding_deadline import actor

POLICY = {'statuses': [429, 503], 'max_retries': 1, 'backoff_s': [0]}


def test_embedding_uses_exact_prompt_finite_retry_validator():
    assert embedding_options({'http_error_retry': POLICY})['http_error_retry'] == http_error_retry_policy(POLICY)
    assert 'http_error_retry' not in embedding_options()
    with pytest.raises(ValueError):
        embedding_options({'http_error_retry': {**POLICY, 'max_retries': True}})


@pytest.mark.asyncio
@pytest.mark.parametrize('private', [False, True])
async def test_actual_closed_http_error_retries_and_readmits(server, tmp_path, private):
    options = {'http_error_retry': POLICY}
    if private:
        options['sqlite_journal'] = {'path': str(tmp_path / 'retry.sqlite')}
    value = actor(server, **options)
    server['on_request'] = lambda: server.update(status=503 if len(server['bodies']) == 1 else 200)
    await value.astart()
    try:
        rows = await value([{'text': 'same original batch'}])
        assert rows[0]['embedding'] == pytest.approx([.6, .8, 0.])
        assert len(server['bodies']) == value.request_gate.admitted == 2
        assert value.request_gate.active == 0
        if private:
            await value([{'text': 'same original batch'}])
            assert len(server['bodies']) == 2
        else:
            assert value._calls == 2
    finally:
        await value.aclose()


@pytest.mark.asyncio
async def test_retry_exhaustion_does_not_send_a_third_request(server):
    server['status'] = 503
    value = actor(server, http_error_retry=POLICY)
    await value.astart()
    try:
        with pytest.raises(httpx.HTTPStatusError):
            await value([{'text': 'always failing'}])
        assert len(server['bodies']) == value._calls == 2
    finally:
        await value.aclose()


@pytest.mark.asyncio
async def test_new_retry_must_pay_the_remaining_original_budget(server):
    server['status'] = 503
    value = actor(server, http_error_retry=POLICY)
    value.max_requests = 1
    await value.astart()
    try:
        with pytest.raises(PromptBudgetExceededError):
            await value([{'text': 'one paid request only'}])
        assert len(server['bodies']) == value._calls == 1
    finally:
        await value.aclose()


@pytest.mark.asyncio
async def test_late_response_close_failure_never_grants_retry(server):
    server['status'] = 503
    value = actor(server, http_error_retry=POLICY)
    await value.astart()
    original = value._client.stream
    @asynccontextmanager
    async def close_failure(*args, **kwargs):
        async with original(*args, **kwargs) as response:
            yield response
        raise httpx.ReadError('actual response cleanup failed')
    value._client.stream = close_failure
    try:
        with pytest.raises(httpx.ReadError):
            await value([{'text': 'unknown close'}])
        assert len(server['bodies']) == value._calls == 1
    finally:
        await value.aclose()


@pytest.mark.asyncio
async def test_timeout_never_grants_retry(server):
    server['delay'] = .1
    value = actor(server, http_error_retry=POLICY, timeout_s=.02)
    await value.astart()
    try:
        with pytest.raises((TimeoutError, httpx.TimeoutException)):
            await value([{'text': 'unknown response'}])
        assert len(server['bodies']) <= 1 and value._calls == 1
    finally:
        await value.aclose()


@pytest.mark.asyncio
async def test_native_live_retry_gets_a_new_original_budget_reservation(server):
    from test_runtime_v3_m import make_services
    from demiflow.execution.operator_bindings.dataflow_model_journal import bind_embedding_adapter
    from demiflow.execution.operator_bindings.work import bind_tasks
    from demiflow.execution.worker.row_scope import RowScope, set_row_scope
    services, _, port = make_services()
    value = actor(server, http_error_retry=POLICY)
    bind_embedding_adapter(value, services=services, node_id='native-retry')
    bind_tasks(value, create_task=asyncio.create_task)
    server['on_request'] = lambda: server.update(status=503 if len(server['bodies']) == 1 else 200)
    await value.astart()
    try:
        with set_row_scope(RowScope('original-batch')):
            rows = await value([{'text': 'same membership'}])
        assert rows[0]['embedding'] == pytest.approx([.6, .8, 0.])
        commands = [c for c in port.commands if c.operation in ('reserve', 'reserve_http_retry')]
        assert [c.operation for c in commands] == ['reserve', 'reserve_http_retry']
        first, second = commands
        assert first.request_key == second.request_key
        assert first.operation_id != second.operation_id
        assert first.reservation[0] != second.reservation[0]
        assert first.reservation[1] == second.reservation[1]
        assert port.budgets['requests'] == len(server['bodies']) == 2
        # Delivery retry of this exact reserve keeps the original budget id.
        port.native_request(second)
        assert port.budgets['requests'] == 2
    finally:
        await value.aclose()


@pytest.mark.asyncio
async def test_saved_private_error_does_not_manufacture_live_retry(server, tmp_path):
    value = actor(server, http_error_retry=POLICY,
        sqlite_journal={'path': str(tmp_path / 'saved-error.sqlite')})
    server['status'] = 503
    await value.astart()
    try:
        with pytest.raises(httpx.HTTPStatusError):
            await value([{'text': 'previous failed delivery'}])
        assert len(server['bodies']) == 2
        with pytest.raises(httpx.HTTPStatusError):
            await value([{'text': 'previous failed delivery'}])
        assert len(server['bodies']) == 2
    finally:
        await value.aclose()
