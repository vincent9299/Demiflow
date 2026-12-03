"""Cooperative cancellation preserves admitted HTTP responses on original owners."""
import asyncio
import os
import sqlite3

import pytest

from demiflow.operator_llm.call_ref import journal_totals
from demiflow.operator_llm.client import AsyncOperatorLLMClient
from demiflow.operator_llm.model import OperatorLLMRequest, PromptModel, TextPart
from demiflow.services.request_limits import ServiceStopped
from test_module_10_embedding_http import server
from test_module_10_embedding_deadline import actor
from test_module_10_sse_http import sse_server


async def cancel_after_admission(task, admitted):
    async with asyncio.timeout(5):
        while not admitted():
            await asyncio.sleep(.005)
    task.cancel(ServiceStopped('operator_stop_file'))
    with pytest.raises(asyncio.CancelledError):
        await task


@pytest.mark.asyncio
async def test_embedding_cooperative_cancel_drains_original_http(server, tmp_path):
    path = tmp_path / 'embedding.sqlite'
    value = actor(server, sqlite_journal={'path': str(path)})
    server['delay'] = .15
    await value.astart()
    try:
        task = asyncio.create_task(value([{'text': 'paid'}]))
        await cancel_after_admission(task, lambda: len(server['bodies']) == 1)
    finally:
        await value.aclose()
    assert len(server['bodies']) == 1
    with sqlite3.connect(path) as db:
        assert db.execute('SELECT count(*) FROM calls WHERE response_json IS NOT NULL').fetchone()[0] == 1
        assert db.execute('SELECT count(*) FROM calls WHERE error_json IS NOT NULL').fetchone()[0] == 0


@pytest.mark.asyncio
async def test_prompt_cooperative_cancel_drains_original_http(sse_server, tmp_path):
    path = tmp_path / 'prompt.sqlite'
    sse_server['delay'] = .02
    model = PromptModel('mock-model', 'openai_compatible', base_url=os.environ['TEST_PROMPT_URL'],
                        api_key_env='TEST_PROMPT_KEY')
    client = AsyncOperatorLLMClient(model, {'stream': True, 'trust_env': False,
        'sqlite_journal': {'path': str(path)}, 'timeout_s': 5})
    try:
        task = asyncio.create_task(client.execute(OperatorLLMRequest(
            'paid', 'v1', model.name, (TextPart('paid'),))))
        await cancel_after_admission(task, lambda: len(sse_server['requests']) == 1)
    finally:
        await client.aclose()
    assert len(sse_server['requests']) == 1
    assert journal_totals(path)['responses'] == 1
    assert journal_totals(path)['transport_errors'] == 0
