"""Actual model HTTP and private journals drain on the original Worker loop.

This is an instance/component check. It does not substitute for the sealed
driver/host chain, whose providers must pass the separate public reproducer.
"""
import asyncio
from concurrent.futures import ThreadPoolExecutor
import json
import os
import sqlite3
import time
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.kernels.async_instance import AsyncInstance, current_callback_deadline
from demiflow.services.request_limits import COOPERATIVE_STOP_REASON, ServiceStopped
from test_module_10_embedding_deadline import actor as embedding_actor
from test_module_10_embedding_http import server
from test_module_10_sse_http import sse_server, wire


class PromptActor:
    def __init__(self, path):
        self.path = path
        self.client = None

    async def astart(self):
        from demiflow.operator_llm.client import AsyncOperatorLLMClient
        from demiflow.operator_llm.model import PromptModel
        self.model = PromptModel('mock-model', 'openai_compatible',
            base_url=os.environ['TEST_PROMPT_URL'], api_key_env='TEST_PROMPT_KEY')
        self.client = AsyncOperatorLLMClient(self.model, {'stream': True, 'trust_env': False,
            'sqlite_journal': {'path': str(self.path)}, 'timeout_s': 5})

    async def __call__(self, rows):
        from demiflow.operator_llm.model import OperatorLLMRequest, TextPart
        return await self.client.execute(OperatorLLMRequest(
            'paid', 'v1', self.model.name, (TextPart(rows[0]['text']),)))

    async def aclose(self):
        if self.client is not None:
            await self.client.aclose()


@pytest.mark.parametrize('kind', ['embedding', 'prompt'])
@pytest.mark.parametrize('outcome', ['response', 'error', 'deadline'])
def test_original_worker_stop_keeps_actual_model_http_and_journal_owner(
        tmp_path, server, sse_server, kind, outcome):
    path = tmp_path / (kind + '.sqlite')
    if kind == 'embedding':
        target = embedding_actor(server, sqlite_journal={'path': str(path)}, timeout_s=5)
        state, key = server, 'bodies'
        state['delay'] = .15 if outcome != 'deadline' else 1
        if outcome == 'error':
            state['status'] = 400
    else:
        target = PromptActor(path)
        state, key = sse_server, 'requests'
        state['delay'] = .015 if outcome != 'deadline' else .2
        if outcome == 'error':
            state['respond'] = lambda body, index: wire(done=False)

    deadlines, original_owners = [], []
    async def invoke(rows):
        from demiflow.execution.kernels.async_instance import _CALLBACK_WORK
        original_owners.append(_CALLBACK_WORK.get())
        deadlines.append(current_callback_deadline())
        return await target(rows)

    # Lifecycle has its ordinary original budget; only the business callback
    # receives the short deadline. Stop must never replace that deadline.
    instance = AsyncInstance(invoke, NS(bounds=NS(timeout_ms=3000), check_stop=lambda: None),
                             owner=target, timeout=.3 if outcome == 'deadline' else 2)
    instance.start()
    refused_cleanup = []
    started = time.monotonic()
    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(instance, [{'text': 'paid'}])
        try:
            until = time.monotonic() + 2
            while not state[key] and time.monotonic() < until:
                time.sleep(.005)
            assert len(state[key]) == 1 and len(deadlines) == 1
            original = deadlines[0]
            assert original is not None and original > started
            instance.request_stop(COOPERATIVE_STOP_REASON)
            with pytest.raises((DataflowError, asyncio.CancelledError, ServiceStopped, TimeoutError)):
                future.result(3)
            if outcome == 'deadline':
                assert time.monotonic() - started < .9
        finally:
            # A hard timeout can report the real protected descendant once;
            # retain this same instance and retry after that owner has exited.
            until = time.monotonic() + 3
            while True:
                try:
                    instance.close()
                    break
                except DataflowError as error:
                    if error.code != 'DEADLINE_EXCEEDED' or time.monotonic() >= until:
                        raise
                    refused_cleanup.append(time.monotonic())
                    assert instance.thread.is_alive() and not instance._closed
                    assert not instance._close_called
                    # A real HTTP descendant can exit between the loop's
                    # refusal and this thread observing its exception. Keep
                    # the original owner identity to check its deadline; do
                    # not require an already-exited owner to remain active.
                    assert original_owners and all(owner.deadline == original for owner in original_owners)
                    time.sleep(.01)
    assert len(state[key]) == 1 and not instance.thread.is_alive()
    assert bool(refused_cleanup) == (outcome == 'deadline')
    if kind == 'embedding':
        with sqlite3.connect(path) as db:
            requests, responses, errors = db.execute(
                'SELECT count(*), sum(response_json IS NOT NULL), sum(error_json IS NOT NULL) FROM calls').fetchone()
            response = json.loads(db.execute('SELECT response_json FROM calls').fetchone()[0])
            assert response['status_code'] == (400 if outcome == 'error' else 200)
    else:
        from demiflow.operator_llm.call_ref import journal_totals
        totals = journal_totals(path)
        requests, responses, errors = totals['requests'], totals['responses'], totals['transport_errors']
    assert requests == 1
    # An HTTP 400 is a confirmed provider response. A truncated SSE stream is
    # a transport error. Timed-out waiters do not erase later confirmed paid
    # results while the same physical owner still drains its admitted request.
    transport_error = kind == 'prompt' and outcome == 'error'
    assert responses == (0 if transport_error else 1)
    assert errors == (1 if transport_error else 0)
