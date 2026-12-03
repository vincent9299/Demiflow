"""Model cleanup keeps every unconfirmed owner and survives repeated cancellation."""
import asyncio

import pytest

from demiflow.embeddings.model import EmbeddingModel
from demiflow.embeddings.runtime import EmbeddingActor
from demiflow.operator_llm.runtime import AsyncOperatorLLMRuntime, InProcessOperatorLLMCoordinator


class Owner:
    def __init__(self):
        self.calls = 0
        self.entered, self.release = asyncio.Event(), asyncio.Event()

    async def aclose(self):
        self.calls += 1
        if self.calls == 1:
            raise RuntimeError('physical exit unknown')
        self.entered.set()
        await self.release.wait()


async def retry_cancelled_close(target, owner):
    task = asyncio.create_task(target.aclose())
    await owner.entered.wait()
    task.cancel()
    await asyncio.sleep(0)
    task.cancel()
    await asyncio.sleep(0)
    assert not task.done()
    another = asyncio.create_task(target.aclose())
    owner.release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    await another
    assert owner.calls == 2


@pytest.mark.asyncio
async def test_embedding_unknown_close_retains_owner_and_retries_after_other_resources_finish():
    actor = EmbeddingActor(model=EmbeddingModel('fixture', 'fixed', 3, 'http://127.0.0.1:1/v1'),
        inputs={'text': 'text'}, output='vector', call_output=None, error_output=None, concurrency=1,
        label=None, options={}, max_requests=None, service=None, request_gate=None)
    await actor.astart()
    owner = Owner()
    actor._owner = owner
    with pytest.raises(ExceptionGroup, match='cleanup'):
        await actor.aclose()
    assert actor._owner is owner and actor._started
    assert actor._client is None and actor._pool is None and actor._response_pool is None
    await retry_cancelled_close(actor, owner)
    assert actor._owner is None and not actor._started


@pytest.mark.asyncio
async def test_prompt_unknown_close_retains_original_owner_for_retry():
    runtime = AsyncOperatorLLMRuntime(None, InProcessOperatorLLMCoordinator())
    owner = Owner()
    runtime._service_owner = owner
    runtime._service_owners['original-model'] = owner
    with pytest.raises(RuntimeError, match='unknown'):
        await runtime.aclose()
    assert runtime._service_owner is owner and runtime._service_owners == {'original-model': owner}
    await retry_cancelled_close(runtime, owner)
    assert runtime._service_owner is None and runtime._service_owners == {}
