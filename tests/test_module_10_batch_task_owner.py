"""Managed transport work must remain on its original service-task owner."""
import asyncio

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.operator_llm.systemone_batch import BatchTransport


def test_managed_transport_requires_task_owner_before_queue_creation(monkeypatch):
    monkeypatch.setattr(asyncio, 'create_task', lambda *a, **k: pytest.fail('unowned task'))
    with pytest.raises(DataflowError, match='original service task owner'):
        BatchTransport({}, None, managed=True)


@pytest.mark.asyncio
async def test_managed_transport_uses_and_drains_original_task_owner():
    tasks = []
    async def send(payloads):
        return [{'ok': True} for _ in payloads]
    def create_task(coro):
        task = asyncio.create_task(coro)
        tasks.append(task)
        return task
    transport = BatchTransport({'max_size': 1}, send, managed=True, create_task=create_task)
    assert await transport.submit(b'{}') == {'ok': True}
    await transport.aclose()
    assert tasks and all(task.done() for task in tasks)
