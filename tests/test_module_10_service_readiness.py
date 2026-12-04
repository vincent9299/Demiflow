"""Management probe retries remain inside their original supervised startup."""
from types import SimpleNamespace

import httpx
import pytest

from demiflow.execution.kernels.async_instance import AsyncInstance
from demiflow.services.contracts import bind_service_tasks
from runtime_v3_managed_http_scenarios import managed_fixture, assert_reaped


def test_actual_managed_start_keeps_transient_probe_failure_inside_startup(tmp_path, monkeypatch, request):
    from demiflow.services import http
    value = managed_fixture(tmp_path, monkeypatch, request=request)
    owner = value['service'].bind(value['model'])
    instance = AsyncInstance(lambda value: value, SimpleNamespace(
        bounds=SimpleNamespace(timeout_ms=10000), check_stop=lambda: None))
    original, calls = http.bounded_metadata_get, []
    async def probe(client, url, **kwargs):
        calls.append(url)
        if len(calls) == 1:
            raise httpx.ConnectError('the owned service has not opened its listener yet')
        return await original(client, url, **kwargs)
    monkeypatch.setattr(http, 'bounded_metadata_get', probe)
    instance.start()
    async def start():
        bind_service_tasks(owner, create_task=instance.create_service_task)
        await owner.ensure_ready()
        instance.check_lifecycle()
    try:
        instance.resolve(start())
        assert len(calls) >= 3  # Failed readiness, real readiness and model verification.
    finally:
        instance.resolve(owner.aclose(), closing=True)
        instance.close()
    assert_reaped(value, starts=1, requests=0)
