"""One original attempt deadline and actual-send clock survive service waits."""
import asyncio
from types import SimpleNamespace

import pytest

from demiflow.embeddings.payload import prepare
from demiflow.embeddings.runtime import EmbeddingActor
from test_module_10_embedding_http import server


def actor(server, **options):
    return EmbeddingActor(model=server['model'], inputs={'text': 'text'}, output='embedding',
        call_output=None, error_output='error', concurrency=1, label=None,
        options=options, max_requests=2, service=None, request_gate=None)


@pytest.mark.asyncio
async def test_native_embedding_rejects_missing_task_owner_before_starting_resources(server):
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    value = actor(server)
    value._native_recovery = SimpleNamespace()
    with pytest.raises(DataflowError, match='original service task owner'):
        await value.astart()
    assert not value._started and value._client is None and value._pool is None
    assert not server['bodies']


@pytest.mark.asyncio
async def test_embedding_deadline_includes_service_wait_without_cancelling_startup(server):
    value = actor(server, timeout_s=.02)
    await value.astart()
    started, finish = asyncio.Event(), asyncio.Event()
    class Owner:
        startup = None
        async def ensure_ready(self):
            async def run():
                started.set()
                await finish.wait()
            if self.startup is None:
                self.startup = asyncio.create_task(run())
            await asyncio.shield(self.startup)
        async def aclose(self):
            await self.startup
    owner = Owner()
    value._owner = owner
    try:
        with pytest.raises(TimeoutError):
            await value([{'text': 'blocked by readiness'}])
        assert started.is_set() and not owner.startup.done()
        assert not server['bodies']
    finally:
        finish.set()
        await value.aclose()
    assert owner.startup.done() and not owner.startup.cancelled()


@pytest.mark.asyncio
async def test_private_response_record_does_not_enable_unrequested_timestamps(server, tmp_path):
    value = actor(server, sqlite_journal={'path': str(tmp_path / 'calls.sqlite')})
    await value.astart()
    rows = [{'text': 'exact'}]
    try:
        assert len(await value(rows)) == 1
        *_, request = prepare(rows, model=value.model, inputs=value.inputs, options=value.options,
            error_output=value.error_output)
        record = await value._io(value._journal.lookup, request)
        assert 'elapsed_s' not in record and 'computed_at' not in record
        assert value._calls == 0  # The private journal already owns cumulative admission.
        assert len(await value(rows)) == 1 and len(server['bodies']) == 1
    finally:
        await value.aclose()


@pytest.mark.asyncio
async def test_private_reservation_precedes_actual_http_admission(server, tmp_path):
    value = actor(server, sqlite_journal={'path': str(tmp_path / 'admission.sqlite')})
    await value.astart()
    reserve = value._journal.reserve
    admission = []
    def record(request):
        admission.append((value.request_gate.active, value.request_gate.admitted))
        return reserve(request)
    value._journal.reserve = record
    try:
        await value([{'text': 'one'}])
        assert admission == [(0, 0)]
        assert value.request_gate.admitted == len(server['bodies']) == 1
        assert value.request_gate.active == 0
    finally:
        await value.aclose()


@pytest.mark.asyncio
async def test_standalone_embedding_uses_actual_service_selection(server):
    from dataclasses import replace
    from contextlib import asynccontextmanager
    from demiflow.services.contracts import ServiceSelection
    value = actor(server)
    value.model = replace(value.model, base_url='http://127.0.0.1:1')
    await value.astart()
    selections = []
    class Owner:
        async def ensure_ready(self): pass
        async def aclose(self): pass
        @asynccontextmanager
        async def request_slot(self):
            selections.append('enter')
            try:
                yield ServiceSelection(server['model'].base_url, 'actual-replica')
            finally:
                selections.append('closed')
    value._owner = Owner()
    try:
        assert (await value([{'text': 'selected'}]))[0]['embedding'] is not None
        assert len(server['bodies']) == 1 and selections == ['enter', 'closed']
        assert value.request_gate.active == 0
    finally:
        await value.aclose()


def test_actual_attempt_reuses_one_clock_for_control_and_optional_diagnostic(monkeypatch):
    from demiflow.execution.operator_bindings import request_diagnostics as diagnostics
    ticks = iter((10, 40))
    clock_calls, control, observed = [], [], []
    def now():
        clock_calls.append(True)
        return next(ticks)
    monkeypatch.setattr(diagnostics, 'time', SimpleNamespace(monotonic_ns=now))
    sampler = SimpleNamespace(sample=lambda *a: lambda duration, error: observed.append((duration, error)))
    with diagnostics.request_sample(sampler, elapsed=control.append) as sample:
        sample.status(503)
    assert len(clock_calls) == 2 and control == [30] and observed == [(30, 1)]


def test_control_only_clock_does_not_enable_stream_diagnostic_sampling(monkeypatch):
    from demiflow.execution.operator_bindings import request_diagnostics as diagnostics
    ticks = iter((10, 40))
    monkeypatch.setattr(diagnostics, 'time', SimpleNamespace(monotonic_ns=lambda: next(ticks)))
    response = SimpleNamespace(extensions={})
    with diagnostics.request_sample(None, elapsed=lambda value: None) as sample:
        sample.bind_stream(response)
    assert not response.extensions
