"""Real HTTP samples remain optional and never count cached model responses."""
import json
from types import SimpleNamespace

import pytest

from demiflow import data
from demiflow.execution.pipeline.run_context import ExecutionConfig, RunContext
from demiflow.execution.operator_bindings import request_diagnostics
from demiflow.execution.journal.diagnostic_buffer import DiagnosticBuffer
from image_http_fixture import fixture_http, json_definition
from test_embeddings import server


def test_disabled_or_broken_sampler_never_reads_clock_or_hides_business_failure(monkeypatch):
    def forbidden():
        raise AssertionError('diagnostic clock must not run')
    monkeypatch.setattr(request_diagnostics.time, 'monotonic_ns', forbidden)
    for observations in (None, SimpleNamespace(sample=lambda *a: None),
                         SimpleNamespace(sample=lambda *a: 1 / 0)):
        with pytest.raises(LookupError, match='business failure'):
            with request_diagnostics.request_sample(observations) as sample:
                sample.status(503)
                raise LookupError('business failure')


def test_selected_attempt_records_one_numeric_error_and_preserves_exception(monkeypatch):
    clocks = iter([10, 30, 50, 80])
    monkeypatch.setattr(request_diagnostics.time, 'monotonic_ns', lambda: next(clocks))
    recorded = []
    observations = SimpleNamespace(sample=lambda category, size:
        lambda duration, error: recorded.append((category, size, duration, error)))
    with request_diagnostics.request_sample(observations, 4) as sample:
        sample.status(429)
    with pytest.raises(RuntimeError, match='original'):
        with request_diagnostics.request_sample(observations):
            raise RuntimeError('original')
    assert recorded == [('request_timing', 4, 20, 1), ('request_timing', 1, 30, 1)]


@pytest.mark.parametrize('kind', ['timeout', 'http_timeout', 'cancel', 'generator_close', 'other'])
def test_selected_request_error_kind_is_fixed_without_reading_exception_text(kind):
    import asyncio
    import httpx
    class BusinessError(Exception):
        def __str__(self):
            raise AssertionError('Diagnostics read business exception text')
    error = {'timeout': TimeoutError(), 'http_timeout': httpx.ReadTimeout('private detail'),
             'cancel': asyncio.CancelledError(), 'generator_close': GeneratorExit(),
             'other': BusinessError()}[kind]
    recorded = []
    observations = SimpleNamespace(sample=lambda category, size:
        lambda duration, code: recorded.append((duration, code)))
    with pytest.raises(type(error)) as caught:
        with request_diagnostics.request_sample(observations):
            raise error
    assert caught.value is error and len(recorded) == 1
    assert recorded[0][0] >= 0 and recorded[0][1] == (
        2 if kind in ('timeout', 'http_timeout') else 3 if kind in ('cancel', 'generator_close') else 1)


def _capture(monkeypatch):
    samples = []
    original = DiagnosticBuffer.offer
    def offered(self, occurrence, category, duration, size, error, epoch):
        if category == 'request_timing':
            samples.append((occurrence, duration, size, error, epoch))
        return original(self, occurrence, category, duration, size, error, epoch)
    monkeypatch.setattr(DiagnosticBuffer, 'offer', offered)
    return samples


def _config():
    return ExecutionConfig(worker_mode='thread',
        diagnostics=(('request_timing', 1.),), diagnostic_buffer_bytes=65536)


def test_real_prompt_http_attempt_uses_original_worker_ring(tmp_path, fixture_http, monkeypatch):
    from demiflow.operator_llm import parse_prompt_pack
    samples = _capture(monkeypatch)
    monkeypatch.setenv('SYNTHETIC_JSON_KEY', 'fixture-only')
    config = parse_prompt_pack(json.dumps(json_definition(fixture_http['base'])))
    with RunContext.start(tmp_path / 'run', execution=_config()):
        rows = data.from_items([{'instruction': str(i)} for i in range(3)]).map_prompt(
            'answer', config=config, inputs=['instruction'], output='answer', max_requests=3,
            concurrency=1, options={'trust_env': False}).take_all(max_rows=3, max_bytes=65536)
    assert len(rows) == len(fixture_http['requests']) == len(samples) == 3
    assert all(duration >= 0 and size == 1 and error == 0 and epoch > 0
               for _, duration, size, error, epoch in samples)


def test_default_sdk_has_no_parallel_usage_or_timing_report_authority(tmp_path):
    from demiflow.data.api import DataAPI
    from demiflow.execution.executors.local import LocalDatasetExecutor
    from demiflow.execution.executors.ray import RayDatasetExecutor
    from demiflow.execution.journal import dataflow_operator_observations as observations
    from demiflow.operator_llm import history_observations as model_observations
    for owner in (LocalDatasetExecutor, RayDatasetExecutor):
        assert not hasattr(owner, 'operator_llm_usage')
    assert not hasattr(DataAPI, 'prompt_usage')
    for name in ('BusyClock', 'observe_busy', 'observe_publication', 'observe_operator',
                 'restore_operator_observations'):
        assert not hasattr(observations, name)
    assert not hasattr(model_observations, 'finish_journal_audit')
    executor = LocalDatasetExecutor(workers=1)
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(worker_mode='thread')) as run:
        assert DataAPI(executor).from_items([{'i': 1}]).take_all(max_rows=1, max_bytes=4096) == [{'i': 1}]
    metadata = executor._last_metadata
    assert metadata.run_ref == run.ref and metadata.rows_output == 1
    assert metadata.stages == () and not hasattr(executor, '_dataflow_prompt_usage')
    assert not {'models', 'operators', 'workers', 'call_concurrency', 'stage_processing_latency'} & metadata.diagnostics.keys()
    assert not (run.directory / 'telemetry.sqlite').exists()


def test_real_native_embedding_attempt_uses_original_worker_ring(server, tmp_path, monkeypatch):
    samples = _capture(monkeypatch)
    with RunContext.start(tmp_path / 'run', execution=_config()):
        rows = data.from_items([{'text': str(i)} for i in range(5)]).map_embeddings(
            model=server['model'], inputs={'text': 'text'}, batch_size=2,
            concurrency=1).take_all(max_rows=5, max_bytes=65536)
    assert len(rows) == 5 and len(server['bodies']) == len(samples) == 3


@pytest.mark.asyncio
async def test_embedding_cache_component_has_no_fresh_request_sample(server, tmp_path):
    # A private-cache kernel has no proven elastic worker window; it may be
    # unavailable. This separately checks the real actor/cache send boundary
    # with an explicitly admitted finite component buffer.
    from demiflow.embeddings.runtime import EmbeddingActor
    from demiflow.execution.journal.dataflow_operator_observations import CallbackObservations
    from demiflow.execution.journal.diagnostic_buffer import SAMPLE
    ring = DiagnosticBuffer(probabilities=(('request_timing', 1.),), capacity_bytes=65536,
                            occurrence_count=1, assignment_epoch=1)
    actor = EmbeddingActor(model=server['model'], inputs={'text': 'text'}, output='embedding',
        call_output='call', error_output=None, concurrency=1, label='test',
        options={'sqlite_journal': {'path': str(tmp_path / 'calls.sqlite')}},
        max_requests=1, service=None, request_gate=None)
    actor._diagnostics = CallbackObservations(diagnostics=SimpleNamespace(buffer=ring,
        occurrences={'embedding': 0}), occurrence='embedding', assignment_epoch=1)
    await actor.astart()
    try:
        first = await actor([{'text': 'value'}])
        assert len(first) == 1 and len(server['bodies']) == 1
        samples = list(SAMPLE.iter_unpack(ring.drain(max_bytes=65536, assignment_epoch=1)))
        assert len(samples) == 1 and samples[0][1] == 2
        cached = await actor([{'text': 'value'}])
        assert len(cached) == 1 and cached[0]['call']['reused']
        assert len(server['bodies']) == 1 and ring.drain(max_bytes=65536, assignment_epoch=1) == b''
    finally:
        await actor.aclose()
        ring.close()
