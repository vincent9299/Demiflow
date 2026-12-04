"""Native non-deterministic model recovery and admission boundaries."""
import json
import os

import pytest

from demiflow import data
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.operator_llm import parse_prompt_pack
from image_http_fixture import fixture_http, definition, json_definition


def test_nondeterministic_text_expansion_preserves_known_image_identity(tmp_path, fixture_http, monkeypatch):
    def planned_children(row):
        return [{'instruction': row['plan'] + ':' + str(i)} for i in range(2)]


    def fail_after_effect(row):
        if os.getenv('NATIVE_PLANNING_FAIL') == '1':
            raise RuntimeError('planned image was saved')
        return row

    from image_http_fixture import fixture_http as image_fixture
    generator = image_fixture.__wrapped__()
    images = next(generator)
    monkeypatch.setenv('SYNTHETIC_JSON_KEY', 'fixture-only')
    fixture_http['response_override'] = {'choices': [{'message': {'content': '{"answer":"alpha"}'}}]}
    text = parse_prompt_pack(json.dumps(json_definition(fixture_http['base'])))
    image = parse_prompt_pack(json.dumps(definition(images['base'], template='{{ instruction }}')))
    def graph():
        return data.from_items([{'instruction': 'make a plan'}]).map_prompt(
            'answer', config=text, inputs=['instruction'], output='plan', max_requests=1,
            options={'trust_env': False, 'max_request_bytes': 8192, 'max_response_bytes': 8192, 'max_event_bytes': 8192}
        ).flat_map(planned_children).map_prompt(
            'generate', config=image, inputs=['instruction'], output='image', call_output='call',
            error_output='error', max_requests=4,
            options={'object_store': str(tmp_path/'assets'), 'image_encoding': 'preserve',
                'limits': {'max_images': 2, 'max_image_bytes': 4096, 'max_text_bytes': 1024,
                    'max_pixels': 64, 'max_total_pixels': 128, 'max_request_bytes': 8192,
                    'max_response_bytes': 8192}}
        ).map(fail_after_effect)
    limits = {'memory_bytes': 256*1024**2, 'max_row_bytes': 65536, 'max_batch_bytes': 262144,
              'checkpoint_rows': 512, 'checkpoint_interval_ms': 60000}
    try:
        monkeypatch.setenv('NATIVE_PLANNING_FAIL', '1')
        with pytest.raises(RuntimeError, match='planned image was saved'):
            with RunContext.start(tmp_path/'run', limits=limits) as run:
                reference = run.ref
                graph().materialize()
        assert len(fixture_http['requests']) == 1
        assert len(images['requests']) >= 1
        fixture_http['response_override'] = {'choices': [{'message': {'content': '{"answer":"beta"}'}}]}
        monkeypatch.delenv('NATIVE_PLANNING_FAIL')
        with RunContext.resume(reference) as resumed:
            rows = graph().materialize().take_all(max_rows=1_000_000, max_bytes=1024**3)
        assert sorted(row['instruction'] for row in rows) == ['alpha:0', 'alpha:1']
        assert len(fixture_http['requests']) == 1
        assert 2 <= len(images['requests']) <= 4
        assert set(r['body']['prompt'] for r in images['requests']) == {'alpha:0', 'alpha:1'}
        assert resumed.journal.budget_consumed('requests') == len(images['requests']) + 1
    finally:
        generator.close()


@pytest.mark.parametrize('confirmed_unsent', [True, False])
def test_private_reissue_requires_original_unsent_evidence_and_explicit_repair(tmp_path, confirmed_unsent):
    from driver_operator_test_support import private_history_recovery
    observed = private_history_recovery(tmp_path, 'confirmed_unsent' if confirmed_unsent else 'unknown')
    assert observed['refused'] is (not confirmed_unsent)
    assert observed['reused'] is (True if confirmed_unsent else None)
    assert observed['requests_budget'] == (2 if confirmed_unsent else 1)


def test_default_response_uses_worker_budget_without_control_archive(tmp_path, fixture_http, monkeypatch):
    monkeypatch.setenv('SYNTHETIC_JSON_KEY', 'fixture-only')
    config = parse_prompt_pack(json.dumps(json_definition(fixture_http['base'])))
    with RunContext.start(tmp_path/'run', limits={'max_control_bytes': 1024**2}) as run:
        result = data.from_items([{'instruction': 'bounded'}]).map_prompt(
            'answer', config=config, inputs=['instruction'], output='answer', max_requests=1,
            options={'trust_env': False, 'max_response_bytes': 960*1024,
                     'max_request_bytes': 8192, 'max_event_bytes': 8192}).materialize()
        assert len(result.take_all(max_rows=1, max_bytes=65536)) == 1
        assert run.journal.budget_consumed('requests') == 1
        with run.journal._connection() as db:
            assert db.execute("SELECT 1 FROM sqlite_master WHERE name='calls'").fetchone() is None
    assert len(fixture_http['requests']) == 1


def test_received_image_finishes_durability_during_cooperative_cancel(tmp_path, fixture_http, monkeypatch):
    from demiflow.execution.outputs.object_sink import ObjectSink
    from test_managed_image_execution import native_dataset, run_limits
    original = ObjectSink.stage
    cancelled = []

    def cancel_before_storage(store, raw, *, admitted=False):
        if not cancelled:
            cancelled.append(True)
            RunContext.cancel(store.run.ref)
        return original(store, raw, admitted=admitted)

    monkeypatch.setattr(ObjectSink, 'stage', cancel_before_storage)
    with pytest.raises(Exception, match='cancellation requested'):
        with RunContext.start(tmp_path/'run', limits=run_limits()) as run:
            reference = run.ref
            native_dataset(tmp_path/'assets', fixture_http, 1).materialize()
    assert len(fixture_http['requests']) == 1
    assert run.journal.budget_consumed('requests') == 1
    with run.journal._connection() as db:
        assert db.execute("SELECT 1 FROM sqlite_master WHERE name='calls'").fetchone() is None
    # A paid response before any confirmed cut is not a durable output promise.
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    with pytest.raises(DataflowError, match='No committed cut with journal proof'):
        with RunContext.resume(reference):
            native_dataset(tmp_path/'assets', fixture_http, 1).materialize()
    assert len(fixture_http['requests']) == 1
