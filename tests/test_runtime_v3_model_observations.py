"""Optional model timing, necessary fees and explicit historical reads stay separate.

D13 retires per-actor report producers and automatic journal scans. The existing
historical validators still accept the original closed summary format.
"""
from collections import Counter
from dataclasses import replace
import os
from copy import deepcopy
from threading import Lock
import time

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from demiflow.execution.journal.dataflow_model_observations import (
    validate_summaries, validate_routed_model_summaries,
)
from demiflow.execution.journal.diagnostic_buffer import DiagnosticBuffer, SAMPLE
from demiflow.execution.pipeline.run_context import ExecutionConfig, RunContext
from test_embeddings import server
from test_map_prompt_async import server as prompt_server, prompt, PACK
from test_request_diagnostics import _capture


def summary(*, kind='embedding'):
    # Historical input, not a replacement report producer. This is the original
    # one-response shape, including empty stream histograms and .25 s buckets.
    empty = dict(count=0, total_s=0., bucket_s=.25, overflow_count=0,
                 p50_upper_s=None, p95_upper_s=None)
    value = dict(call_records=1, reused=0, input_tokens=2, output_tokens=0,
        records_without_usage=0, errors=0,
        latency=dict(count=1, total_s=.1, bucket_s=.25, overflow_count=0,
                     p50_upper_s=.25, p95_upper_s=.25),
        stream_timings={key: dict(empty) for key in
            ('first_byte_s', 'first_event_s', 'first_content_s', 'max_body_gap_s')})
    if kind == 'embedding':
        value.update(profiled_batches=0, phases={},
                     shared_admission={'requests': 1, 'peak': 1, 'wait_s': 0.})
    return value


@pytest.mark.parametrize('bad', ['bool', 'negative', 'nan', 'unknown', 'histogram', 'phase', 'overflow', 'byte_budget'])
def test_historical_model_observation_closed_shape_and_bounds(bad):
    value, limit = summary(), 16384
    if bad == 'bool': value['call_records'] = True
    if bad == 'negative': value['input_tokens'] = -1
    if bad == 'nan': value['latency']['total_s'] = float('nan')
    if bad == 'unknown': value['invented_bill'] = 1
    if bad == 'histogram': value['latency']['p95_upper_s'] = 'fast'
    if bad == 'phase': value['phases'] = {'decode': {'count': 1, 'total': 0., 'max': 3.}}
    if bad == 'overflow': value['latency']['overflow_count'] = 2
    if bad == 'byte_budget': limit = 16
    with pytest.raises((DataflowError, RecoveryContractError)):
        validate_summaries([value], maximum=1, max_bytes=limit)


def test_historical_instance_histograms_remain_separate_and_bounded():
    values = [summary(), summary()]
    values[1]['input_tokens'] = 0
    before = deepcopy(values)
    restored = validate_summaries(values, maximum=2, max_bytes=16384)
    assert restored == before and values == before
    assert restored[0]['input_tokens'] == 2 and restored[1]['input_tokens'] == 0
    restored[0]['latency']['count'] = 99
    assert values == before
    with pytest.raises(DataflowError, match='count'):
        validate_summaries(values, maximum=1, max_bytes=16384)


def test_work_rebind_and_new_boot_do_not_merge_old_optional_samples():
    def ring(epoch):
        return DiagnosticBuffer(probabilities=(('request_timing', 1.),),
            capacity_bytes=16384, occurrence_count=2, assignment_epoch=epoch)
    old = ring(1)
    new = ring(1)  # A new physical boot owns a different ring, even at epoch 1.
    try:
        assert old.offer(0, 'request_timing', 100, 2, 0, 1)
        assert new.offer(0, 'request_timing', 10, 1, 0, 1)
        assert tuple(SAMPLE.iter_unpack(new.drain(max_bytes=16384, assignment_epoch=1))) == ((0, 2, 10, 1, 0, 1),)
        assert old.bind_epoch(2)
        assert not old.offer(0, 'request_timing', 200, 2, 0, 1)
        assert old.drain(max_bytes=16384, assignment_epoch=2) == b''
        assert old.offer(1, 'request_timing', 5, 1, 0, 2)
        assert tuple(SAMPLE.iter_unpack(old.drain(max_bytes=16384, assignment_epoch=2))) == ((1, 2, 5, 1, 0, 2),)
    finally:
        old.close()
        new.close()


def execution():
    return ExecutionConfig(workers=4, worker_mode='thread',
        diagnostics=(('request_timing', 1.),), diagnostic_buffer_bytes=65536)


def test_real_private_result_reuse_and_explicit_history_audit_are_not_drain_metrics(tmp_path, server, monkeypatch):
    from demiflow.operator_llm import call_ref
    audit = call_ref.journal_totals
    def forbidden(*args):
        raise AssertionError('Action drain must not scan private response history')
    monkeypatch.setattr(call_ref, 'journal_totals', forbidden)
    path = tmp_path/'calls.sqlite'
    for index in range(2):
        with RunContext.start(tmp_path/f'run-{index}', execution=execution(), limits={'max_requests': 4}) as run:
            rows = data.from_items([{'text': str(i)} for i in range(4)]).map_embeddings(
                model=server['model'], inputs={'text': 'text'}, batch_size=1, concurrency=2,
                call_output='call', options={'sqlite_journal': {'path': str(path)}}).take_all(
                    max_rows=4, max_bytes=65536)
            assert len(rows) == 4 and all(row['embedding'] for row in rows)
            assert all(row['call']['reused'] is bool(index) for row in rows)
            assert run.journal.budget_consumed('requests') == (0 if index else 4)
        before = path.read_bytes()
        totals = audit(path)
        assert totals['responses'] == totals['requests'] == 4
        assert totals['usage_records'] == 4 and totals['input_tokens'] == 28
        assert path.read_bytes() == before
    assert len(server['bodies']) == 4
    assert 'models' not in run.report(detail='full')


def test_retired_batch_profile_requires_job_diagnostics_before_io(server, tmp_path):
    path = tmp_path/'profile.json'
    with pytest.raises(ValueError, match='profile_path.*RunContext.*diagnostics'):
        data.from_items([{'text': 'one'}]).map_embeddings(model=server['model'],
            inputs={'text': 'text'}, options={'profile_path': str(path)})
    assert not server['bodies'] and not path.exists()


def test_historical_prompt_summary_has_no_invented_embedding_fields():
    value = summary(kind='prompt')
    assert validate_summaries([value], maximum=1, max_bytes=16384, kind='prompt') == [value]
    assert 'phases' not in value and 'profiled_batches' not in value and 'shared_admission' not in value
    with pytest.raises(DataflowError, match='invalid'):
        validate_summaries([{**value, 'phases': {}, 'profiled_batches': 0}],
                           maximum=1, max_bytes=16384, kind='prompt')


def test_real_prompt_and_embedding_keep_two_occurrences_and_original_fees(server, prompt_server, tmp_path, monkeypatch):
    samples = _capture(monkeypatch)
    with RunContext.start(tmp_path/'run', execution=execution(), limits={'max_requests': 4}) as run:
        flow = prompt(data.from_items([{'item': i, 'text': str(i)} for i in range(2)]), concurrency=2)
        rows = flow.map_embeddings(model=server['model'], inputs={'text': 'text'},
            batch_size=1, concurrency=2).take_all(max_rows=2, max_bytes=65536)
        assert run.journal.budget_consumed('requests') == 4
    assert len(rows) == len(server['bodies']) == len(prompt_server['requests']) == 2
    assert all(row['answer'] == 'ok' and row['embedding'] for row in rows)
    assert sorted(Counter(item[0] for item in samples).values()) == [2, 2]
    assert all(duration >= 0 and size == 1 and error == 0 and epoch > 0
               for _, duration, size, error, epoch in samples)
    assert run.report(detail='full')['diagnostics']['availability'] in ('partial', 'unavailable')


def test_historical_routed_observation_requires_each_sealed_child_once():
    config = {'concurrency': 1, 'routes': {'a': {}, 'b': {}}}
    entries = [{'instance': 0, 'route': name, 'summary': summary(kind='prompt')} for name in ('a', 'b')]
    assert validate_routed_model_summaries(entries, configuration=config, max_bytes=16384) == entries
    for invalid in (entries[:1], [entries[0], entries[0]],
                    [entries[0], {**entries[1], 'route': 'undeclared'}],
                    [entries[0], {**entries[1], 'instance': True}]):
        with pytest.raises(DataflowError):
            validate_routed_model_summaries(invalid, configuration=config, max_bytes=16384)


def test_real_routed_prompts_keep_named_requests_and_actual_gate(prompt_server, tmp_path, monkeypatch):
    from demiflow.operator_llm.parser import parse_prompt_pack
    config = parse_prompt_pack(PACK)
    routes = {name: {'config': parse_prompt_pack(PACK.replace('mock-model', name)), 'concurrency': 1}
              for name in ('a', 'b')}
    from model_policy_fixture import execution_policy
    controls = execution_policy(os.environ['TEST_PROMPT_URL'], credential_env='TEST_PROMPT_KEY',
        adaptive={'initial_concurrency': 1, 'max_concurrency': 1}, concurrency=1)
    controls = replace(controls, workers=4, diagnostics=execution().diagnostics,
                       diagnostic_buffer_bytes=execution().diagnostic_buffer_bytes)
    routes['a']['request_policy'] = 'model'
    samples = _capture(monkeypatch)
    active, peak, lock = Counter(), Counter(), Lock()
    def respond(body, index):
        name = body['model']
        with lock:
            active[name] += 1
            peak[name] = max(peak[name], active[name])
        try:
            time.sleep(.03)
            return {'result': name}
        finally:
            with lock:
                active[name] -= 1
    prompt_server['respond'] = respond
    with RunContext.start(tmp_path/'run', execution=controls, limits={'max_requests': 3}) as run:
        rows = data.from_items([{'item': i, 'route': name} for i, name in enumerate(('a', 'a', 'b'))]).map_prompt(
            'enrich', config=config, inputs={'payload': 'item'}, output='answer',
            routes=routes, route='route', concurrency=2).take_all(max_rows=3, max_bytes=65536)
        assert run.journal.budget_consumed('requests') == 3
    assert Counter(item['body']['model'] for item in prompt_server['requests']) == {'a': 2, 'b': 1}
    assert len(rows) == 3 and all(row['answer'] == row['route'] for row in rows)
    assert peak['a'] == 1 and not any(active.values())
    # Sampling is occurrence-scoped, not a second per-route billing ledger.
    assert len(samples) == 3 and len({item[0] for item in samples}) == 1
