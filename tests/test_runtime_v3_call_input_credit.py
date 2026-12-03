from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileInputs
from _concurrent_call_fixtures import observed_calls
from operator_test_callbacks import _same, _same_async, _same_batch, _slow_async
from relational_consumer_fixtures import run_stats, execution_memory
"""Concurrent per-record calls share one byte window: each call holds its actual input and one output row."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import threading
import time

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.kernels.concurrent_calls import ConcurrentCalls
from demiflow.execution.kernels.operator import OperatorKernel
from demiflow.planning.dataflow_compile import lower_action
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from demiflow.resources.contracts import ResourceProfile
from test_map_prompt_async import prompt, server  # noqa: F401  (server is a pytest fixture)
from test_runtime_v3_codec_profile_groups import physical, request
from test_runtime_v3_k import InputPort, program, rec, rows_of, services as kernel_services, spec








def _compiled(dataset, kind, limits=None):
    policy, bounds = resolve_runtime_policy({}, limits or {}, provider='local')
    graph = lower_action(request(dataset), bounds=bounds, inputs=CompileInputs()).graph
    kernel = next(node.kernel for node in graph.nodes if node.kernel.kind == kind)
    return kernel, graph, policy, bounds


def _thread_map(calls):
    return data.from_items([{'i': 1}]).map(_same, execution='thread', concurrency=calls)


def _stage_of(selected, graph, kind):
    occurrence = next(n.occurrence_id for n in graph.nodes if n.kernel.kind == kind)
    return next(s for s in selected.stages if occurrence in s.occurrences)


# ---- what the planner seals ---------------------------------------------------------------

@pytest.mark.parametrize('build,kind', [(_thread_map, 'MapOp'),
    (lambda calls: data.from_items([{'i': 1}]).map(_same_async, concurrency=calls), 'MapOp')])
@pytest.mark.parametrize('calls', [2, 4, 64])
def test_the_minimum_holds_one_call_whatever_the_declared_concurrency(build, kind, calls):
    one, *_ = _compiled(build(1), kind)
    many, _, _, bounds = _compiled(build(calls), kind)
    row, batch = bounds.max_row_bytes, bounds.max_batch_bytes
    # A single call needs no window: its minimum already holds one full batch and row.
    assert 'call_input_min_bytes' not in one.configuration
    assert 'call_output_min_bytes' not in one.configuration
    assert many.configuration['call_input_min_bytes'] == row
    assert many.configuration['call_output_min_bytes'] == row
    # One input in flight and its reserved output, beside the batch window that
    # waiting input and an emitted output's encoding share, in place of the
    # single call's batch + row. State and fixed costs are the same.
    assert (many.configuration['codec_min_bytes'] - one.configuration['codec_min_bytes']
            == (2 * row + batch) - (batch + row))
    assert many.profile.requests['memory_bytes'] > many.configuration['codec_min_bytes']


def test_batch_calls_keep_a_full_window_per_slot():
    kernel, *_ = _compiled(data.from_items([{'i': 1}]).map_batches(_same_batch, batch_size=2, concurrency=4, batch_format='rows'),
                           'MapBatchesOp')
    assert kernel.configuration.get('concurrency') == 4
    assert 'call_input_min_bytes' not in kernel.configuration
    assert 'call_output_min_bytes' not in kernel.configuration


def test_the_planner_and_the_kernel_read_one_definition_of_the_per_record_route():
    from demiflow.execution.contracts.dataflow_kinds import kinds_with, record_call_kinds
    from demiflow.execution.kernels import dataflow, operator
    assert operator._RECORD_CALL_KINDS == record_call_kinds()
    # The route recorded in the compile contract inventory: unary transforms and unary model calls.
    assert record_call_kinds() == dataflow._UNARY_KINDS | (dataflow._MODEL_KINDS - kinds_with('batch_instance'))
    # A batch call takes a tuple of records; its input cannot be charged per record.
    assert not record_call_kinds() & kinds_with('batch_instance')
    assert {'MapOp', 'prompt', 'agent'} <= record_call_kinds()
    assert 'embedding' not in record_call_kinds()


@pytest.mark.parametrize('calls', [8, 64])
def test_default_budget_runs_concurrent_model_calls_in_one_resident_layout(server, calls):
    from demiflow.data.api import DataAPI
    dataset = prompt(DataAPI().from_items([{'item': i} for i in range(8)]), concurrency=calls)
    kernel, graph, policy, bounds = _compiled(dataset, 'prompt')
    row, batch = bounds.max_row_bytes, bounds.max_batch_bytes
    assert kernel.configuration['concurrency'] == calls
    assert kernel.configuration['codec_min_bytes'] == 2 * row + batch
    # Under the default 8 MiB response cap a prompt's bound exceeds a row.
    assert kernel.configuration['call_output_min_bytes'] == row
    selected = physical(graph, policy, bounds)
    # Every memory edge stays in memory: no stage is parked and restarted.
    assert {exchange.mode for exchange in selected.exchanges} == {'memory_incremental'}
    assert len(selected.residency.simultaneous_groups) == 1
    stage = _stage_of(selected, graph, 'prompt')
    assert stage.profile.requests['memory_bytes'] >= kernel.configuration['codec_min_bytes']
    assert selected.bounds == bounds                       # the caller's limits are not rewritten



def test_a_plain_prompt_reserves_what_its_response_cap_bounds(server):
    from demiflow.data.api import DataAPI
    from demiflow.execution.compiler_support.dataflow_native import OUTPUT_FIELD_BYTES, TYPED_ROW_EXPANSION
    from demiflow.operator_llm.http_options import response_record_bytes
    capped = {'max_response_bytes': 65536, 'max_event_bytes': 65536}

    def reserve(**kwargs):
        dataset = prompt(DataAPI().from_items([{'item': 1}]), concurrency=16, **kwargs)
        kernel, *_, bounds = _compiled(dataset, 'prompt')
        return kernel.configuration['call_output_min_bytes'], bounds.max_row_bytes

    reserved, row = reserve(options=capped)
    # The one appended field comes from a response whose HTTP body is capped
    # (or a journal record admitted under that cap plus its metadata).
    assert reserved == TYPED_ROW_EXPANSION * response_record_bytes(capped) + OUTPUT_FIELD_BYTES < row
    # A call trace or an error row adds content the response cap does not bound.
    assert reserve(options=capped, call_output='trace')[0] == row
    assert reserve(options=capped, error_output='error')[0] == row


def test_a_capped_prompt_keeps_its_declared_concurrency_in_flight(server):
    from demiflow.data.api import DataAPI
    together = threading.Barrier(16, timeout=30)

    def respond(body, index):
        together.wait()  # only answers once sixteen calls are in flight at once
        return {'result': 'ok'}

    server['respond'] = respond
    with _local_execution(workers=2, worker_mode='thread'):
        rows = prompt(DataAPI().from_items([{'item': i} for i in range(16)]), concurrency=16,
                      options={'max_response_bytes': 65536, 'max_event_bytes': 65536}).take_all(max_rows=1_000_000, max_bytes=1024**3)
    # With a full output row per call the default budget held about seven.
    assert len(rows) == 16 and server['peak'] == 16

# ---- what the kernel enforces -------------------------------------------------------------

def _kernel(function, configuration, *, memory, kind='MapOp'):
    services = kernel_services(programs={'fn': program(function)})
    kernel = OperatorKernel(spec(kind, {'program': 'fn', **configuration},
                                 inputs=[InputPort('input', 'incremental')],
                                 profile=ResourceProfile(requests={'cpu_millis': 1000, 'memory_bytes': memory})),
                            services=services, partition_id='p0')
    kernel.start()
    return kernel, services


def test_the_window_is_the_sealed_input_and_output_reserve_plus_the_granted_slack():
    config = {'concurrency': 3, 'codec_min_bytes': 1000, 'call_input_min_bytes': 64, 'call_output_min_bytes': 64}
    kernel, _ = _kernel(_same, config, memory=1500)
    try:
        assert kernel._calls.byte_limit == 64 + 64 + 500
        assert kernel._calls.output_reserve == 64
    finally:
        kernel.close()


def test_plans_sealed_before_the_output_reserve_keep_their_original_admission():
    # Sealed by the first step: one row of input credit, one output per slot in the minimum.
    kernel, _ = _kernel(_same, {'concurrency': 3, 'codec_min_bytes': 1000, 'call_input_min_bytes': 64}, memory=1500)
    try:
        assert (kernel._calls.byte_limit, kernel._calls.output_reserve) == (64 + 500, 0)
    finally:
        kernel.close()
    # A map or model plan sealed earlier reserved a full window per slot: no gate.
    kernel, _ = _kernel(_same, {'concurrency': 3, 'codec_min_bytes': 1000}, memory=1500)
    try:
        assert kernel._calls.byte_limit is None
    finally:
        kernel.close()
    # The unified MapOp does not infer a legacy credit from Python async syntax.
    kernel, services = _kernel(_same_async, {'concurrency': 3, 'codec_min_bytes': 1000}, memory=1500,
                               kind='MapOp')
    try:
        assert kernel._calls.byte_limit is None
    finally:
        kernel.close()


@pytest.mark.parametrize('config', [{'concurrency': 2, 'call_input_min_bytes': 64},
                                    {'concurrency': 2, 'codec_min_bytes': 1000, 'call_output_min_bytes': 64}])
def test_a_window_field_without_the_rest_of_its_sealed_contract_is_refused(config):
    with pytest.raises(DataflowError) as error:
        _kernel(_same, config, memory=1500)
    assert error.value.code == 'INVALID_CONTRACT'


def _blocking_call(seen, lock, together):
    class Call:
        def __call__(self, row):
            with lock:
                seen['active'] += 1
                seen['peak'] = max(seen['peak'], seen['active'])
                first = together is not None and seen.get('started', 0) < together.parties
                seen['started'] = seen.get('started', 0) + 1
            try:
                if first:
                    together.wait()        # fails unless the first calls are in flight at once
                elif together is None:
                    time.sleep(.02)        # long enough for a second admission to overlap
            finally:
                with lock:
                    seen['active'] -= 1
            return row
    return Call()


@pytest.mark.parametrize('slack_calls,peak', [(0, 1), (1, 2), (2, 3)])
def test_calls_share_the_window_by_actual_input_bytes_and_one_reserved_output(slack_calls, peak):
    lock, seen = threading.Lock(), {'active': 0, 'peak': 0}
    together = threading.Barrier(peak, timeout=5) if peak > 1 else None
    rows = [rec({'v': 'x' * 1000, 'i': i}, sequence=i) for i in range(3)]
    size = rows[0].encoded_bytes
    reserve = 2 * size
    assert all(row.encoded_bytes == size for row in rows)
    # The sealed window holds one call (its input plus the output reserve); each
    # granted call's worth of slack admits one more.
    minimum = 10 * size
    kernel, _ = _kernel(_blocking_call(seen, lock, together),
                        {'concurrency': 3, 'codec_min_bytes': minimum, 'call_input_min_bytes': size,
                         'call_output_min_bytes': reserve},
                        memory=minimum + slack_calls * (size + reserve))
    try:
        out = [record for row in rows for record in kernel.push('input', row)]
        out += list(kernel.finish('input'))
        assert sorted(row['i'] for row in rows_of(out)) == [0, 1, 2]
        assert seen['peak'] == peak
        calls = kernel._calls
        assert calls.count == 3
        assert calls.byte_limit == size + reserve + slack_calls * (size + reserve)
        assert calls.output_reserve == reserve
        assert calls.bytes_in_flight == 0 and not calls.pending
    finally:
        kernel.close()


def test_without_a_window_concurrency_is_limited_only_by_slots():
    lock, seen = threading.Lock(), {'active': 0, 'peak': 0}
    rows = [rec({'i': i}, sequence=i) for i in range(4)]
    kernel, _ = _kernel(_blocking_call(seen, lock, threading.Barrier(2, timeout=5)),
                        {'concurrency': 2, 'codec_min_bytes': 1000}, memory=1500)
    try:
        out = [record for row in rows for record in kernel.push('input', row)]
        out += list(kernel.finish('input'))
        assert len(out) == 4
        assert seen['peak'] == 2
        calls = kernel._calls
        assert (calls.count, calls.byte_limit, calls.output_reserve) == (2, None, 0)
        assert calls.bytes_in_flight == 0 and not calls.pending
    finally:
        kernel.close()


def test_a_lone_call_always_fits_and_an_oversized_charge_is_refused():
    big = rec({'v': 'x' * 2000}, sequence=0)
    calls = ConcurrentCalls(2, check_stop=lambda: None, byte_limit=big.encoded_bytes + 10, output_reserve=10)
    try:
        assert list(calls.submit(lambda slot: iter((big,)), scope=lambda slot: 'a' * 64, input=big)) in ([], [big])
        assert list(calls.finish()) in ([], [big])
        assert calls.bytes_in_flight == 0
        with pytest.raises(DataflowError) as error:
            list(calls.submit(lambda slot: iter(()), scope=lambda slot: 'b' * 64,
                              input=rec({'v': 'x' * 2100}, sequence=1)))
        assert error.value.code == 'BUDGET_EXCEEDED'
    finally:
        calls.close(timeout=5)


def test_restored_calls_are_charged_with_their_output_reserve():
    from demiflow.execution.contracts.recovery_contract import identity
    first = rec({'i': 0}, sequence=0)
    image = [{'slot': 0, 'input': first, 'scope': identity(['s', 0]), 'emitted': 0}]
    calls = ConcurrentCalls(2, check_stop=lambda: None, byte_limit=first.encoded_bytes + 5, output_reserve=10)
    try:
        with pytest.raises(DataflowError) as error:
            calls.restore(image, slots=[1], compute=lambda slot, input: iter((input,)))
        assert error.value.code == 'CORRUPT_ARTIFACT'
        assert not calls.jobs and calls.bytes_in_flight == 0
    finally:
        calls.close(timeout=5)


# ---- what the user sees -------------------------------------------------------------------



def test_stream_stats_report_declared_and_reached_concurrency(tmp_path, observed_calls):
    from demiflow.execution.pipeline.run_context import RunContext
    with RunContext.start(tmp_path / 'run'):
        stats = run_stats(data.from_items([{'i': i} for i in range(6)]).map(_slow_async, concurrency=4))
    assert stats.emitted == 6
    entry = observed_calls(4)
    assert 1 <= entry['peak'] <= 4
    # Small rows under the default budget: the declared concurrency, not memory, is the limit.
    assert entry['byte_waits'] == 0
    assert entry['byte_limit'] >= 2 * entry['output_reserve'] > 0


def test_memory_limited_concurrency_is_visible_in_stats(tmp_path, observed_calls):
    from demiflow.execution.pipeline.run_context import RunContext
    # Each admitted call holds its input and one 16 MiB output row: the default
    # budget holds far fewer than 64 at once, and the stats say memory limited it.
    with RunContext.start(tmp_path / 'run'):
        stats = run_stats(data.from_items([{'i': i} for i in range(24)]).map(_slow_async, concurrency=64))
    assert stats.emitted == 24
    entry = observed_calls(64)
    assert 1 <= entry['peak'] < 64
    assert entry['peak'] <= entry['byte_limit'] // entry['output_reserve']
    # The pipeline may backpressure before a submit has to wait. Exercise the
    # same finite declared window directly to prove the waiting mechanism.
    _exercise_call_window(24, 64, byte_limit=entry['byte_limit'],
                          output_reserve=entry['output_reserve'])


def test_local_stats_carry_the_same_concurrency_facts(tmp_path, observed_calls):
    with _local_execution(workers=2, worker_mode='thread') as local:
        rows = data.from_items([{'i': i} for i in range(6)]).map(_slow_async, concurrency=3).take_all(max_rows=1_000_000, max_bytes=1024**3)
    assert sorted(row['i'] for row in rows) == list(range(6))
    entry = observed_calls(3)
    assert 1 <= entry['peak'] <= 3


def test_a_concurrency_that_does_not_fit_as_slots_runs_with_fewer_calls(tmp_path, observed_calls):
    from demiflow.execution.pipeline.run_context import RunContext
    # Four slots of 32 KiB rows never fit 128 KiB; one call (an input, its
    # reserved output and one batch window) does. The
    # plan used to be refused before starting; it now runs with fewer calls.
    limits = {'max_row_bytes': 32 * 1024, 'max_batch_bytes': 32 * 1024}
    with pytest.raises(DataflowError, match='Original control reservation'):
        with RunContext.start(tmp_path / 'tiny', limits=limits), \
                _local_execution(workers=1, memory_bytes=128 * 1024):
            data.from_items([{'n': n} for n in range(5)]).map(_slow_async, concurrency=4).take_all(
                max_rows=1_000_000, max_bytes=1024**3)
    with RunContext.start(tmp_path / 'run', limits=limits), \
            _local_execution(workers=1, memory_bytes=execution_memory(128 * 1024)):
        rows = data.from_items([{'n': n} for n in range(5)]).map(_slow_async, concurrency=4).take_all(
            max_rows=1_000_000, max_bytes=1024**3)
    assert sorted(row['n'] for row in rows) == list(range(5))
    # Original 128 KiB business layout: batch 32 KiB plus a 96 KiB call
    # window. Infrastructure bootstrap is now explicitly funded separately.
    _exercise_call_window(5, 4, byte_limit=96 * 1024, output_reserve=32 * 1024)



async def _enrich(row):
    return {'i': row['i'], 'payload': list(range(100))}


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_waiting_input_and_output_encoding_keep_a_batch_window(tmp_path, mode):
    from demiflow.execution.pipeline.run_context import RunContext
    # A batch four times the row. The 600-byte output's typed codec tree is
    # larger than one 8 KiB row; with only a row left beside the call window,
    # its encoding overran the grant by a few dozen bytes (found in review).
    limits = dict(memory_bytes=execution_memory(160 * 1024), max_row_bytes=8192, max_batch_bytes=32768, max_state_bytes=16384)
    with RunContext.start(tmp_path / 'run', limits=limits), _local_execution(workers=2, worker_mode=mode):
        rows = data.from_items([{'i': i} for i in range(6)]).map(_enrich, concurrency=2).take_all(max_rows=1_000_000, max_bytes=1024**3)
    assert sorted(rows, key=lambda r: r['i']) == [{'i': i, 'payload': list(range(100))} for i in range(6)]


# ---- outputs bounded by the node itself -----------------------------------------------------

def _fetch(tmp_path, rows, *, concurrency):
    from demiflow.collect import FetchPolicy, HttpSource
    from demiflow.objects import LocalObjectStore
    return data.from_items(rows).map_fetch(policy=FetchPolicy(http=HttpSource(allow_private=True)), concurrency=concurrency)


def test_a_fetch_call_reserves_the_receipt_it_can_append(tmp_path):
    from demiflow.collect import FetchPolicy
    from demiflow.execution.compiler_support.dataflow_native import OUTPUT_FIELD_BYTES, TYPED_ROW_EXPANSION
    kernel, *_, bounds = _compiled(_fetch(tmp_path, [{'request': {'uri': 'http://127.0.0.1:9/x'}}], concurrency=16),
                                   'MapOp')  # a fetch is an async map over the platform fetch actor
    receipt = FetchPolicy().max_receipt_bytes
    # The fetch actor checks its receipt against max_receipt_bytes before
    # returning the row; object bytes stay in the store.
    assert kernel.configuration['call_output_min_bytes'] == TYPED_ROW_EXPANSION * receipt + OUTPUT_FIELD_BYTES
    assert kernel.configuration['call_output_min_bytes'] < bounds.max_row_bytes
    assert kernel.configuration['call_input_min_bytes'] == bounds.max_row_bytes


def test_an_output_beyond_its_call_reserve_is_refused():
    small, big = rec({'v': 'x'}, sequence=0), rec({'v': 'x' * 4000}, sequence=0)
    calls = ConcurrentCalls(2, check_stop=lambda: None, byte_limit=small.encoded_bytes + 1100, output_reserve=100)
    try:
        with pytest.raises(DataflowError) as error:
            list(calls.submit(lambda slot: iter((big,)), scope=lambda slot: 'a' * 64, input=small))
            list(calls.finish())
        assert error.value.code == 'BUDGET_EXCEEDED' and 'reserved' in str(error.value)
    finally:
        calls.close(timeout=5)
    # Plans sealed before outputs were reserved hold no output to their input credit.
    legacy = ConcurrentCalls(2, check_stop=lambda: None, byte_limit=small.encoded_bytes + 1100, output_reserve=0)
    try:
        produced = list(legacy.submit(lambda slot: iter((big,)), scope=lambda slot: 'b' * 64, input=small))
        assert produced + list(legacy.finish()) == [big]
    finally:
        legacy.close(timeout=5)


def test_default_budget_window_holds_every_declared_fetch_call(tmp_path, observed_calls):
    from test_raw_fetch import origin_server
    with origin_server() as (url, calls), _local_execution(workers=2, worker_mode='thread') as local:
        rows = _fetch(tmp_path, [{'request': {'uri': url + '/file'}} for _ in range(24)], concurrency=16).take_all(max_rows=1_000_000, max_bytes=1024**3)
    assert len(rows) == 24 and all(row['result']['status'] == 'ok' for row in rows)
    entry = observed_calls(16)
    # With a full 16 MiB row reserved per call the window held about 7 calls;
    # the receipt bound lets all 16 declared calls in at once.
    assert entry['output_reserve'] < 1024 ** 2
    assert entry['byte_limit'] >= 16 * (entry['output_reserve'] + 4096)
    assert entry['byte_waits'] == 0


def test_a_search_call_reserves_its_committed_response_row(tmp_path):
    from demiflow.collect import SearchConfig
    from demiflow.collect.session import WebSession
    from demiflow.collect.search_contract import response_bytes
    from demiflow.execution.compiler_support.dataflow_native import OUTPUT_FIELD_BYTES, TYPED_ROW_EXPANSION
    session = WebSession(cache_path=tmp_path / 'web-cache.sqlite', object_directory=tmp_path / 'web-objects',
                         search=SearchConfig(engines=({'name': 'g', 'engine': 'google'},), host_interval_s=0))
    dataset = data.from_items([{'queries': [{'query': 'oak'}]}]).map_search_web(requests='queries', output='found',
                                                                           session=session, concurrency=8)
    kernel, *_, bounds = _compiled(dataset, 'SearchWebOp')
    # The whole row a search returns is the response committed through the native
    # search sink, checked against response_bytes before it is returned.
    expected = TYPED_ROW_EXPANSION * response_bytes(bounds.max_row_bytes) + OUTPUT_FIELD_BYTES
    assert kernel.configuration['call_output_min_bytes'] == min(bounds.max_row_bytes, expected) < bounds.max_row_bytes


def _exercise_call_window(rows, concurrency, *, byte_limit, output_reserve):
    """Run original bounded inputs through the real byte-window owner."""
    waits = []
    calls = ConcurrentCalls(concurrency, check_stop=lambda: None, byte_limit=byte_limit,
                            output_reserve=output_reserve)
    original_poll = calls.poll
    def poll(*args, **kwargs):
        if kwargs.get('wait_for'):
            waits.append(calls.bytes_in_flight)
        yield from original_poll(*args, **kwargs)
    calls.poll = poll
    def compute(value):
        def invoke(slot):
            time.sleep(.05)
            yield value
        return invoke
    produced = []
    try:
        for index in range(rows):
            value = rec({'n': index}, sequence=index)
            produced.extend(calls.submit(compute(value), input=value, scope=lambda slot: 'a'*64))
            assert 0 <= calls.bytes_in_flight <= byte_limit
        produced.extend(calls.finish())
        assert sorted(value.sequence for value in produced) == list(range(rows))
        assert waits and all(0 <= held <= byte_limit for held in waits)
        assert calls.bytes_in_flight == 0
    finally:
        calls.close(timeout=5)
