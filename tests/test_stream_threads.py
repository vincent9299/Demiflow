"""Blocking stages must be bounded, leave the event loop live, and drain safely.

PYTEST_DONT_REWRITE: callback bytecode must match ordinary user Python;
pytest assertion rewriting otherwise captures its own unbounded module state.
Python assertions remain enabled and are exercised inside real workers.
"""
import asyncio
import contextvars
import threading
import time

import pytest

from demiflow.data.api import DataAPI


def _thread_pipeline(*, require_three_calls):
    context = contextvars.ContextVar('thread-stage-test', default='missing')
    context.set('run-context')
    ready = threading.Barrier(3, timeout=3) if require_three_calls else None
    loop_received = threading.Event()
    names = set()

    def prepare(row):
        assert context.get() == 'run-context'
        names.add(threading.current_thread().name)
        if ready is not None:
            ready.wait()
        if row['i'] != 0:
            assert loop_received.wait(3), 'blocking worker froze the async consumer'
        return {'prepared': [row, {**row, 'duplicate': True}]}

    async def consume(row):
        loop_received.set()
        await asyncio.sleep(0)
        return row

    result = (DataAPI().from_items([{'i': i} for i in range(3)])
              .map(prepare, execution='thread', concurrency=3, queue_depth=1)
              .flat_map(lambda row: row['prepared'])
              .map(consume, concurrency=1).materialize().take_all(max_rows=1_000_000, max_bytes=1024**3))
    assert len(result) == 6
    assert 1 <= len(names) <= 3 and all(n.startswith('demiflow-kernel-call_') for n in names)
    if require_three_calls:
        assert len(names) == 3
    assert not any(t.name in names for t in threading.enumerate())


def test_threads_overlap_and_preserve_context_without_blocking_async_stage():
    # Concurrency is a ceiling inside the original byte budget. Small actual
    # rows must run at defaults; three simultaneous widest-row reservations
    # are not required. The explicit-bound case below proves real overlap.
    _thread_pipeline(require_three_calls=False)


def test_thread_bound_and_catch_contract():
    lock = threading.Lock()
    active = maximum = 0
    misses = []

    def prepare(row):
        nonlocal active, maximum
        with lock:
            active += 1
            maximum = max(maximum, active)
        try:
            time.sleep(.005)
            if row['i'] == 0:
                misses.append('error')
                raise LookupError('expected missing input')
            if row['i'] % 2 == 0:
                misses.append('empty')
                return {'prepared': None}
            return {'prepared': row}
        finally:
            with lock:
                active -= 1

    stats = (DataAPI().from_items([{'i': i} for i in range(20)])
             .map(prepare, execution='thread', concurrency=3, queue_depth=1,
                        catch=(LookupError,), label='blocking')
             .flat_map(lambda row: [row['prepared']] if row['prepared'] is not None else []).run())
    # Concurrency is an admitted ceiling; a 5 ms call need not overlap the
    # next source delivery. The explicit-bound barrier test proves overlap.
    assert 1 <= maximum <= 3 and active == 0
    assert stats.committed_output_rows == 10
    assert misses.count('error') == 1 and misses.count('empty') == 9


def test_failure_drains_running_threads_before_actor_close():
    finished = threading.Event()
    started = threading.Barrier(2, timeout=3)
    closed = []

    class Prepare:
        concurrency = 2

        def __call__(self, row):
            started.wait()
            if row['i'] == 0:
                raise ValueError('fatal input')
            time.sleep(.4)
            finished.set()
            return row

        async def aclose(self):
            assert finished.is_set(), 'actor closed while a worker still used it'
            closed.append(True)

    with pytest.raises(ValueError, match='fatal input'):
        (DataAPI().from_items([{'i': 0}, {'i': 1}])
         .map(Prepare(), execution='thread', concurrency=2).run())
    assert closed == [True]


def test_thread_policy_rejects_unenforceable_timeout_and_async_work():
    source = DataAPI().from_items([{'i': 1}])
    with pytest.raises(ValueError, match='execution'):
        source.map(lambda r: r, execution='invalid')
    with pytest.raises(ValueError, match='hard_timeout'):
        source.map(lambda r: r, execution='thread', hard_timeout=1)

    async def asynchronous(row):
        return row

    with pytest.raises(TypeError, match='synchronous'):
        source.map(asynchronous, execution='thread')
    assert source.map(lambda r: asynchronous(r), execution='thread').take_all(max_rows=1, max_bytes=65536) == [{'i': 1}]


def test_common_thread_graph_keeps_original_live_events_under_explicit_row_bounds(tmp_path):
    from demiflow.execution.pipeline.run_context import RunContext
    # Seal the actual row envelope so all three output reservations fit.
    # Preserve the default total grant and three-second business barriers.
    with RunContext.start(tmp_path / 'run', limits={
            'max_row_bytes': 8192, 'max_batch_bytes': 65536}):
        _thread_pipeline(require_three_calls=True)


def test_large_concurrency_remains_a_ceiling_inside_original_default_byte_budget(tmp_path, monkeypatch):
    from demiflow.execution.kernels.concurrent_calls import ConcurrentCalls
    from demiflow.execution.pipeline.run_context import RunContext
    observed = []
    launch = ConcurrentCalls._launch
    def launched(calls, *args, **kwargs):
        result = launch(calls, *args, **kwargs)
        if calls.count == 64:
            observed.append((calls.bytes_in_flight, calls.byte_limit, calls.output_reserve))
        return result
    monkeypatch.setattr(ConcurrentCalls, '_launch', launched)
    with RunContext.start(tmp_path / 'run') as run:
        limits = dict(run.limits)
        rows = (DataAPI().from_items([{'i': i} for i in range(12)])
            .map(lambda row: row, execution='thread', concurrency=64)
            .take_all(max_rows=12, max_bytes=65536))
        assert dict(run.limits) == limits
    assert sorted(row['i'] for row in rows) == list(range(12))
    assert observed and all(0 < held <= limit < 64 * reserve for held, limit, reserve in observed)
