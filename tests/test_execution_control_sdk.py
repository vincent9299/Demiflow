"""D12 public SDK gates with original authorities and real Worker execution.

The business probes record actual callback lifetime, including generator yields.
They never grant capacity or replace the scheduler, journal, or worker transport.
"""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import asyncio
from contextlib import contextmanager
import os
import threading
import time

import pytest

from demiflow import data
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from _worker_event_fixtures import emit, events


@contextmanager
def observed(path, stage):
    token = f'{stage}:{os.getpid()}:{threading.get_ident()}:{time.monotonic_ns()}'
    emit(path, 'enter', token=token, stage=stage)
    try:
        yield
    finally:
        emit(path, 'exit', token=token, stage=stage)


def scalar(path, stage, *, delay=.005):
    def call(row):
        with observed(path, stage):
            time.sleep(delay)
            return row
    return call


def assert_lifetimes(path, *, limit, minimum=1):
    active, peak, count = set(), 0, 0
    log = events(path)
    for entry in log:
        if entry['event'] == 'enter':
            assert entry['token'] not in active
            active.add(entry['token'])
            peak = max(peak, len(active))
            count += 1
        elif entry['event'] == 'exit':
            assert entry['token'] in active
            active.remove(entry['token'])
    assert not active and minimum <= peak <= limit
    assert count > 0
    return log, peak


def wait_until(condition, *, timeout=8):
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() >= deadline:
            pytest.fail('real Worker transition did not complete within its finite deadline')
        time.sleep(.01)


@contextmanager
def execution(directory, *, groups=None, mode='process', workers=4, partitions=1):
    config = ExecutionConfig(workers=workers, partitions=partitions, worker_mode=mode,
        memory_bytes=256 * 1024**2, batch_rows=4, block_size=2, node_groups=groups or {})
    # Keep the existing local deployment entry; no resource_root/planning
    # override asks RunContext to bind a second Dataset executor.
    with RunContext.start(directory, execution=config,
            limits={'timeout_s': 20, 'cancel_grace_s': 3,
                    'max_row_bytes': 8192, 'max_batch_bytes': 65536}) as run:
        with _local_execution(workers=workers, worker_mode=mode, partitions=partitions,
                memory_bytes=config.memory_bytes, batch_rows=4, block_size=2):
            yield run


def test_two_real_fetch_workers_share_one_node_limit_and_real_peak(tmp_path, monkeypatch):
    from demiflow.collect import FetchPolicy, HttpSource
    from demiflow.execution.worker.execution_slots import _ExecutionSlots
    from test_map_fetch_request_shares import _origin

    # Ordinary MapOp is conservatively one semantic owner today. Native fetch
    # already proves row-local execution, so this public declaration genuinely
    # exercises two Worker allocations without changing compiler capabilities.
    original = _ExecutionSlots.try_begin
    owners, observations, received = {}, [], []
    lock = threading.Lock()
    def observe_begin(owner, occurrence):
        with lock:
            permit = original(owner, occurrence)
            if permit is not None:
                owners[owner._holder] = owner
                observations.append((owner._holder, occurrence,
                    sum(sum(item._active.values()) for item in owners.values())))
            return permit
    monkeypatch.setattr(_ExecutionSlots, 'try_begin', observe_begin)
    def handle(handler):
        received.append(handler.path)
        handler.send_response(200)
        handler.send_header('Content-Length', '4')
        handler.end_headers()
        time.sleep(.05)
        handler.wfile.write(b'data')
    with _origin(handle) as url, execution(tmp_path / 'run', mode='thread', workers=8, partitions=2):
        result = data.from_items([{'id': i, 'request': url + '/data'} for i in range(12)]).map_fetch(
            policy=FetchPolicy(max_object_bytes=4096, http=HttpSource(allow_private=True)),
            concurrency=2, node_concurrency=2).take_all(max_rows=12, max_bytes=1 << 20)
    assert sorted(row['id'] for row in result) == list(range(12))
    assert len(received) == 12 and all(row['result']['status'] == 'ok' for row in result)
    assert len(owners) == 2 and len({occurrence for _, occurrence, _ in observations}) == 1
    assert max(active for _, _, active in observations) == 2
    assert all(not any(owner._active.values()) for owner in owners.values())


def test_fused_generator_and_two_scalars_progress_with_group_two(tmp_path):
    path = str(tmp_path / 'generator-chain.jsonl')
    def expand(row):
        with observed(path, 'A'):
            for offset in range(4):
                yield {'id': row['id'] * 4 + offset}
    with execution(tmp_path / 'run', groups={'chain': 2}):
        result = (data.range(2).flat_map(expand, concurrency_group='chain')
            .map(scalar(path, 'B'), concurrency_group='chain')
            .map(scalar(path, 'C'), concurrency_group='chain')
            .take_all(max_rows=8, max_bytes=1 << 20))
    assert [row['id'] for row in result] == list(range(8))
    log, _ = assert_lifetimes(path, limit=2, minimum=2)
    assert {entry['stage'] for entry in log} == {'A', 'B', 'C'}
    assert len({entry['pid'] for entry in log}) == 1  # The intended fused Worker.


def test_scalar_group_one_progresses_while_public_consumer_is_slow(tmp_path):
    path = str(tmp_path / 'scalar-chain.jsonl')
    with execution(tmp_path / 'run', groups={'chain': 1}):
        dataset = data.range(8)
        for stage in ('A', 'B', 'C'):
            dataset = dataset.map(scalar(path, stage), concurrency_group='chain')
        rows = dataset.iter_rows()
        result = []
        try:
            for row in rows:
                result.append(row)
                time.sleep(.025)
        finally:
            rows.close()
    assert [row['id'] for row in result] == list(range(8))
    log, _ = assert_lifetimes(path, limit=1)
    assert {entry['stage'] for entry in log} == {'A', 'B', 'C'}


def test_cancel_keeps_real_thread_permit_until_exit_and_releases_resources(tmp_path, monkeypatch):
    from demiflow.execution.worker.execution_slots import _ExecutionSlots
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError

    path, release = str(tmp_path / 'thread.jsonl'), tmp_path / 'release'
    original = _ExecutionSlots.try_begin
    owners, references, failures = [], [], []
    def observe_begin(owner, occurrence):
        permit = original(owner, occurrence)
        if permit is not None and all(item is not owner for item in owners):
            owners.append(owner)
        return permit
    monkeypatch.setattr(_ExecutionSlots, 'try_begin', observe_begin)

    def blocking():
        with observed(path, 'real-thread'):
            deadline = time.monotonic() + 10
            while not release.exists():
                if time.monotonic() >= deadline:
                    raise TimeoutError('test did not release its real worker thread')
                time.sleep(.01)
    async def callback(row):
        await asyncio.to_thread(blocking)
        return row
    def execute():
        try:
            with execution(tmp_path / 'run', mode='thread', workers=3) as run:
                references.append(run.ref)
                data.range(2).map(callback, concurrency=1, node_concurrency=1).take_all(
                    max_rows=2, max_bytes=1 << 20)
        except BaseException as error:
            failures.append(error)
    driver = threading.Thread(target=execute, name='sdk-cancel-driver')
    driver.start()
    try:
        wait_until(lambda: owners and any(item['event'] == 'enter' for item in events(path)))
        RunContext.cancel(references[0])
        wait_until(lambda: all(not owner._open for owner in owners))
        assert sum(sum(owner._active.values()) for owner in owners) == 1
        assert not any(item['event'] == 'exit' for item in events(path))
        release.touch()
        driver.join(10)
        assert not driver.is_alive()
        wait_until(lambda: all(not any(owner._active.values()) for owner in owners))
    finally:
        release.touch()
        driver.join(12)
    assert not driver.is_alive() and len(failures) == 1
    assert isinstance(failures[0], RecoveryContractError) and 'cancellation requested' in str(failures[0])
    assert_lifetimes(path, limit=1)
    old = tuple(owners)
    # A cancelled run cannot admit another action. A subsequent run reuses the
    # original deployment/resource pool only after real cleanup has completed.
    with execution(tmp_path / 'next-run', mode='thread', workers=3):
        assert data.range(1).map(lambda row: row, node_concurrency=1).take_all(
            max_rows=1, max_bytes=1 << 20) == [{'id': 0}]
    assert all(not any(owner._active.values()) for owner in old)
