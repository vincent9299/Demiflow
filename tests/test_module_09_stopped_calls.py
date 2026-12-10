"""Satisfied output must wait for real invocation exit, including close failure."""
import threading
import time
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.kernels.concurrent_calls import ConcurrentCalls, invoke_callback
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from test_execution_slots_runtime import slots, calls, row, OCCURRENCE, wait_until


@pytest.mark.parametrize('controlled', [False, True])
def test_stopped_generator_keeps_original_input_until_physical_exit(controlled):
    owner, _ = slots()
    queue = calls(owner) if controlled else ConcurrentCalls(1, check_stop=lambda: None,
        byte_limit=1024, output_reserve=256)
    entered, proceed, closed = threading.Event(), threading.Event(), threading.Event()
    def generator(_):
        try:
            entered.set()
            assert proceed.wait(2)
            yield row(1)
        finally:
            closed.set()
    def compute(slot):
        yield from invoke_callback(generator, None)
    original = row(0)
    try:
        assert list(queue.submit(compute, scope=lambda _: 'd' * 64, input=original)) == []
        assert entered.wait(2)
        metadata = queue.jobs[0][3]
        before = queue.bytes_in_flight
        assert not queue.stop_output()
        assert queue.pending and metadata['input'] is original and queue.bytes_in_flight == before
        assert not closed.is_set()
        if controlled:
            assert not owner.callbacks_idle(OCCURRENCE)
        proceed.set()
        wait_until(queue.stop_output)
        assert closed.is_set() and not queue.pending and not metadata and queue.bytes_in_flight == 0
        if controlled:
            assert owner.callbacks_idle(OCCURRENCE)
        assert queue.stop_output()
    finally:
        proceed.set()
        queue.close(timeout=2)


def test_stopped_generator_close_failure_prevents_original_node_completion():
    owner, _ = slots()
    queue = calls(owner)
    entered, proceed = threading.Event(), threading.Event()
    primary = RuntimeError('original generator cleanup failed')
    def generator(_):
        try:
            entered.set()
            assert proceed.wait(2)
            yield row(1)
        finally:
            raise primary
    def compute(slot):
        yield from invoke_callback(generator, None)
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner.partition = 'p'
    runner._stopping_nodes = {OCCURRENCE}
    runner.e = NS(_kernels={(OCCURRENCE, 'p'): NS(_calls=queue)})
    runner._close_inputs = lambda _: pytest.fail('physical stop failed before input-close retry')
    runner._finish_node = lambda _: pytest.fail('failed actual invocation cannot finish a node')
    try:
        list(queue.submit(compute, scope=lambda _: 'd' * 64, input=row(0)))
        assert entered.wait(2)
        assert runner._advance_stopped_nodes(max_records=1, deadline=time.monotonic()+1) == 0
        proceed.set()
        wait_until(lambda: bool(queue._stop_errors))
        with pytest.raises(RuntimeError) as error:
            runner._advance_stopped_nodes(max_records=1, deadline=time.monotonic()+1)
        assert error.value is primary
        assert runner._stopping_nodes == {OCCURRENCE}
    finally:
        proceed.set()
        queue.close(timeout=2)


@pytest.mark.parametrize('reason', ['terminal_satisfied', 'action_failed', 'model deployment failed'])
@pytest.mark.parametrize('controlled', [False, True])
def test_stopped_call_distinguishes_terminal_cancellation_from_service_failure(reason, controlled):
    from demiflow.execution.contracts.control_errors import ServiceStopped
    owner, _ = slots()
    queue = calls(owner) if controlled else ConcurrentCalls(1, check_stop=lambda: None,
        byte_limit=1024, output_reserve=256)
    entered, proceed = threading.Event(), threading.Event()
    error = ServiceStopped(reason)
    def compute(slot):
        entered.set()
        assert proceed.wait(2)
        raise error
        yield  # Original callback iterator raises after the directed stop.
    try:
        list(queue.submit(compute, scope=lambda _: 'd' * 64, input=row(0)))
        assert entered.wait(2)
        assert not queue.stop_output() and queue.pending
        proceed.set()
        if reason == 'terminal_satisfied':
            wait_until(queue.stop_output)
            assert not queue.pending and not queue._stop_errors
        else:
            wait_until(lambda: bool(queue._stop_errors))
            with pytest.raises(ServiceStopped) as observed:
                queue.stop_output()
            assert observed.value is error
    finally:
        proceed.set()
        queue.close(timeout=2)


def test_actual_limit_closes_unbounded_generator_before_node_finished(tmp_path, monkeypatch):
    from itertools import count
    from demiflow import data
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.pipeline.execution_config import ExecutionConfig
    path = str(tmp_path / 'generator-closed')
    def expand(record):
        try:
            for number in count():
                yield {'id': number}
        finally:
            from pathlib import Path
            Path(path).write_text('closed')
    original, finished = WorkerGraphRunner._finish_node, []
    def finish(value, occurrence):
        original(value, occurrence)
        kernel = value.e._kernels.get((occurrence, value.partition))
        if occurrence in value._finished and kernel is not None:
            assert not kernel.pending_calls
            finished.append(occurrence)
    monkeypatch.setattr(WorkerGraphRunner, '_finish_node', finish)
    with RunContext.start(tmp_path / 'run',
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread',
                memory_bytes=256*1024**2, node_groups={'chain': 2}),
            limits={'timeout_s': 10, 'checkpoint_rows': 1000,
                    'max_row_bytes': 4096, 'max_batch_bytes': 4096,
                    # Eight small outputs fit the original memory/storage grants.
                    # The generator still must stop by demand before this cap.
                    'max_output_rows': 8,
                    'max_state_bytes': 1024**2, 'max_control_bytes': 8*1024**2,
                    'max_scratch_bytes': 64*1024**2}):
        assert data.range(1).flat_map(expand, concurrency_group='chain').limit(2).take_all(
            max_rows=3, max_bytes=65536) == [{'id': 0}, {'id': 1}]
    from pathlib import Path
    assert Path(path).read_text() == 'closed' and finished


def test_stopped_unstarted_restore_never_reopens_original_callback():
    owner, _ = slots()
    queue = calls(owner)
    image = [{'slot': 0, 'input': row(0), 'scope': 'd' * 64, 'emitted': 0}]
    try:
        queue.restore(image, slots=[], compute=lambda *a: pytest.fail('stopped restore executed'), defer=True)
        assert queue.pending
        assert queue.stop_output()
        assert not queue.pending and queue.snapshot() == [] and list(queue.slots) == [0]
    finally:
        queue.close(timeout=2)


def test_failed_original_eof_cannot_publish_node_finished():
    from test_module_09_output_progress import runner
    value = runner()
    value._finished = set()
    value._work_binding = None
    value.partition = 'p'
    value.e._node_specs['producer'] = NS(kernel=NS(configuration={'graph_observe': True}))
    value._metrics_payload = lambda occ: {'rows_output': value._metrics[occ]['rows_output']}
    value._flush_metrics = lambda: None
    value._send = lambda *args: pytest.fail('failed EOF published node_finished')
    primary = RuntimeError('original EOF refused')
    def eof(*args):
        raise primary
    value._edge_eoi = eof
    with pytest.raises(RuntimeError) as error:
        value._finish_node('producer')
    assert error.value is primary and not value._finished


def test_stopped_async_call_keeps_owned_thread_until_its_actual_exit():
    import asyncio
    from demiflow.execution.kernels.async_instance import AsyncInstance
    owner, _ = slots()
    queue = calls(owner)
    entered, proceed = threading.Event(), threading.Event()
    def child():
        entered.set()
        assert proceed.wait(3)
    async def callback(value):
        asyncio.create_task(asyncio.to_thread(child))
        return value
    instance = AsyncInstance(callback, NS(bounds=NS(timeout_ms=2000), check_stop=lambda: None))
    def compute(slot):
        yield invoke_callback(instance, row(1))
    original = row(0)
    try:
        list(queue.submit(compute, scope=lambda _: 'e' * 64, input=original))
        assert entered.wait(2)
        assert not queue.stop_output()
        assert not owner.callbacks_idle(OCCURRENCE)
        assert queue.jobs[0][3]['input'] is original
        proceed.set()
        wait_until(queue.stop_output)
        assert owner.callbacks_idle(OCCURRENCE) and not queue.pending
    finally:
        proceed.set()
        queue.close(timeout=2)
        instance.close()
