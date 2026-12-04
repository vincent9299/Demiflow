"""Real separate Worker stages enforce a sealed window beside actual saves."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
from dataclasses import replace
import threading
import time

import pytest

from demiflow import data
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from test_checkpoint_automatic_capture import LIMITS
from test_whole_work_sdk_recovery import InterruptedAfterAcknowledgement


def slow_identity(row):
    time.sleep(.02)
    return row


def pipeline():
    return data.range(16).map(slow_identity, concurrency=1, node_concurrency=1)


def separated(monkeypatch, durability):
    from demiflow.execution.scheduler import native_limits
    resolve = native_limits.resolve_runtime_policy
    def policy(*args, **kwargs):
        original, bounds = resolve(*args, **kwargs)
        return replace(original, fusion=False, durability=durability), bounds
    monkeypatch.setattr(native_limits, 'resolve_runtime_policy', policy)


@pytest.mark.parametrize('durability', ['ephemeral', 'durable'])
def test_separate_real_workers_progress_during_save_then_stop_at_original_window(tmp_path, monkeypatch, durability):
    from demiflow.execution.storage.objects import RunArtifactStore
    from demiflow.execution.storage.staging import CheckpointArtifactPort
    separated(monkeypatch, durability)
    entered, unblock, returned = threading.Event(), threading.Event(), threading.Event()
    put, handle, init = RunArtifactStore.put, DataflowExecution._handle_event, WorkerGraphRunner.__init__
    runners, events, after = [], [], []
    finish = DataflowExecution._finish_publication
    final_consumption = []
    def initialize(runner, *args, **kwargs):
        init(runner, *args, **kwargs)
        assert runner._checkpoint_window is not None
        assert runner._checkpoint_window.spec.admission_units == 4
        runners.append(runner)
    def slow_save(store, chunks, **kwargs):
        if isinstance(store._journal, CheckpointArtifactPort) and not entered.is_set():
            entered.set()
            assert unblock.wait(5), 'No actual downstream progress while the original saver was blocked'
            value = put(store, chunks, **kwargs)
            returned.set()
            return value
        return put(store, chunks, **kwargs)
    def observe(execution, event):
        value = handle(execution, event)
        events.append(event.kind)
        if event.kind == 'terminal' and entered.is_set() and not returned.is_set():
            after.append(event.payload['block']['row_count'])
        if entered.is_set() and sum(after) >= 2 and 'checkpoint_pressure' in events:
            for runner in runners:
                window = runner._checkpoint_window
                with window._lock:
                    assert window._next - window._confirmed <= window.spec.admission_units
            unblock.set()
        return value
    def finished(execution, image):
        if image.cut.final:
            final_consumption.append(execution._exchange.snapshot_acks()[1])
        return finish(execution, image)
    monkeypatch.setattr(WorkerGraphRunner, '__init__', initialize)
    monkeypatch.setattr(RunArtifactStore, 'put', slow_save)
    monkeypatch.setattr(DataflowExecution, '_handle_event', observe)
    monkeypatch.setattr(DataflowExecution, '_finish_publication', finished)
    try:
        with RunContext.start(tmp_path / 'run', limits=LIMITS), _local_execution(
                workers=4, partitions=1, worker_mode='thread'):
            assert pipeline().take_all(max_rows=16, max_bytes=65536) == [{'id': i} for i in range(16)]
        assert len(runners) >= 2 and entered.is_set() and returned.is_set()
        assert sum(after) >= 2 and 'checkpoint_pressure' in events
        assert events.count('checkpoint_captured') == events.count('checkpoint_saved')
        assert events.count('checkpoint_saved') == events.count('checkpoint_released')
        assert final_consumption and all(rows == 16 for rows in final_consumption[-1].values())
    except BaseException as error:
        error.add_note('Original events: ' + repr(events))
        raise
    finally:
        unblock.set()


@pytest.mark.parametrize('durability', ['ephemeral', 'durable'])
@pytest.mark.parametrize('worker_mode,ack_index', [('thread', 1), ('thread', 2), ('process', 1)])
def test_separate_real_workers_cold_resume_original_boundary_without_duplicate_rows(
        tmp_path, monkeypatch, durability, worker_mode, ack_index):
    separated(monkeypatch, durability)
    finish, acknowledged, observed = DataflowExecution._finish_publication, [], []
    def interrupt(execution, image):
        if any(value.local_boundary_ref is not None for value in image.contributions):
            assert not image.cut.final
            observed.append(image)
            if len(observed) == ack_index:
                acknowledged.append(image)
                raise InterruptedAfterAcknowledgement()
        return finish(execution, image)
    with pytest.raises(InterruptedAfterAcknowledgement):
        with RunContext.start(tmp_path / 'run', limits=LIMITS) as run, _local_execution(
                workers=4, partitions=1, worker_mode=worker_mode):
            ref = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(DataflowExecution, '_finish_publication', interrupt)
                pipeline().take_all(max_rows=16, max_bytes=65536)
    assert len(acknowledged) == 1
    with RunContext.resume(ref) as run, _local_execution(workers=4, partitions=1, worker_mode=worker_mode):
        before = run.journal.execution_commits('action-1')
        assert pipeline().take_all(max_rows=16, max_bytes=65536) == [{'id': i} for i in range(16)]
        assert run.journal.execution_commits('action-1')[:len(before)] == before
