"""The original generator invocation and full output vector survive real cuts."""
import time
import threading

import pytest

from demiflow import data
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.pipeline.run_context import RunContext
from test_checkpoint_automatic_capture import LIMITS
from test_checkpoint_window_sdk import separated
from test_whole_work_sdk_recovery import InterruptedAfterAcknowledgement


EXPANSION_LIMITS = {**LIMITS, 'max_row_bytes': 512, 'max_output_rows': 24}


def expand(row):
    # Empty and multiple results share one original input membership. A real
    # iterator remains live across yields; none is a checkpoint safe point.
    for index in range(row['id'] % 3):
        time.sleep(.01)
        yield {'id': row['id'], 'child': index}


def pipeline():
    return data.range(16).flat_map(expand)


EXPECTED = [{'id': row, 'child': child} for row in range(16) for child in range(row % 3)]


@pytest.mark.parametrize('worker_mode,durability', [('thread', 'ephemeral'), ('process', 'durable')])
def test_whole_generator_cold_resume_preserves_empty_and_multiple_outputs(tmp_path, monkeypatch, worker_mode, durability):
    separated(monkeypatch, durability)
    finish, acknowledged = DataflowExecution._finish_publication, []
    def interrupt(execution, image):
        if any(value.local_boundary_ref is not None for value in image.contributions):
            assert not image.cut.final
            acknowledged.append(image)
            raise InterruptedAfterAcknowledgement()
        return finish(execution, image)
    with pytest.raises(InterruptedAfterAcknowledgement):
        with RunContext.start(tmp_path / 'run', limits=EXPANSION_LIMITS) as run, data.local_execution(
                workers=4, partitions=1, worker_mode=worker_mode):
            ref = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(DataflowExecution, '_finish_publication', interrupt)
                pipeline().take_all(max_rows=24, max_bytes=65536)
    assert len(acknowledged) == 1
    with RunContext.resume(ref) as run, data.local_execution(workers=4, partitions=1, worker_mode=worker_mode):
        before = run.journal.execution_commits('action-1')
        result = pipeline().take_all(max_rows=24, max_bytes=65536)
        assert result == EXPECTED
        after = run.journal.execution_commits('action-1')
        assert after[:len(before)] == before
        assert len(after) >= 3
        assert_released(run)


def assert_released(run):
    with run.journal._connection() as db:
        allocations = db.execute('SELECT cleanup FROM resource_allocations').fetchall()
        scopes = db.execute('SELECT state FROM resource_scopes').fetchall()
    assert allocations and all(value == 'CONFIRMED' for value, in allocations)
    assert scopes and all(value == 'CLOSED' for value, in scopes)


@pytest.mark.parametrize('worker_mode', ['thread', 'process'])
def test_expansion_early_close_releases_original_readers_before_producers(tmp_path, monkeypatch, worker_mode):
    separated(monkeypatch, 'ephemeral')
    with RunContext.start(tmp_path / 'run', limits=EXPANSION_LIMITS) as run, data.local_execution(
            workers=4, partitions=1, worker_mode=worker_mode):
        rows = iter(pipeline().iter_rows())
        assert next(rows) == EXPECTED[0]
        rows.close()
        assert_released(run)


def test_complete_generator_progresses_beside_original_slow_save(tmp_path, monkeypatch):
    from demiflow.execution.storage.objects import RunArtifactStore
    from demiflow.execution.storage.staging import CheckpointArtifactPort
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    separated(monkeypatch, 'ephemeral')
    entered, unblock, returned = threading.Event(), threading.Event(), threading.Event()
    put, handle, init = RunArtifactStore.put, DataflowExecution._handle_event, WorkerGraphRunner.__init__
    runners, after, pressure = [], [], []
    def initialize(runner, *args, **kwargs):
        init(runner, *args, **kwargs)
        assert runner._checkpoint_window is not None
        runners.append(runner)
    def save(store, chunks, **kwargs):
        if isinstance(store._journal, CheckpointArtifactPort) and not entered.is_set():
            entered.set()
            assert unblock.wait(4), 'original whole invocation did not progress while saving'
            result = put(store, chunks, **kwargs)
            returned.set()
            return result
        return put(store, chunks, **kwargs)
    def observe(execution, event):
        result = handle(execution, event)
        if entered.is_set() and not returned.is_set():
            if event.kind == 'terminal':
                after.append(event.payload['block']['row_count'])
            if event.kind == 'checkpoint_pressure':
                pressure.append(event.work_id)
            if after and pressure:
                for runner in runners:
                    window = runner._checkpoint_window
                    with window._lock:
                        assert window._next - window._confirmed <= window.spec.admission_units
                unblock.set()
        return result
    monkeypatch.setattr(WorkerGraphRunner, '__init__', initialize)
    monkeypatch.setattr(RunArtifactStore, 'put', save)
    monkeypatch.setattr(DataflowExecution, '_handle_event', observe)
    try:
        with RunContext.start(tmp_path / 'run', limits=EXPANSION_LIMITS), data.local_execution(
                workers=4, partitions=1, worker_mode='thread'):
            assert pipeline().take_all(max_rows=24, max_bytes=65536) == EXPECTED
        assert entered.is_set() and returned.is_set() and after and pressure
    finally:
        unblock.set()
