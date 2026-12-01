"""Original logical partitions capture independently and recover exact members."""
import threading
import time

import pytest

from demiflow import data
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
from test_checkpoint_automatic_capture import LIMITS as BASE_LIMITS
LIMITS = {**BASE_LIMITS, 'max_row_bytes': 512}
from test_checkpoint_window_sdk import separated, slow_identity
from test_whole_work_sdk_recovery import InterruptedAfterAcknowledgement


def pipeline():
    return data.range(32).select_columns(['id']).map(slow_identity, concurrency=1, node_concurrency=1)


@pytest.mark.parametrize('worker_mode,durability', [('thread', 'ephemeral'), ('process', 'durable')])
def test_two_partition_original_streams_survive_second_ack_cold_resume(tmp_path, monkeypatch,
                                                                     worker_mode, durability):
    separated(monkeypatch, durability)
    finish = DataflowExecution._finish_publication
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.contracts.dataflow import thaw_json
    import json
    prove = DataflowCheckpointCoordinator._prove_local_candidate
    def capture_failure(coordinator, pending):
        try:
            return prove(coordinator, pending)
        except BaseException:
            (tmp_path / 'boundary_failure.json').write_text(json.dumps(
                {key: thaw_json(value) for key, value in pending.local_boundaries.items()}, indent=2))
            raise
    monkeypatch.setattr(DataflowCheckpointCoordinator, '_prove_local_candidate', capture_failure)
    acknowledged = []
    def interrupt(execution, image):
        if any(value.local_boundary_ref is not None for value in image.contributions):
            assert not image.cut.final
            assert execution._physical.checkpoint_storage_bytes
            assert sum(len(stage.partitions) > 1 for stage in execution._physical.stages) >= 2
            acknowledged.append(image)
            if len(acknowledged) == 2:
                raise InterruptedAfterAcknowledgement()
        return finish(execution, image)
    with pytest.raises(InterruptedAfterAcknowledgement):
        with RunContext.start(tmp_path / 'run', limits=LIMITS, execution=ExecutionConfig(
                workers=8, partitions=2, worker_mode=worker_mode)) as run:
            ref = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(DataflowExecution, '_finish_publication', interrupt)
                pipeline().take_all(max_rows=32, max_bytes=65536)
    assert len(acknowledged) == 2
    with RunContext.resume(ref, execution=ExecutionConfig(
            workers=8, partitions=2, worker_mode=worker_mode)) as run:
        before = run.journal.execution_commits('action-1')
        rows = pipeline().take_all(max_rows=32, max_bytes=65536)
        assert sorted(row['id'] for row in rows) == list(range(32))
        assert run.journal.execution_commits('action-1')[:len(before)] == before


def test_independent_partition_captures_while_peer_waits_for_real_safe_point(tmp_path, monkeypatch):
    separated(monkeypatch, 'ephemeral')
    delayed, progressed = threading.Event(), threading.Event()
    capture = DataflowWorkerExecutor._capture_checkpoint_at_boundary
    def wait_for_peer(executor, runner):
        node = next(iter(executor._node_specs.values()))
        accepted = executor._checkpoint_command
        if node.kernel.kind == 'SelectColumnsOp' and accepted is not None and not progressed.is_set():
            if runner.partition.endswith('-p0'):
                delayed.set()
                return False  # This original work has not reached its safe point yet.
            if not delayed.is_set():
                return False
            value = capture(executor, runner)
            if value:
                progressed.set()
            return value
        return capture(executor, runner)
    monkeypatch.setattr(DataflowWorkerExecutor, '_capture_checkpoint_at_boundary', wait_for_peer)
    with RunContext.start(tmp_path / 'run', limits=LIMITS, execution=ExecutionConfig(
            workers=8, partitions=2, worker_mode='thread')):
        rows = pipeline().take_all(max_rows=32, max_bytes=65536)
        assert sorted(row['id'] for row in rows) == list(range(32))
    assert delayed.is_set() and progressed.is_set()


def test_parked_original_cohort_uses_bounded_whole_cut_and_cold_resume(tmp_path, monkeypatch):
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    separated(monkeypatch, 'durable')
    initialize, finish = WorkerGraphRunner.__init__, DataflowExecution._finish_publication
    runners, interrupted = [], []
    def graph():
        return data.range(8).select_columns(['id']).map(slow_identity, concurrency=1, node_concurrency=1)
    def initialized(runner, *args, **kwargs):
        initialize(runner, *args, **kwargs)
        assert runner.e.assignment.schema == 'demiflow.dataflow_assignment.v8'
        assert runner.e.assignment.capture_cohort == ()
        assert runner._checkpoint_window is None
        assert not runner._checkpoint_exact
        runners.append(runner)
    def original_cut(execution, image):
        assert execution._physical.checkpoint_storage_bytes
        assert execution._durable_residency is not None
        assert not execution._local_checkpoint_ready()
        assert all(value.local_boundary_ref is None for value in image.contributions)
        for runner in runners:
            assert len(runner._credits) <= runner._credit_limit <= 64
            assert not runner._checkpoint_input_blocks and not runner._checkpoint_output_blocks
        if not image.cut.final and not interrupted:
            interrupted.append(image)
            raise InterruptedAfterAcknowledgement()
        return finish(execution, image)
    monkeypatch.setattr(WorkerGraphRunner, '__init__', initialized)
    with pytest.raises(InterruptedAfterAcknowledgement):
        with RunContext.start(tmp_path / 'run', limits=LIMITS, execution=ExecutionConfig(
                workers=2, partitions=2, worker_mode='thread')) as run:
            ref = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(DataflowExecution, '_finish_publication', original_cut)
                graph().take_all(max_rows=8, max_bytes=65536)
    assert interrupted
    with RunContext.resume(ref, execution=ExecutionConfig(workers=2, partitions=2, worker_mode='thread')) as run:
        before = run.journal.execution_commits('action-1')
        with monkeypatch.context() as patch:
            patch.setattr(DataflowExecution, '_finish_publication', original_cut)
            rows = graph().take_all(max_rows=8, max_bytes=65536)
        assert sorted(row['id'] for row in rows) == list(range(8))
        assert run.journal.execution_commits('action-1')[:len(before)] == before
