"""Ordinary whole proofs must not consume the optional local block window."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
from dataclasses import replace

import pytest

from demiflow import data
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.pipeline.run_context import RunContext
from test_checkpoint_expansion_sdk import assert_released
from test_whole_work_sdk_recovery import InterruptedAfterAcknowledgement


def join_rows():
    return data.from_items([{'k': 0, 'i': index} for index in range(100)]).join(
        data.from_items([{'k': 0, 'j': index} for index in range(10)]), on='k')


@pytest.mark.parametrize('checkpoint_at', [1, 5])
def test_ordinary_join_nonfinal_whole_ack_cold_restore_keeps_64_event_limit(tmp_path, monkeypatch, checkpoint_at):
    from demiflow.execution.scheduler import native_limits
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    original_policy = native_limits.resolve_runtime_policy
    def bounded(*args, **kwargs):
        policy, bounds = original_policy(*args, **kwargs)
        return replace(policy, fusion=False), replace(bounds, max_pending_events=64)
    monkeypatch.setattr(native_limits, 'resolve_runtime_policy', bounded)
    event, finish, observe_block = (DataflowExecution._handle_event,
        DataflowExecution._finish_publication, WorkerGraphRunner._remember_checkpoint_block)
    observed, acknowledged = [], []
    def inspect_block(runner, payload, *, output):
        observe_block(runner, payload, output=output)
        assert runner.e._physical.checkpoint_storage_bytes is None
        assert not runner._checkpoint_exact
        assert not runner._checkpoint_input_blocks and not runner._checkpoint_output_blocks
    def observed_event(execution, message):
        result = event(execution, message)
        if message.kind == 'terminal':
            observed.append(message)
            if len(observed) == checkpoint_at:
                execution.request_checkpoint()
        return result
    def interrupted(execution, image):
        if observed and not image.cut.final:
            assert 0 < execution._publication(image)['manifest']['total_rows'] < 1000
            assert execution._bounds.max_pending_events == 64
            assert execution._physical.checkpoint_storage_bytes is None
            assert all(item.local_boundary_ref is None for item in image.contributions)
            acknowledged.append(image)
            raise InterruptedAfterAcknowledgement()
        return finish(execution, image)
    # thread mode exposes the actual original table without substituting an
    # executor; the adjacent unchanged 1000-row test covers process transport.
    limits = dict(checkpoint_rows=2048, max_row_bytes=64 * 1024, max_batch_bytes=256 * 1024,
                  checkpoint_interval_ms=60000, timeout_s=60)
    with pytest.raises(InterruptedAfterAcknowledgement):
        with RunContext.start(tmp_path / 'run', limits=limits) as run, _local_execution(
                workers=4, worker_mode='thread'):
            reference = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(DataflowExecution, '_handle_event', observed_event)
                patch.setattr(DataflowExecution, '_finish_publication', interrupted)
                patch.setattr(WorkerGraphRunner, '_remember_checkpoint_block', inspect_block)
                join_rows().take_all(max_rows=1000, max_bytes=1024**3)
    assert len(acknowledged) == 1
    with RunContext.resume(reference) as run, _local_execution(workers=4, worker_mode='thread'):
        prior = run.journal.execution_commits('action-1')
        rows = join_rows().take_all(max_rows=1000, max_bytes=1024**3)
        assert sorted((row['i'], row['j']) for row in rows) == [(i, j) for i in range(100) for j in range(10)]
        assert run.journal.execution_commits('action-1')[:len(prior)] == prior
        assert_released(run)
