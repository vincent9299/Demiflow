"""Public finite producer/consumer cuts use one original coordinator and seal."""
from dataclasses import replace

import pytest

from demiflow import data
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.pipeline.run_context import RunContext
from test_checkpoint_automatic_capture import LIMITS
from test_whole_work_sdk_recovery import InterruptedAfterAcknowledgement


def separated(monkeypatch):
    from demiflow.execution.scheduler import native_limits
    resolve = native_limits.resolve_runtime_policy
    def policy(*args, **kwargs):
        value, bounds = resolve(*args, **kwargs)
        return replace(value, fusion=False), bounds
    monkeypatch.setattr(native_limits, 'resolve_runtime_policy', policy)


def pipeline():
    return data.range(16).repartition(1)


def test_finite_producer_ordinary_partial_cut_restores_original_spool(tmp_path, monkeypatch):
    separated(monkeypatch)
    finish, interrupted = DataflowExecution._finish_publication, []
    def observe(execution, image):
        source = [cursor for item in image.contributions for cursor in item.sources]
        if any(0 < cursor.next_sequence < 16 for cursor in source):
            assert not image.cut.final
            assert all(item.local_boundary_ref is None for item in image.contributions)
            assert not execution._local_checkpoint_ready()
            assert all(spec.mode == 'finite_sealed' for spec in execution._physical.exchanges)
            interrupted.append(image)
            raise InterruptedAfterAcknowledgement()
        return finish(execution, image)
    with pytest.raises(InterruptedAfterAcknowledgement):
        with RunContext.start(tmp_path / 'run', limits=LIMITS) as run, data.local_execution(
                workers=1, partitions=1, worker_mode='thread'):
            ref = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(DataflowExecution, '_finish_publication', observe)
                pipeline().take_all(max_rows=16, max_bytes=65536)
    assert len(interrupted) == 1
    with RunContext.resume(ref) as run, data.local_execution(workers=1, partitions=1, worker_mode='thread'):
        before = run.journal.execution_commits('action-1')
        assert pipeline().take_all(max_rows=16, max_bytes=65536) == [{'id': i} for i in range(16)]
        assert run.journal.execution_commits('action-1')[:len(before)] == before
