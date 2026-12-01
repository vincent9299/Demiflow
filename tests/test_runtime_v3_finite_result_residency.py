"""A finite result exceeds a parked delivery window without exceeding memory."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import pytest

from demiflow import data
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.pipeline.run_context import RunContext


def joined():
    return data.from_items([{'k': i, 'left': i} for i in range(30)]).join(
        data.from_items([{'k': i, 'right': j} for i in range(30) for j in range(2)]), on='k')


def test_finite_result_keeps_original_small_budget_and_resumes_original_seal(tmp_path, monkeypatch):
    from dataclasses import replace
    from demiflow.execution.executors import dataflow_api
    from demiflow.execution.scheduler import native_limits as action_limits
    original_policy = action_limits.resolve_runtime_policy
    def separate_finite_phases(*args, **kwargs):
        policy, bounds = original_policy(*args, **kwargs)
        return replace(policy, fusion=False), bounds
    # This counterexample interrupts the seal between join and terminal. Pin
    # separate operators and the original windows; adaptive defaults may put
    # both in the same live phase and remove this retirement boundary.
    monkeypatch.setattr(action_limits, 'resolve_runtime_policy', separate_finite_phases)
    limits = {'max_row_bytes': 16 * 1024, 'max_batch_bytes': 16 * 1024,
              'max_state_bytes': 16 * 1024}
    class Interrupted(Exception):
        pass
    retire = DataflowExecution._retire_phase
    sealed = []
    def interrupt(execution, image):
        node = next(n for n in execution._graph.nodes if n.kernel.kind == 'join')
        stage = next(s for s in execution._physical.stages if node.occurrence_id in s.occurrences)
        if stage.stage_id in execution._phases[execution._phase_index]:
            outputs = [edge for edge in execution._physical.exchanges
                       if set(edge.producer_partitions) & set(stage.partitions)]
            assert outputs and all(edge.mode == 'finite_sealed' for edge in outputs)
            assert all(edge.channel_id in execution._exchange.finite_seals for edge in outputs)
            assert execution._bounds.max_resident_bytes == 128 * 1024
            assert execution._bounds.max_state_bytes == 16 * 1024
            sealed.append(execution._physical.plan_id)
            raise Interrupted()
        return retire(execution, image)
    with pytest.raises(Interrupted), RunContext.start(tmp_path/'run', limits=limits) as run:
        ref = run.ref
        with _local_execution(workers=2, memory_bytes=128 * 1024), monkeypatch.context() as patch:
            patch.setattr(DataflowExecution, '_retire_phase', interrupt)
            joined().take_all(max_rows=1_000_000, max_bytes=1024**3)
    assert len(sealed) == 1
    with RunContext.resume(ref) as run, _local_execution(workers=2, memory_bytes=128 * 1024):
        before = run.journal.execution_commits('action-1')
        rows = joined().take_all(max_rows=1_000_000, max_bytes=1024**3)
        assert sorted((row['k'], row['left'], row['right']) for row in rows) == [
            (i, i, j) for i in range(30) for j in range(2)]
        after = run.journal.execution_commits('action-1')
        assert after[:len(before)] == before
        assert all(commit['status'] == 'acked' for commit in after)
