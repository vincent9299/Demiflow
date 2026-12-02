"""Check actual whole-work admission against the ACK from an interrupted run."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution

import pytest

from demiflow import data
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.run_context import RunContext


def test_parked_work_can_resume_only_in_its_selected_successor_phase(tmp_path, monkeypatch):
    from test_runtime_v3_public_budgets import _require_separate_stages

    class Interrupted(Exception):
        pass

    _require_separate_stages(monkeypatch)
    original_retire = DataflowExecution._retire_phase
    original_prepare = DataflowExecution._prepare_launch
    anchor = []
    selected = []
    excluded = []
    expected = [{'n': n} for n in range(8)]
    limits = {'memory_bytes': 2 << 20, 'max_batch_bytes': 16 << 10, 'max_row_bytes': 8 << 10,
              'checkpoint_rows': 2, 'checkpoint_interval_ms': 60000, 'timeout_s': 60}
    provider = {'workers': 1, 'worker_mode': 'thread'}

    def pipeline():
        return data.from_items(expected).take_all(max_rows=32, max_bytes=32 << 10)

    def stop_in_parked_transition(execution, image):
        previous_work = [entry for entry in image.contributions
                         if entry.cut_id != image.cut.cut_id and entry.completion_ref is None]
        if previous_work:
            anchor.append(image)
            raise Interrupted()
        return original_retire(execution, image)

    def observe_prepare(execution, lease, stage, *, deadline_ms):
        image = execution._restore_image
        partition, = lease.partition_ids
        work_id = compute_whole_work_id(execution._action.action_id,
            execution._physical.plan_revision, stage.stage_id, partition)
        contribution = execution._recovery_contribution(stage, partition)
        if image is not None:
            role = ('new' if contribution is None else
                    'active' if work_id in image.resume_work_ids else 'parked')
            selected.append((image.commit_id, work_id, role))
            active = set(execution._durable_residency.partition_groups[execution._durable_residency.active_index])
            for other_stage in execution._physical.stages:
                for other_partition in other_stage.partitions:
                    if other_partition in active:
                        continue
                    other = compute_whole_work_id(execution._action.action_id,
                        execution._physical.plan_revision, other_stage.stage_id, other_partition)
                    if any(entry.work_id == other and entry.completion_ref is None for entry in image.contributions):
                        with pytest.raises(DataflowError, match='selected execution phase'):
                            execution._recovery_contribution(other_stage, other_partition)
                        excluded.append((image.commit_id, other))
        lease = original_prepare(execution, lease, stage, deadline_ms=deadline_ms)
        assignment = execution._endpoints[lease.allocation_id]._assignment
        assert assignment.restore_refs == (() if contribution is None else contribution.buffers)
        return lease

    with pytest.raises(Interrupted), RunContext.start(tmp_path / 'run', limits=limits) as run, \
            _local_execution(**provider):
        ref = run.ref
        with monkeypatch.context() as patch:
            patch.setattr(DataflowExecution, '_retire_phase', stop_in_parked_transition)
            patch.setattr(DataflowExecution, '_prepare_launch', observe_prepare)
            pipeline()
    assert any(role == 'new' for _, _, role in selected)
    selected.clear()
    excluded.clear()

    with RunContext.resume(ref) as run, _local_execution(**provider):
        before = run.journal.execution_commits('action-1')
        with monkeypatch.context() as patch:
            patch.setattr(DataflowExecution, '_prepare_launch', observe_prepare)
            assert pipeline() == expected
        after = run.journal.execution_commits('action-1')
        assert after[:len(before)] == before
        assert all(item['status'] == 'acked' for item in after)
        assert any(role == 'parked' for _, _, role in selected)
        assert any(commit_id == anchor[0].commit_id for commit_id, _ in excluded)
