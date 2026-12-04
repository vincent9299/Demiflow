"""Optional asynchronous capture cannot make a valid ordinary SDK run fail."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import pytest

from demiflow import data
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.run_context import RunContext


def identity_row(row):
    return row


def too_wide_row(row):
    return {'payload': 'x' * 8192}


def observe_plan(monkeypatch):
    seen = []
    prepare = DataflowExecution.prepare
    def inspect(execution):
        result = prepare(execution)
        seen.append(execution._physical)
        return result
    monkeypatch.setattr(DataflowExecution, 'prepare', inspect)
    return seen


@pytest.mark.parametrize('rows', [2, 8])
def test_default_small_range_keeps_ordinary_execution_when_capture_proof_cannot_fit(tmp_path, monkeypatch, rows):
    plans = observe_plan(monkeypatch)
    with RunContext.start(tmp_path / 'run'), _local_execution(worker_mode='thread'):
        assert data.range(rows).take_all(max_rows=rows, max_bytes=65536) == [{'id': i} for i in range(rows)]
    assert plans and all(plan.checkpoint_storage_bytes is None for plan in plans)
    assert all(stage.resident_bytes <= plan.bounds.max_resident_bytes for plan in plans for stage in plan.stages)


def test_small_row_controlled_scalar_still_has_real_async_window(tmp_path, monkeypatch):
    from demiflow.execution.worker.checkpoint_budget import checkpoint_work_windows
    plans = observe_plan(monkeypatch)
    limits = dict(checkpoint_rows=2, max_scratch_bytes=64 * 1024**2,
                  max_state_bytes=1024**2, max_control_bytes=1024**2,
                  max_row_bytes=4096, max_batch_bytes=4096)
    graphs = []
    prepare = DataflowExecution.prepare
    def inspect(execution):
        result = prepare(execution)
        graphs.append(execution._graph)
        return result
    monkeypatch.setattr(DataflowExecution, 'prepare', inspect)
    with RunContext.start(tmp_path / 'run', limits=limits), _local_execution(workers=8, partitions=1, worker_mode='thread'):
        rows = data.range(8).map(identity_row, concurrency=1, node_concurrency=1).take_all(max_rows=8, max_bytes=65536)
    assert rows == [{'id': i} for i in range(8)]
    assert plans and all(plan.checkpoint_storage_bytes is not None for plan in plans)
    for graph, plan in zip(graphs, plans):
        windows = checkpoint_work_windows(graph, plan.stages, exchanges=plan.exchanges,
            splits=plan.splits, policy=plan.policy, bounds=plan.bounds)
        assert windows and all(value.admission_units == 4 for value in windows.values())


def test_optional_budget_fallback_does_not_weaken_actual_single_row_limit(tmp_path):
    limits = dict(max_row_bytes=4096, max_batch_bytes=4096)
    with pytest.raises(DataflowError) as failure:
        with RunContext.start(tmp_path / 'run', limits=limits), _local_execution(worker_mode='thread'):
            data.range(1).map(too_wide_row, concurrency=1, node_concurrency=1).take_all(max_rows=1, max_bytes=65536)
    assert failure.value.code == 'BUDGET_EXCEEDED'


def test_optional_capture_cohort_that_exceeds_memory_keeps_original_whole_plan(tmp_path, monkeypatch):
    from demiflow.execution.worker.checkpoint_budget import work_snapshot_bounds
    plans = observe_plan(monkeypatch)
    graphs = []
    prepare = DataflowExecution.prepare
    def inspect(execution):
        result = prepare(execution)
        graphs.append(execution._graph)
        return result
    monkeypatch.setattr(DataflowExecution, 'prepare', inspect)
    limits = dict(checkpoint_rows=2, max_scratch_bytes=64 * 1024**2,
                  max_state_bytes=1024**2, max_control_bytes=1024**2,
                  max_row_bytes=4096, max_batch_bytes=4096)
    with RunContext.start(tmp_path / 'run', limits=limits), _local_execution(
            workers=8, partitions=1, worker_mode='thread', memory_bytes=70 * 1024**2):
        rows = data.range(8).map(identity_row, concurrency=1, node_concurrency=1).take_all(max_rows=8, max_bytes=65536)
    assert rows == [{'id': i} for i in range(8)]
    for graph, plan in zip(graphs, plans):
        proof = work_snapshot_bounds(graph, plan.stages, exchanges=plan.exchanges,
            splits=plan.splits, policy=plan.policy, bounds=plan.bounds)
        assert proof and all(value.memory.additional_bytes < plan.bounds.max_resident_bytes for value in proof.values())
        assert sum(value.memory.additional_bytes for value in proof.values()) > plan.bounds.max_resident_bytes
        assert plan.checkpoint_storage_bytes is None
        by_id = {stage.stage_id: stage for stage in plan.stages}
        assert all(sum(by_id[stage].resident_bytes for stage in group) <= plan.bounds.max_resident_bytes
                   for group in plan.residency.simultaneous_groups)
