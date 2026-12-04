"""Full concurrent completion peaks use the original C, carrier and owner facts."""
from dataclasses import replace
import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.hosts.configuration import control_carrier_requirements
from demiflow.execution.scheduler.driver_control import control_budget_layout
from demiflow.execution.scheduler.dataflow_publication_budget import PublicationReservation
from demiflow.execution.compiler_support.capabilities import driver_control_retained_bound
from demiflow.planning.dataflow_place import (
    completion_control_layout, completion_peak_bytes, validate_whole_completion_bounds, _whole_completion_proofs)
from test_module_04_finite_residency import whole
from demiflow.planning.dataflow_control import _limited_candidate


def test_original_total_control_fits_the_complete_concurrent_lane():
    graph, _, original, hosts, domains = whole()
    physical = _limited_candidate(graph, original, workers=2, replica_limit=1, hosts=hosts, source_domains=domains)
    original_bounds = original.bounds
    execution = ExecutionConfig()
    layout = completion_control_layout(graph, physical, execution=execution)
    peaks = [proof.peak_bytes for _, _, proof in _whole_completion_proofs(graph, physical)]
    assert layout['completion_bytes'] >= max(peaks)
    assert physical.splits == original.splits
    assert [s.partitions for s in physical.stages] == [s.partitions for s in original.stages]
    assert physical.policy.max_active_workers == 2
    assert layout['capacity_bytes'] == min(physical.bounds.max_control_bytes,
                                         physical.bounds.max_resident_bytes // 8)
    validate_whole_completion_bounds(graph, physical, execution=execution)
    assert physical.bounds == original_bounds


def test_query_uses_real_carrier_layout_without_creating_an_account(monkeypatch):
    graph, _, original, hosts, domains = whole()
    physical = _limited_candidate(graph, original, workers=2, replica_limit=1, hosts=hosts, source_domains=domains)
    from demiflow.execution.scheduler import driver_control
    def forbidden(*args, **kwargs):
        pytest.fail('Compilation constructed a second control account')
    monkeypatch.setattr(driver_control, 'ControlBudget', forbidden)
    execution = ExecutionConfig()
    carrier = control_carrier_requirements(execution, bounds=physical.bounds)
    reservation = PublicationReservation(graph, physical.stages, physical.bounds,
        declared=physical.residency.control_reserved_bytes,
        checkpoint_workspace_bytes=physical.residency.checkpoint_workspace_bytes)
    expected = control_budget_layout(capacity_bytes=reservation.base,
        raw_window_bytes=carrier['raw_window_bytes'],
        operation_bytes=reservation.operation_bytes + carrier['operation_bytes'],
        completion_peak_bytes=completion_peak_bytes(graph, physical),
        control_retained_bytes=driver_control_retained_bound(graph, physical, bounds=physical.bounds))
    layout = completion_control_layout(graph, physical, execution=execution)
    assert {key: layout[key] for key in expected} == expected
    with pytest.raises(TypeError):
        layout['completion_bytes'] = 0


@pytest.mark.parametrize('execution', [None, {}, {'worker_mode': 'process'},
    {'provider': 'local', 'worker_mode': 'thread'}, {'provider': 'unknown', 'worker_mode': 'process'}])
def test_capture_execution_cannot_guess_or_change_the_original_carrier(execution):
    graph, _, physical, _, _ = whole()
    with pytest.raises(DataflowError, match='original ExecutionConfig'):
        completion_control_layout(graph, physical, execution=execution)


def test_runtime_policy_is_not_the_original_execution_declaration():
    graph, _, physical, _, _ = whole()
    with pytest.raises(DataflowError, match='original ExecutionConfig'):
        completion_control_layout(graph, physical, execution=physical.policy)


def test_sequential_source_phase_and_concurrent_consumer_peaks():
    graph, _, original, hosts, domains = whole()
    trial = _limited_candidate(graph, original, workers=2, replica_limit=1, hosts=hosts, source_domains=domains)
    by_stage = {}
    for stage, _, proof in _whole_completion_proofs(graph, trial):
        by_stage.setdefault(stage.stage_id, []).append(proof.peak_bytes)
    source = next(stage for stage in trial.stages if set(stage.occurrences) & set(graph.sources))
    consumers = [stage for stage in trial.stages if stage != source]
    assert len(consumers) == 2
    consumer_peak = sum(max(by_stage[stage.stage_id]) for stage in consumers)
    assert consumer_peak > max(max(by_stage[stage.stage_id]) for stage in consumers)
    # Original finite EOI/phase retirement proves only source vs successors
    # exclusive. Both memory-connected consumers still finish concurrently.
    assert completion_peak_bytes(graph, trial) == max(max(by_stage[source.stage_id]), consumer_peak)
    assert original.sources == trial.sources and original.splits == trial.splits
