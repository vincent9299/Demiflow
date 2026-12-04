"""The complete WorkCompletion proof must fit the real original driver lane."""
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.hosts.configuration import control_carrier_requirements
from demiflow.execution.scheduler.driver_control import control_budget_layout
from demiflow.execution.scheduler.dataflow_publication_budget import PublicationReservation
from demiflow.planning.dataflow_place import completion_control_layout, validate_whole_completion_bounds
from demiflow.execution.compiler_support.capabilities import whole_completion_bound
from test_module_04_finite_residency import whole
from test_module_04_completion_admission import source_work


def test_original_total_control_can_fit_while_real_completion_lane_cannot():
    graph, _, physical, _, _ = whole()
    stage, work = source_work(graph, physical)
    proof = whole_completion_bound(graph, physical, stage=stage, work=work)
    reservation = PublicationReservation(graph, physical.stages, physical.bounds,
        declared=physical.residency.control_reserved_bytes,
        checkpoint_workspace_bytes=physical.residency.checkpoint_workspace_bytes)
    lane = completion_control_layout(graph, physical)['completion_bytes']
    assert lane < proof.peak_bytes <= reservation.base - reservation.operation_bytes
    assert proof.peak_bytes <= stage.work_buffer_bytes
    with pytest.raises(DataflowError, match='Whole completion exceeds'):
        validate_whole_completion_bounds(graph, physical)


def test_query_uses_real_carrier_layout_without_creating_an_account(monkeypatch):
    graph, _, physical, _, _ = whole()
    from demiflow.execution.scheduler import driver_control
    def forbidden(*args, **kwargs):
        pytest.fail('Compilation constructed a second control account')
    monkeypatch.setattr(driver_control, 'ControlBudget', forbidden)
    carrier = control_carrier_requirements(physical.policy, bounds=physical.bounds)
    reservation = PublicationReservation(graph, physical.stages, physical.bounds,
        declared=physical.residency.control_reserved_bytes,
        checkpoint_workspace_bytes=physical.residency.checkpoint_workspace_bytes)
    assert completion_control_layout(graph, physical, execution=physical.policy) == control_budget_layout(
        capacity_bytes=reservation.base, raw_window_bytes=carrier['raw_window_bytes'],
        operation_bytes=reservation.operation_bytes+carrier['operation_bytes'])
    with pytest.raises(TypeError):
        carrier['raw_window_bytes'] = 0


@pytest.mark.parametrize('execution', [{}, {'worker_mode':'process'},
    {'provider':'local','worker_mode':'thread'}, {'provider':'unknown','worker_mode':'process'}])
def test_capture_execution_cannot_guess_or_change_the_original_carrier(execution):
    graph, _, physical, _, _ = whole()
    with pytest.raises(DataflowError, match='disagree on control carrier'):
        completion_control_layout(graph, physical, execution=execution)
