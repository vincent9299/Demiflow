"""M07 consumers of the unified 2026-12-04 contract decisions."""
from types import MappingProxyType

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.scheduler import driver_control
from demiflow.execution.scheduler.control_budget import ControlBudget


def test_layout_is_pure_immutable_and_preserves_the_original_completion_floor(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail('Passive layout query constructed a live account')
    monkeypatch.setattr(driver_control, 'ControlBudget', forbidden)
    layout = driver_control.control_budget_layout(capacity_bytes=1 << 20, raw_window_bytes=128 << 10)
    assert type(layout) is MappingProxyType
    assert dict(layout) == dict(capacity_bytes=1048576, completion_bytes=131072,
        failure_bytes=93184, ingress_bytes=583680, optional_bytes=65536, operation_bytes=0)
    assert layout['completion_bytes'] < 200000 < layout['capacity_bytes']
    with pytest.raises(TypeError):
        layout['completion_bytes'] = layout['capacity_bytes']


@pytest.mark.parametrize('operation', [0, 65536])
def test_layout_and_live_account_share_exact_partitions_without_touching_holds(operation):
    args = dict(capacity_bytes=2 << 20, raw_window_bytes=128 << 10, operation_bytes=operation)
    layout = driver_control.control_budget_layout(**args)
    budget = driver_control.prepare_control_budget(None, **args)
    expected = ControlBudget(**layout)
    assert budget.capacities == expected.capacities
    held = budget.acquire(('completion', 'work'), 100000, lane='completion')
    assert held is not None
    assert budget.acquire(('completion', 'work'), 100000, lane='completion') is held
    assert driver_control.control_budget_layout(**args) == layout
    assert not held.released
    usage = budget.usage()
    assert driver_control.prepare_control_budget(budget, **args) is budget
    assert budget.usage() == usage and budget.capacities == expected.capacities
    with pytest.raises(DataflowError, match='Previous control consumers'):
        driver_control.prepare_control_budget(budget, **dict(args, capacity_bytes=args['capacity_bytes'] + 1))
    assert budget.acquire(('completion', 'work'), 100000, lane='completion') is held
    held.release()
    assert driver_control.prepare_control_budget(budget, **args) is budget
    assert budget.capacities == expected.capacities


@pytest.mark.parametrize('field,value', [
    ('capacity_bytes', 0), ('capacity_bytes', True), ('capacity_bytes', 2**63),
    ('raw_window_bytes', -1), ('raw_window_bytes', False), ('raw_window_bytes', 2**63),
    ('operation_bytes', -1), ('operation_bytes', True), ('operation_bytes', 2**63),
])
def test_layout_refuses_invalid_original_byte_bounds(field, value):
    args = dict(capacity_bytes=1 << 20, raw_window_bytes=128 << 10, operation_bytes=0)
    args[field] = value
    with pytest.raises(ValueError):
        driver_control.control_budget_layout(**args)


def test_layout_and_binding_refuse_insufficient_carrier_room_identically():
    args = dict(capacity_bytes=65536, raw_window_bytes=128 << 10)
    for invoke in (driver_control.control_budget_layout,
                   lambda **values: driver_control.prepare_control_budget(None, **values)):
        with pytest.raises(DataflowError) as failure:
            invoke(**args)
        assert failure.value.code == 'RESOURCE_INFEASIBLE'


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_real_host_carrier_requirement_uses_exact_scheduler_layout(mode):
    from demiflow.execution.hosts.control_carrier import control_carrier_requirements
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    policy, bounds = resolve_runtime_policy({'worker_mode': mode}, {}, provider='local')
    requirement = control_carrier_requirements(policy, bounds=bounds)
    assert type(requirement) is MappingProxyType
    assert set(requirement) == {'raw_window_bytes', 'operation_bytes'}
    layout = driver_control.control_budget_layout(capacity_bytes=8 << 20, **requirement)
    budget = driver_control.prepare_control_budget(None, capacity_bytes=8 << 20, **requirement)
    assert budget.capacities == ControlBudget(**layout).capacities
    assert requirement['raw_window_bytes'] == 0 if mode == 'thread' else requirement['raw_window_bytes'] > 0
    assert control_carrier_requirements({'provider': 'unknown'}, bounds=bounds) is None


def test_original_three_mib_projection_cannot_substitute_for_the_compiler_execution_proof(monkeypatch):
    from types import SimpleNamespace as NS
    from demiflow.planning.dataflow_place import completion_control_layout
    from demiflow.execution.hosts.configuration import control_carrier_requirements
    from test_module_07_contract_requirements import publication_graph
    from test_runtime_v3_e import make_physical
    graph, stages, bounds = publication_graph()
    policy = make_physical().policy
    physical = NS(policy=policy, bounds=bounds, stages=stages,
        residency=NS(control_reserved_bytes=11 << 20, checkpoint_workspace_bytes=2 << 20))
    carrier = control_carrier_requirements(policy, bounds=bounds)
    expected = driver_control.control_budget_layout(capacity_bytes=3 << 20,
        raw_window_bytes=carrier['raw_window_bytes'], operation_bytes=2 << 20)
    def forbidden(*args, **kwargs):
        pytest.fail('Compiler query created a live control account')
    monkeypatch.setattr(driver_control, 'ControlBudget', forbidden)
    assert driver_control.control_budget_layout(capacity_bytes=3 << 20,
        raw_window_bytes=carrier['raw_window_bytes'], operation_bytes=2 << 20) == expected
    # This old component fixture has budget fields only. The new compiler
    # contract requires the original configuration and complete owner proofs.
    # A RuntimePolicy can no longer stand in for the frozen ExecutionConfig.
    for kwargs in ({}, {'execution': policy}):
        with pytest.raises(DataflowError, match='original ExecutionConfig'):
            completion_control_layout(graph, physical, **kwargs)


def test_real_compiler_uses_original_32mib_and_complete_owner_proofs_without_an_account(monkeypatch):
    from demiflow.execution.pipeline.execution_config import ExecutionConfig
    from demiflow.execution.hosts.configuration import control_carrier_requirements
    from demiflow.planning.dataflow_place import compile_physical_dataflow, completion_control_layout, completion_peak_bytes
    from demiflow.execution.scheduler.dataflow_publication_budget import PublicationReservation
    from test_module_04_finite_residency import whole
    graph, _, candidate, hosts, domains = whole()
    execution = ExecutionConfig()
    def forbidden(*args, **kwargs):
        pytest.fail('Pure compilation constructed a second live control account')
    monkeypatch.setattr(driver_control, 'ControlBudget', forbidden)
    physical = compile_physical_dataflow(graph, candidate.sources, candidate.splits,
        policy=candidate.policy, bounds=candidate.bounds, hosts=hosts,
        constants_ref=candidate.constants_ref, source_domains=domains, execution=execution)
    reservation = PublicationReservation.from_physical(graph, physical)
    layout = completion_control_layout(graph, physical, execution=execution)
    assert layout == physical.control_layout == completion_control_layout(graph, physical)
    assert layout['capacity_bytes'] == reservation.base
    assert reservation.base - reservation.operation_bytes == 32 << 20
    assert layout['completion_peak_bytes'] == completion_peak_bytes(graph, physical)
    assert layout['completion_bytes'] >= layout['completion_peak_bytes'] > 2*65536
    carrier = control_carrier_requirements(execution, bounds=physical.bounds)
    assert layout['raw_window_bytes'] == carrier['raw_window_bytes']
    args = {name: layout[name] for name in ('capacity_bytes', 'raw_window_bytes', 'operation_bytes',
                                           'completion_peak_bytes', 'control_retained_bytes')}
    assert all(layout[name] == value for name, value in driver_control.control_budget_layout(**args).items())
