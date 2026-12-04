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
    assert dict(layout) == dict(capacity_bytes=1048576, completion_bytes=144896,
        failure_bytes=93184, ingress_bytes=542208, optional_bytes=65536, operation_bytes=0)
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
    with pytest.raises(DataflowError, match='Previous control consumers'):
        driver_control.prepare_control_budget(budget, **args)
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


def test_real_compiler_query_uses_host_declaration_and_scheduler_layout_without_account(monkeypatch):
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
    assert completion_control_layout(graph, physical) == expected
    assert completion_control_layout(graph, physical, execution=policy) == expected
