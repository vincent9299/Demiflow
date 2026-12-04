"""Original 06/08/09 fixed costs and 16's composition, without fake grants."""
from dataclasses import replace
import pytest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.physical_composition import freeze_physical_composition
from demiflow.execution.worker.checkpoint_budget import physical_instance_overhead
from demiflow.planning.dataflow_compositions import composition_for_stages, resident_groups
from test_module_04_finite_residency import whole


def test_original_costs_and_sequential_work_windows_are_sealed_once():
    graph, _, physical, _, _ = whole()
    selected = physical.stages[:2]
    proof = physical_instance_overhead(graph, selected, bounds=physical.bounds,
                                      constants_ref=physical.constants_ref)
    assert proof is not None
    composition = composition_for_stages(graph, selected, bounds=physical.bounds,
                                         constants_ref=physical.constants_ref)
    assert composition['fixed_bytes'] == proof['control_bytes'] + proof['loading_bytes']
    assert tuple(composition['stage_ids']) == tuple(stage.stage_id for stage in selected)
    required = (sum(group['resident_bytes'] for group in composition['resident_groups'])
                + composition['fixed_bytes'] + max(stage.work_buffer_bytes for stage in selected))
    assert composition['required_profile']['requests']['memory_bytes'] == required
    assert composition['required_profile']['requests']['cpu_millis'] == max(
        stage.profile.requests['cpu_millis'] for stage in selected)
    changed = thaw_json(composition)
    changed['required_profile']['requests']['memory_bytes'] -= 1
    with pytest.raises(DataflowError, match='resident/fixed/current work'):
        freeze_physical_composition(changed, bounds=physical.bounds)


def test_unknown_original_costs_never_become_zero(monkeypatch):
    graph, _, physical, _, _ = whole()
    from demiflow.execution.worker import checkpoint_budget
    monkeypatch.setattr(checkpoint_budget, 'physical_instance_overhead', lambda *args, **kwargs: None)
    with pytest.raises(DataflowError, match='complete control/loading proof'):
        composition_for_stages(graph, physical.stages[:1], bounds=physical.bounds,
                               constants_ref=physical.constants_ref)


def test_private_instances_are_kept_even_with_identical_kernel_bodies():
    graph, _, physical, _, _ = whole()
    groups = resident_groups(graph, physical.stages)
    assert {group['instance_id'] for group in groups} == {node.occurrence_id for node in graph.nodes}
    assert sum(group['resident_bytes'] for group in groups) == sum(
        stage.instance_resident_bytes for stage in physical.stages)
