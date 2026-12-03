"""Final validation must independently reject stale resource/source proofs."""
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow_codec import compute_physical_digest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.scheduler.dataflow_publication_budget import PublicationReservation
from demiflow.planning.dataflow_place import validate_physical_dataflow
from test_module_04_finite_residency import selected, whole


@pytest.fixture(scope='module')
def plans():
    graph, _, finite, hosts, domains = whole(count=16)
    memory = selected(graph, finite, hosts, domains)
    assert finite.checkpoint_storage_bytes is memory.checkpoint_storage_bytes is None
    return graph, finite, memory


def validate(graph, physical):
    physical = replace(physical, plan_id=compute_physical_digest(physical))
    validate_physical_dataflow(graph, physical, progress_bound=False)


def test_memory_edge_cannot_cross_sealed_residency_groups(plans):
    graph, _, physical = plans
    groups = tuple((stage.stage_id,) for stage in physical.stages)
    assert len(physical.residency.simultaneous_groups) == 1 < len(groups)
    changed = replace(physical, residency=replace(physical.residency, simultaneous_groups=groups))
    with pytest.raises(DataflowError, match='memory.*cohort'):
        validate(graph, changed)


@pytest.mark.parametrize('index', [1, 2])
def test_whole_plan_without_checkpoint_still_checks_exact_spill(plans, index):
    graph, physical = plans[0], plans[index]
    for amount in (physical.residency.required_spill_bytes + 1,
                   physical.residency.required_spill_bytes - 1):
        if amount < 0:
            continue
        changed = replace(physical, residency=replace(physical.residency, required_spill_bytes=amount))
        with pytest.raises(DataflowError, match='storage|spill'):
            validate(graph, changed)


def test_control_and_simultaneous_memory_are_rechecked(plans):
    graph, _, physical = plans
    changed = replace(physical, residency=replace(physical.residency, control_reserved_bytes=0))
    with pytest.raises(DataflowError, match='publication|reservation|control'):
        validate(graph, changed)

    group, = physical.residency.simultaneous_groups
    required = sum(max(stage.resident_bytes, stage.profile.requests['memory_bytes']) * stage.replica_target
                   for stage in physical.stages)
    reserved = PublicationReservation(graph, physical.stages, physical.bounds,
                                     declared=physical.residency.control_reserved_bytes).reserved(group)
    assert required + reserved <= physical.bounds.max_resident_bytes
    changed = replace(physical, bounds=replace(physical.bounds, max_resident_bytes=required + reserved - 1))
    with pytest.raises(DataflowError, match='resident|memory'):
        validate(graph, changed)


def test_source_split_coverage_and_domain_consistency_are_rechecked(plans):
    graph, physical, _ = plans
    with pytest.raises(DataflowError, match='splits.*cover'):
        validate(graph, replace(physical, splits=()))
    changed = replace(physical.splits[0], required_domain='different-source-domain')
    with pytest.raises(DataflowError, match='source.*domain'):
        validate(graph, replace(physical, splits=(changed, *physical.splits[1:])))
