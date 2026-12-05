"""Final validation must independently reject stale resource/source proofs."""
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow_codec import compute_physical_digest, compute_graph_digest
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.scheduler.dataflow_publication_budget import PublicationReservation
from demiflow.planning.dataflow_place import validate_physical_dataflow, compile_physical_dataflow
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
    # Finite finish output has its own group. Original memory edges still
    # require at least one real multi-stage cohort, which we now split.
    assert any(len(group) > 1 for group in physical.residency.simultaneous_groups)
    assert len(physical.residency.simultaneous_groups) < len(groups)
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

    publication = PublicationReservation(graph, physical.stages, physical.bounds,
                                         declared=physical.residency.control_reserved_bytes)
    def required_for(group):
        return sum(max(stage.resident_bytes, stage.profile.requests['memory_bytes']) * stage.replica_target
                   for stage in physical.stages if stage.stage_id in group)
    group = max(physical.residency.simultaneous_groups,
                key=lambda value: required_for(value) + publication.reserved(value))
    required, reserved = required_for(group), publication.reserved(group)
    assert required + reserved <= physical.bounds.max_resident_bytes
    changed = replace(physical, bounds=replace(physical.bounds, max_resident_bytes=required + reserved - 1))
    # The lower RAM ceiling also changes the original C component. Rejecting
    # its stale sealed composition is stronger than reaching the cohort check.
    with pytest.raises(DataflowError, match='resident|memory|C/O/S/H composition'):
        validate(graph, changed)


def test_source_split_coverage_and_domain_consistency_are_rechecked(plans):
    graph, physical, _ = plans
    with pytest.raises(DataflowError, match='splits.*cover'):
        validate(graph, replace(physical, splits=()))
    changed = replace(physical.splits[0], required_domain='different-source-domain')
    with pytest.raises(DataflowError, match='source.*domain'):
        validate(graph, replace(physical, splits=(changed, *physical.splits[1:])))


@pytest.mark.parametrize('corruption', ['source', 'transform', 'dangling', 'duplicate', 'internal_terminal'])
@pytest.mark.parametrize('entry', ['compile', 'validate'])
def test_execution_requires_real_consumption_terminals(plans, corruption, entry):
    graph, physical, _ = plans
    if corruption == 'source':
        graph = replace(graph, terminals=(graph.sources[0],))
    elif corruption == 'transform':
        graph = replace(graph, terminals=(next(n.occurrence_id for n in graph.nodes if n.kind == 'transform'),))
    elif corruption == 'dangling':
        graph = replace(graph, terminals=('f' * 64,))
    elif corruption == 'duplicate':
        graph = replace(graph, terminals=graph.terminals * 2)
    else:
        terminal = next(n for n in graph.nodes if n.occurrence_id == graph.terminals[0])
        changed = replace(terminal, kernel=replace(terminal.kernel, kind='fixed_dataset',
                                                  configuration=thaw_json(terminal.kernel.configuration)))
        graph = replace(graph, nodes=tuple(changed if n is terminal else n for n in graph.nodes))
    graph = replace(graph, dag_id=compute_graph_digest(graph))
    with pytest.raises(DataflowError, match='executable terminal'):
        if entry == 'compile':
            # Terminal admission precedes all source/host capability queries.
            compile_physical_dataflow(graph, physical.sources, physical.splits,
                policy=physical.policy, hosts=(), bounds=physical.bounds, constants_ref=physical.constants_ref, execution=ExecutionConfig(worker_mode=(physical.policy).worker_mode))
        else:
            validate(graph, replace(physical, dag_id=graph.dag_id))
