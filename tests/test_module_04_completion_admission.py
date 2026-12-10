"""Mandatory completion formats use the real member and codec owner proofs."""
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from dataclasses import replace

import pytest

from demiflow.execution.compiler_support.capabilities import whole_completion_bound
from demiflow.execution.contracts.dataflow import PartitionWork
from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id, compute_physical_digest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.planning.dataflow_place import validate_whole_completion_bounds, validate_physical_dataflow
from test_module_04_finite_residency import whole


def source_work(graph, physical):
    stage = next(stage for stage in physical.stages if graph.sources[0] in stage.occurrences)
    partition = stage.partitions[0]
    splits = tuple(split.split_id for i, split in enumerate(physical.splits)
                   if i % len(stage.partitions) == 0)
    work = PartitionWork('demiflow.partition_work.v1', compute_whole_work_id(
        graph.action_id, physical.plan_revision, stage.stage_id, partition),
        stage.stage_id, partition, splits, ())
    return stage, work



def completion_candidate():
    from demiflow.planning.dataflow_control import _limited_candidate
    graph, occurrence, physical, hosts, domains = whole()
    return graph, occurrence, _limited_candidate(graph, physical, workers=2, replica_limit=1,
        hosts=hosts, source_domains=domains), hosts, domains


def test_real_completion_proof_keeps_original_work_and_fits_sealed_plan():
    graph, _, physical, hosts, domains = completion_candidate()
    stage, work = source_work(graph, physical)
    proof = whole_completion_bound(graph, physical, stage=stage, work=work)
    assert 0 < proof.encoded_bytes < proof.decoded_resident_bytes < proof.peak_bytes
    assert proof.peak_bytes <= stage.work_buffer_bytes
    original = compute_physical_digest(physical)
    validate_whole_completion_bounds(graph, physical, execution=ExecutionConfig())
    from demiflow.planning.dataflow_control import seal_execution_proofs
    sealed = seal_execution_proofs(graph, physical, execution=ExecutionConfig(), hosts=hosts,
        source_domains=domains, node_groups={})
    validate_physical_dataflow(graph, sealed, progress_bound=False)
    assert compute_physical_digest(physical) == original
    with pytest.raises(DataflowError, match='original work source membership'):
        whole_completion_bound(graph, physical, stage=stage, work=replace(work, source_split_ids=()))


def test_missing_member_proof_is_not_zero_or_a_global_maximum():
    graph, _, physical, hosts, domains = completion_candidate()
    snapshot, = physical.sources
    changed = replace(physical, sources=(replace(snapshot, kind='materialized'),))
    with pytest.raises(DataflowError, match='complete completion format proof'):
        validate_whole_completion_bounds(graph, changed, execution=ExecutionConfig())


def test_chunk_source_still_proves_its_original_whole_reader_completion(monkeypatch):
    from types import SimpleNamespace
    from demiflow.execution.compiler_support import capabilities
    graph, _, physical, hosts, domains = completion_candidate()
    # Only the membership classifier is under test; this passive view grants
    # no chunk capability and is never submitted as a PhysicalDataflow.
    view = SimpleNamespace(**vars(physical))
    view.chunk_policies = {'domain': SimpleNamespace(occurrences=tuple(n.occurrence_id for n in graph.nodes))}
    seen = []
    query = capabilities.whole_completion_bound
    def observe(graph, physical, *, stage, work):
        seen.append((stage, work))
        return query(graph, physical, stage=stage, work=work)
    monkeypatch.setattr(capabilities, 'whole_completion_bound', observe)
    from demiflow.planning.dataflow_place import _whole_completion_proofs
    assert list(_whole_completion_proofs(graph, view))
    assert seen and all(graph.sources[0] in stage.occurrences and work.chunk is None for stage, work in seen)
    assert {split for _, work in seen for split in work.source_split_ids} == {s.split_id for s in physical.splits}


def test_original_tight_runtime_control_refuses_before_any_worker_business(tmp_path, monkeypatch):
    from demiflow import data
    from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
    from test_module_04_runtime_fixtures import prepared
    def forbidden(*args, **kwargs):
        pytest.fail('Unproved completion reached Worker business admission')
    monkeypatch.setattr(DataflowWorkerExecutor, 'start_work', forbidden)
    from demiflow.resources.contracts import ResourceError
    with pytest.raises((DataflowError, ResourceError), match='control|completion|recovery account'):
        with prepared(tmp_path, data.range(8).select_columns(['id']),
                limits={'max_row_bytes': 128, 'memory_bytes': 1024**3,
                        'max_scratch_bytes': 512 * 1024**2,
                        'max_control_bytes': 1024**2, 'max_state_bytes': 1024**2}):
            pytest.fail('Tight original control was admitted')


@pytest.mark.parametrize('capacity', ['control', 'work', 'encoded'])
def test_original_capacity_cannot_borrow_publication_or_checkpoint_memory(capacity):
    graph, _, physical, hosts, domains = completion_candidate()
    stage, work = source_work(graph, physical)
    proof = whole_completion_bound(graph, physical, stage=stage, work=work)
    changed = physical
    if capacity == 'work':
        changed = replace(physical, stages=tuple(replace(value, work_buffer_bytes=proof.peak_bytes - 1,
            resident_bytes=value.instance_resident_bytes + proof.peak_bytes - 1)
            if value.stage_id == stage.stage_id else value for value in physical.stages))
    else:
        bounds = replace(physical.bounds, **({'max_control_bytes': proof.peak_bytes - 1}
            if capacity == 'control' else {'max_state_bytes': proof.encoded_bytes - 1}))
        from demiflow.execution.scheduler.dataflow_publication_budget import PublicationReservation
        reservation = PublicationReservation(graph, physical.stages, bounds)
        changed = replace(physical, bounds=bounds,
            residency=replace(physical.residency, control_reserved_bytes=reservation.maximum))
    with pytest.raises(DataflowError, match='Whole completion exceeds|Original control reservation'):
        validate_whole_completion_bounds(graph, changed, execution=ExecutionConfig())


def small_original(*, fusion=False, memory_bytes=256 * 1024**2, host_memory=None,
                   operator_checkpoints=True):
    from types import SimpleNamespace
    from demiflow import data
    from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileAction, CompileInputs
    from demiflow.execution.contracts.dataflow import ArtifactRef, HostDescriptor
    from demiflow.execution.sources.snapshots import snapshot_source, plan_source_splits
    from test_module_04_contract_fixtures import lower_staged_action as lower_action
    from demiflow.planning.dataflow_place import compile_physical_dataflow
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    dataset = data.range(8).select_columns(['id'])
    policy, bounds = resolve_runtime_policy({'fusion': fusion, 'max_active_workers': 1 if fusion else 8},
        {'max_row_bytes': 128, 'max_batch_bytes': 4096, 'max_state_bytes': 32 * 1024**2,
         'max_control_bytes': 64 * 1024**2, 'memory_bytes': memory_bytes,
         'max_scratch_bytes': 512 * 1024**2}, provider='local')
    action = CompileAction(kind='take_all', source=dataset._source, plan=dataset._plan,
        arguments={'max_rows': 100, 'max_bytes': 1048576}, action_id='completion-floor')
    graph = lower_action(action, bounds=bounds, inputs=CompileInputs()).graph
    snapshot = snapshot_source(dataset._source, action=SimpleNamespace(action_id=action.action_id),
        store=None, bounds=bounds, source_id=graph.sources[0], policy=policy)
    splits = plan_source_splits(snapshot, dataset._source, target_partitions=1,
        bounds=bounds, required_domain='local')
    host = HostDescriptor('host', 'local', 'test', (policy.store_id,),
        {'cpu': 64, 'memory_bytes': host_memory or memory_bytes}, ('process',), source_domains=('local',))
    physical = compile_physical_dataflow(graph, (snapshot,), splits, policy=policy, hosts=(host,),
        bounds=bounds, constants_ref=constants(graph), execution=ExecutionConfig(worker_mode=(policy).worker_mode),
        _operator_checkpoints=operator_checkpoints)
    assert physical.bounds == bounds and physical.splits == splits and physical.sources == (snapshot,)
    return graph, physical


def test_completion_floor_uses_available_original_memory_before_optional_codec_growth():
    from demiflow.planning.dataflow_budget import minimum_workspace_graph
    from demiflow.planning.dataflow_place import partition_stages
    graph, physical = small_original()
    stage, work = source_work(graph, physical)
    proof = whole_completion_bound(graph, physical, stage=stage, work=work)
    floor_graph = minimum_workspace_graph(graph, physical.bounds)
    floor = next(s for s in partition_stages(floor_graph, policy=physical.policy, bounds=physical.bounds)
                 if graph.sources[0] in s.occurrences)
    assert floor.resident_bytes < proof.peak_bytes <= stage.work_buffer_bytes
    assert stage.instance_resident_bytes + stage.work_buffer_bytes == stage.resident_bytes
    kernels = {node.occurrence_id: node.kernel for node in graph.nodes}
    assert all(granted <= kernels[occ].profile.requests['memory_bytes']
        for value in physical.stages for occ, granted in (value.kernel_memory_bytes or {}).items())
    validate_physical_dataflow(graph, physical)


def test_completion_floor_does_not_enlarge_the_original_host_capacity():
    graph, physical = small_original()
    stage, work = source_work(graph, physical)
    proof = whole_completion_bound(graph, physical, stage=stage, work=work)
    with pytest.raises(DataflowError) as refused:
        small_original(host_memory=proof.peak_bytes - 1)
    assert refused.value.code == 'RESOURCE_INFEASIBLE'


def test_unaffordable_optional_fused_checkpoint_keeps_original_whole_plan():
    from demiflow.execution.compiler_support.capabilities import (
        checkpoint_storage_requirement, checkpoint_business_minimum,
    )
    graph, physical = small_original(fusion=True, memory_bytes=1024**3, operator_checkpoints=False)
    assert len(physical.stages) == 1 and not physical.chunk_policies
    required = checkpoint_storage_requirement(graph, physical.stages, bounds=physical.bounds,
        sources=physical.sources, splits=physical.splits, exchanges=physical.exchanges,
        residency=physical.residency, policy=physical.policy)
    assert required + checkpoint_business_minimum(bounds=physical.bounds) > physical.bounds.max_spill_bytes
    assert physical.checkpoint_storage_bytes is None
    validate_physical_dataflow(graph, physical)


def test_complete_candidate_comparison_does_not_prefer_an_unfit_completion():
    from demiflow.planning.dataflow_place import _prefer_completion_feasible
    graph, physical = small_original()
    stage, work = source_work(graph, physical)
    proof = whole_completion_bound(graph, physical, stage=stage, work=work)
    # Internal alternatives have not acquired execution proofs. Rebuild that
    # original provisional form; v9 correctly fences an inconsistent window.
    unfit = replace(physical, schema='demiflow.physical_dataflow.v8', physical_compositions=None, control_layout=None,
        stages=tuple(replace(value, work_buffer_bytes=proof.peak_bytes - 1,
        resident_bytes=value.instance_resident_bytes + proof.peak_bytes - 1)
        if value.stage_id == stage.stage_id else value for value in physical.stages))
    # Both directions use the real owner proof. A cost preference cannot pick
    # the underfunded layout, and a tie cannot keep it over a complete choice.
    assert _prefer_completion_feasible(graph, physical, unfit, preferred=True) is physical
    assert _prefer_completion_feasible(graph, unfit, physical, preferred=False) is physical

from test_module_04_contract_fixtures import constants
