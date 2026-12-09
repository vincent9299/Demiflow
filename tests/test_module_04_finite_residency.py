"""Finite memory choices consume the actual source, kernel and solver proofs."""
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow import ArtifactRef, HostDescriptor
from demiflow.execution.contracts.dataflow_codec import compute_physical_digest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.planning.dataflow_place import (
    _compile_whole_physical, _compile_physical, validate_physical_dataflow,
)
from test_module_04_complete_input_bounds import inputs


def whole(*, count=32, workers=None, partitions=4):
    graph, occurrence, snapshots, splits, bounds, policy = inputs(count=count)
    if partitions != 4:
        from demiflow.execution.sources.snapshots import plan_source_splits
        from demiflow.data.sources import RangeSource
        splits = plan_source_splits(snapshots[0], RangeSource(count), target_partitions=partitions,
            bounds=bounds, required_domain='local')
    if workers is not None:
        policy = replace(policy, max_active_workers=workers)
    host = HostDescriptor('host', 'local', 'test', (policy.store_id,),
        {'cpu': 64, 'memory_bytes': 1 << 46}, ('process',), source_domains=('local',))
    domains = {graph.sources[0]: 'local'}
    physical = _compile_whole_physical(graph, snapshots, splits, policy=policy,
        hosts=(host,), bounds=bounds, constants_ref=constants(graph),
        source_domains=domains, execution=ExecutionConfig())
    assert physical.checkpoint_storage_bytes is None
    return graph, occurrence, physical, (host,), domains


def selected(graph, original, hosts, domains, *, execution=None):
    return _compile_physical(graph, original.sources, original.splits, policy=original.policy,
        hosts=hosts, bounds=original.bounds, constants_ref=original.constants_ref, source_domains=domains, execution=execution)


def test_complete_input_uses_actual_grant_and_keeps_original_partitions():
    graph, occurrence, original, hosts, domains = whole(partitions=1)
    from demiflow.execution.pipeline.execution_config import ExecutionConfig
    physical = selected(graph, original, hosts, domains, execution=ExecutionConfig())
    incoming = {edge.edge_id for edge in graph.edges if edge.consumer == occurrence}
    assert all(edge.mode == 'finite_sealed' for edge in original.exchanges if edge.edge_id in incoming)
    assert all(edge.mode == 'memory_incremental' for edge in physical.exchanges if edge.edge_id in incoming)
    assert physical.plan_id != original.plan_id
    assert physical.sources == original.sources and physical.splits == original.splits
    assert physical.schema == original.schema and physical.checkpoint_storage_bytes is None
    assert [(stage.occurrences, stage.partitions) for stage in physical.stages] == [
        (stage.occurrences, stage.partitions) for stage in original.stages]
    kernels = {node.occurrence_id: node.kernel for node in graph.nodes}
    for stage in physical.stages:
        for occ, granted in (stage.kernel_memory_bytes or {}).items():
            assert granted <= kernels[occ].profile.requests['memory_bytes']
    assert physical.residency.required_spill_bytes < original.residency.required_spill_bytes
    from demiflow.planning.dataflow_control import seal_execution_proofs
    from demiflow.execution.pipeline.execution_config import ExecutionConfig
    physical = seal_execution_proofs(graph, physical, execution=ExecutionConfig(), hosts=hosts,
        source_domains=domains, node_groups={})
    validate_physical_dataflow(graph, physical, progress_bound=False)

    # Leaving a large outer allocation cannot rescue a forged smaller kernel
    # grant: the final proof must use the exact Worker working window.
    kernel = next(node.kernel for node in graph.nodes if node.occurrence_id == occurrence)
    changed = tuple(replace(stage, kernel_memory_bytes={occurrence: kernel.configuration['codec_min_bytes']})
                    if occurrence in stage.occurrences else stage for stage in physical.stages)
    forged = replace(physical, stages=changed, plan_id='0' * 64)
    forged = replace(forged, plan_id=compute_physical_digest(forged))
    for marked in (True, False):
        candidate = forged if marked else replace(forged, exchanges=tuple(
            replace(edge, reason='ordinary') for edge in forged.exchanges), plan_id='0' * 64)
        candidate = replace(candidate, plan_id=compute_physical_digest(candidate))
        with pytest.raises(DataflowError, match='complete residency proof'):
            validate_physical_dataflow(graph, candidate, progress_bound=False)


@pytest.mark.parametrize('kwargs', [{}, {'count': 1000}, {'workers': 1}])
def test_unknown_capacity_or_unfit_cohort_preserves_complete_finite_candidate(kwargs):
    graph, occurrence, original, hosts, domains = whole(**kwargs)
    physical = selected(graph, original, hosts, domains, execution=ExecutionConfig())
    if kwargs:
        assert physical == original
    else:
        # The complete range proof now includes every original split. The
        # small four-partition input is known and fits without a finite edge.
        incoming = {edge.edge_id for edge in graph.edges if edge.consumer == occurrence}
        assert all(edge.mode == 'memory_incremental' for edge in physical.exchanges
                   if edge.edge_id in incoming)
        assert physical.sources == original.sources and physical.splits == original.splits
        assert physical.bounds == original.bounds
        assert [(s.occurrences, s.partitions) for s in physical.stages] == [
            (s.occurrences, s.partitions) for s in original.stages]


def test_sort_floor_contains_the_actual_algorithm_window_without_enlarging_bounds():
    from demiflow.data.plan import SortOp
    from demiflow.execution.kernels.operator import finite_spool_windows
    from demiflow.operators.ordering import sort_windows, sort_workspace_floor
    from demiflow.planning.dataflow_budget import codec_window, default_profile
    from demiflow.planning.dataflow_compile import compile_kernel_spec
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    bounds = replace(bounds, max_row_bytes=128, max_batch_bytes=1024, max_state_bytes=4096)
    operation = SortOp(('id',))
    kernel = compile_kernel_spec(operation, program_ref=None, bounds=bounds)
    minimum = kernel.configuration['codec_min_bytes']
    floor = sort_workspace_floor(bounds)
    windows = finite_spool_windows(kernel, bounds=bounds, memory_bytes=minimum)
    assert windows['execution_bytes'] >= floor
    assert finite_spool_windows(kernel, bounds=bounds, memory_bytes=minimum - 1)['execution_bytes'] < floor
    algorithm = sort_windows(bounds, windows['execution_bytes'])[2]
    assert algorithm.run_metadata_bytes > 0
    with pytest.raises(DataflowError, match='run metadata'):
        sort_windows(bounds, floor - 1)
    assert kernel.profile.requests['memory_bytes'] > default_profile(
        operation, bounds=bounds, state=kernel.state).requests['memory_bytes']

    window = codec_window(kernel, operation, bounds)
    assert window is None
    assert kernel.profile.requests['memory_bytes'] == minimum <= bounds.max_resident_bytes
    roomy = replace(bounds, max_batch_bytes=1 << 16, max_row_bytes=1 << 16)
    generous = compile_kernel_spec(operation, program_ref=None, bounds=roomy)
    window = codec_window(generous, operation, roomy)
    assert window is not None
    assert window.minimum >= generous.configuration['codec_min_bytes']
    assert window.target == generous.profile.requests['memory_bytes']
    with pytest.raises(DataflowError, match='Sort finite windows'):
        compile_kernel_spec(operation, program_ref=None,
                            bounds=replace(bounds, max_resident_bytes=floor - 1))


def test_real_sort_storage_proof_survives_fusion_and_reaches_selected_candidate():
    from types import SimpleNamespace
    from demiflow.data.plan import LogicalPlan, SortOp
    from demiflow.data.sources import RangeSource
    from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileAction, CompileInputs
    from demiflow.execution.sources.snapshots import snapshot_source, plan_source_splits
    from test_module_04_contract_fixtures import lower_staged_action as lower_action
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    from demiflow.planning.dataflow_budget import complete_input_residency
    policy, bounds = resolve_runtime_policy({}, {}, provider='local')
    # A declared roomy batch window admits the original finite sort proof.
    # Compiler selection must not grow this bound or the kernel's request.
    bounds = replace(bounds, max_batch_bytes=256 << 20, max_resident_bytes=2 << 30)
    source = RangeSource(3)
    action = CompileAction(kind='run', source=source, plan=LogicalPlan((SortOp(('id',)),)),
                           arguments={}, action_id='sort-spill')
    graph = lower_action(action, bounds=bounds, inputs=CompileInputs()).graph
    snapshot = snapshot_source(source, action=SimpleNamespace(action_id=action.action_id),
        store=None, bounds=bounds, source_id=graph.sources[0], policy=policy)
    splits = plan_source_splits(snapshot, source, target_partitions=1, bounds=bounds, required_domain='local')
    hosts = (HostDescriptor('host', 'local', 'test', (policy.store_id,),
        {'cpu': 64, 'memory_bytes': 1 << 46}, ('process',), source_domains=('local',)),)
    args = dict(policy=policy, bounds=bounds, hosts=hosts,
        constants_ref=constants(graph),
        source_domains={graph.sources[0]: 'local'})
    baseline = _compile_whole_physical(graph, (snapshot,), splits, **args)
    from demiflow.execution.pipeline.execution_config import ExecutionConfig
    physical = _compile_physical(graph, (snapshot,), splits, **args, execution=ExecutionConfig())
    occurrence, = (node.occurrence_id for node in graph.nodes if node.kernel.kind == 'SortOp')
    stage, = (stage for stage in physical.stages if occurrence in stage.occurrences)
    assert stage.occurrences == (occurrence,)
    proof = complete_input_residency(graph, occurrence, stage, (snapshot,), splits, bounds=bounds, policy=policy)
    assert proof is not None and proof['storage_bytes'] > 0
    assert dict(stage.kernel_spill_bytes) == {occurrence: proof['storage_bytes']}
    incoming = {edge.edge_id for edge in graph.edges if edge.consumer == occurrence}
    assert all(edge.mode == 'memory_incremental' for edge in physical.exchanges if edge.edge_id in incoming)
    # The selected finite finish now owns an original sealed output,
    # independently of the Sort kernel's unchanged private spill proof.
    output_material = tuple(edge for edge in physical.exchanges if edge.mode == 'finite_sealed')
    outgoing = {edge.edge_id for edge in graph.edges if edge.producer == occurrence}
    assert output_material and all(edge.edge_id in outgoing for edge in output_material)
    assert all('finite_finish_requires_bounded_material;' in edge.reason for edge in output_material)
    assert physical.residency.required_spill_bytes == (
        proof['storage_bytes'] + sum(edge.storage_bytes for edge in output_material))
    assert physical.residency.required_spill_bytes < baseline.residency.required_spill_bytes
    assert physical.bounds == bounds and physical.splits == splits
    from demiflow.planning.dataflow_control import seal_execution_proofs
    from demiflow.execution.pipeline.execution_config import ExecutionConfig
    physical = seal_execution_proofs(graph, physical, execution=ExecutionConfig(), hosts=hosts,
        source_domains=args['source_domains'], node_groups={})
    stage = next(value for value in physical.stages if value.stage_id == stage.stage_id)
    validate_physical_dataflow(graph, physical, progress_bound=False)
    forged_stage = replace(stage, kernel_spill_bytes={occurrence: proof['storage_bytes'] - 1})
    forged = replace(physical, stages=tuple(forged_stage if value == stage else value for value in physical.stages))
    forged = replace(forged, plan_id=compute_physical_digest(forged))
    with pytest.raises(DataflowError, match='complete residency proof'):
        validate_physical_dataflow(graph, forged, progress_bound=False)


@pytest.mark.parametrize('partitions', [1, 4])
def test_real_finite_memory_repartition_keeps_every_original_row(tmp_path, partitions):
    from demiflow import data
    from demiflow.execution.pipeline.run_context import ExecutionConfig, RunContext
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(
            workers=8, partitions=partitions, worker_mode='thread')) as run:
        result = data.range(16).repartition(num_blocks=1).take_all(max_rows=16, max_bytes=1 << 20)
        sealed = load_execution_plan(run.directory, 'action-1')
    graph, physical = sealed['graph'], sealed['physical']
    assert sorted(row['id'] for row in result) == list(range(16))
    occurrence, = (node.occurrence_id for node in graph.nodes if node.kernel.kind == 'RepartitionOp')
    incoming = {edge.edge_id for edge in graph.edges if edge.consumer == occurrence}
    assert len(physical.splits) == partitions
    assert any(edge.edge_id in incoming for edge in physical.exchanges)
    expected = 'memory_incremental' if partitions == 1 else 'finite_sealed'
    assert all(edge.mode == expected for edge in physical.exchanges if edge.edge_id in incoming)
    if partitions == 1:
        assert all('complete_input_residency;' in edge.reason
            for edge in physical.exchanges if edge.edge_id in incoming)
    validate_physical_dataflow(graph, physical, progress_bound=False)

from test_module_04_contract_fixtures import constants

from demiflow.execution import ExecutionConfig
