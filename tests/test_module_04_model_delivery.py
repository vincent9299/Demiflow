"""Model readiness and row delivery have separate static progress proofs."""
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.data.dataset import Dataset
from demiflow.data.plan import LogicalPlan
from demiflow.data.sources import ItemsSource
from demiflow.execution.scheduler.residency import finite_phases, value_predecessors
from test_training_dataflow_plan import capture, recipe


def placed(dataset):
    """Use actual declared source snapshots for the mandatory completion proof."""
    from types import SimpleNamespace
    from demiflow.execution.contracts.dataflow import ArtifactRef, HostDescriptor
    from demiflow.execution.sources.snapshots import snapshot_source, plan_source_splits
    from demiflow.planning.dataflow_place import compile_physical_dataflow
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    from test_runtime_v3_s import FakeStore
    compiled = capture(dataset)
    from test_module_04_contract_fixtures import staged_compilation, constants
    policy, bounds = resolve_runtime_policy({}, {}, provider='local')
    compiled = staged_compilation(compiled, bounds=bounds)
    graph = compiled.graph
    store = FakeStore()
    snapshots, splits = [], []
    for declaration in compiled.declarations:
        if declaration.source_spec is None:
            continue
        snapshot = snapshot_source(declaration.source_spec,
            action=SimpleNamespace(action_id=graph.action_id), store=store,
            bounds=bounds, source_id=declaration.occurrence_id, policy=policy)
        snapshots.append(snapshot)
        splits.extend(plan_source_splits(snapshot, declaration.source_spec,
            target_partitions=1, bounds=bounds, required_domain='local'))
    host = HostDescriptor('node', 'local', 'test', (policy.store_id,),
        {'cpu': 64, 'memory_bytes': 1 << 46}, (), source_domains=('local',))
    physical = compile_physical_dataflow(graph, tuple(snapshots), tuple(splits), policy=policy,
        hosts=(host,), bounds=bounds, constants_ref=constants(graph),
        source_domains={source: 'local' for source in graph.sources}, execution=ExecutionConfig(worker_mode=(policy).worker_mode))
    return graph, physical


def test_independent_prediction_rows_can_stream_after_exact_model_dependency():
    owner = object()
    train = Dataset(ItemsSource(({'x': 'train'},)), LogicalPlan(), owner)
    holdout = Dataset(ItemsSource(({'x': 'holdout'},)), LogicalPlan(), owner)
    graph, physical = placed(holdout.map_batches(train.fit(recipe=recipe()).select(steps=[2])))
    prediction = next(n.occurrence_id for n in graph.nodes if 'predict_step' in n.kernel.configuration)
    incoming = {e.edge_id for e in graph.edges if e.consumer == prediction}
    # Model readiness permits the independent input to stream. The output
    # retains its own terminal/checkpoint budget and may need a finite edge.
    assert all(e.mode == 'memory_incremental' for e in physical.exchanges if e.edge_id in incoming)
    phases = finite_phases(physical)
    phase_of = {stage: index for index, phase in enumerate(phases) for stage in phase}
    for consumer, producers in value_predecessors(physical).items():
        assert all(phase_of[producer] < phase_of[consumer] for producer in producers)


def test_shared_training_source_cannot_wait_for_its_own_model_in_memory_cohort():
    owner = object()
    train = Dataset(ItemsSource(({'x': 'train'},)), LogicalPlan(), owner)
    graph, physical = placed(train.map_batches(train.fit(recipe=recipe()).select(steps=[2])))
    prediction = next(n.occurrence_id for n in graph.nodes if 'predict_step' in n.kernel.configuration)
    incoming = {e.edge_id for e in graph.edges if e.consumer == prediction}
    outgoing = {e.edge_id for e in graph.edges if e.producer == prediction}
    assert all(e.mode == 'finite_sealed' for e in physical.exchanges if e.edge_id in incoming)
    assert all(e.mode == 'memory_incremental' for e in physical.exchanges if e.edge_id in outgoing)
    assert finite_phases(physical)


def test_model_relaxation_preserves_ordered_branch_material_and_full_cohort_progress():
    from demiflow.planning.dataflow_training import validate_model_delivery
    from demiflow.planning.dataflow_place import _ordered_union_material_edges
    owner = object()
    train = Dataset(ItemsSource(({'x': 'train'},)), LogicalPlan(), owner)
    holdout = Dataset(ItemsSource(({'x': 'holdout'},)), LogicalPlan(), owner)
    fit = train.fit(recipe=recipe())
    first = holdout.map_batches(fit.select(steps=[2]))
    second = holdout.map_batches(fit.select(steps=[4]))
    graph, physical = placed(first.union(second, ordered=True))
    required = _ordered_union_material_edges(graph, physical.sources)
    ordered = [e for e in physical.exchanges if e.edge_id in required]
    assert ordered and all(e.mode == 'finite_sealed' for e in ordered)
    assert validate_model_delivery(physical)


def test_fixed_training_reference_keeps_zero_row_participants_and_completion_proof(tmp_path):
    import lance
    import pyarrow as pa
    from demiflow.data.sources import LanceSource
    from demiflow.lance.model import LanceScanSpec
    from demiflow.planning.dataflow_training import reference_only_sources
    from demiflow.planning.dataflow_place import validate_whole_completion_bounds
    path = str(tmp_path / 'train.lance')
    fixed = lance.write_dataset(pa.table({'x': ['train']}), path)
    owner = object()
    train = Dataset(LanceSource(LanceScanSpec(path, version=fixed.version)), LogicalPlan(), owner)
    holdout = Dataset(ItemsSource(({'x': 'holdout'},)), LogicalPlan(), owner)
    graph, physical = placed(holdout.map_batches(train.fit(recipe=recipe()).select(steps=[2])))
    references = reference_only_sources(graph)
    assert len(references) == 1
    assert not references.intersection(occ for stage in physical.stages for occ in stage.occurrences)
    assert not references.intersection(split.source_id for split in physical.splits)
    assert references <= {source.source_id for source in physical.sources}
    validate_whole_completion_bounds(graph, physical)
