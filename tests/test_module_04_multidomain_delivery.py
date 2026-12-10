"""Complete multi-domain compiler proofs against the actual owner implementations."""
import pytest
from dataclasses import replace
from types import SimpleNamespace
from demiflow.data.dataset import Dataset
from demiflow.data.plan import LogicalPlan
from demiflow.data.sources import RangeSource
from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileAction, CompileInputs
from demiflow.execution.contracts.dataflow import DataflowGraph, GraphEdge, HostDescriptor, ArtifactRef
from demiflow.execution.contracts.dataflow_codec import compute_graph_digest
from demiflow.execution.sources.snapshots import snapshot_source, plan_source_splits
from demiflow.planning.dataflow_compile import _Capture, _hash, validate_graph
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from demiflow.planning.dataflow_place import _compile_whole_physical
from demiflow.planning.dataflow_chunks import _compile_chunk_candidate
from demiflow.execution.compiler_support.capabilities import chunk_requirements
from demiflow.execution.contracts.dataflow_codec import compute_physical_digest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.planning.dataflow_chunks import _prove_policies, validate_chunk_candidate
from demiflow.planning.dataflow_place import validate_physical_dataflow


@pytest.fixture(scope='module')
def original():
    return original_domains()


def original_domains(counts=(8, 10, 12), *, opaque_tail=True):
    owner = object()
    datasets = tuple(Dataset(RangeSource(n), LogicalPlan(), owner) for n in counts)
    datasets = tuple(dataset.map(lambda row: row) if opaque_tail and index == len(datasets) - 1
        else dataset.select_columns(['id']) for index, dataset in enumerate(datasets))
    policy, bounds = resolve_runtime_policy({'fusion': False, 'worker_mode': 'thread'},
        {'memory_bytes': 2 * 1024**3, 'max_row_bytes': 128, 'max_batch_bytes': 4096,
         'max_state_bytes': 32 * 1024**2, 'max_control_bytes': 64 * 1024**2}, provider='local')
    request = CompileAction(kind='run', source=datasets[0]._source, plan=datasets[0]._plan,
                            arguments={}, action_id='multi-domain-proof')
    capture = _Capture(request, bounds, CompileInputs())
    terminals, paths = [], []
    for index, dataset in enumerate(datasets):
        start = len(capture.nodes)
        producer = capture.capture_chain(dataset._source, dataset._plan, (str(index),))
        terminal = capture.capture_terminal(producer)
        terminals.append(capture.nodes[terminal].occurrence_id)
        paths.append(tuple(node.occurrence_id for node in capture.nodes[start:]))
    nodes = tuple(capture.nodes)
    edges = tuple(GraphEdge(_hash(['dataflow-edge-v3', nodes[p].occurrence_id, op,
                                  nodes[c].occurrence_id, ip]), nodes[p].occurrence_id,
                            op, nodes[c].occurrence_id, ip) for p, op, c, ip in capture.edges)
    graph = DataflowGraph(schema='demiflow.dataflow_graph.v3', action_id=request.action_id,
        dag_id='0' * 64, nodes=nodes, edges=edges,
        sources=tuple(node.occurrence_id for node in nodes if node.kind == 'source'),
        terminals=tuple(terminals))
    graph = replace(graph, dag_id=compute_graph_digest(graph))
    validate_graph(graph, bounds=bounds)
    snapshots = tuple(snapshot_source(dataset._source,
        action=SimpleNamespace(action_id=graph.action_id), store=None, bounds=bounds,
        source_id=path[0], policy=policy) for dataset, path in zip(datasets, paths))
    splits = tuple(split for dataset, snapshot in zip(datasets, snapshots)
        for split in plan_source_splits(snapshot, dataset._source, target_partitions=1,
                                       bounds=bounds, required_domain='local'))
    hosts = (HostDescriptor('host', 'local', 'test', ('local',),
        {'cpu': 64, 'memory_bytes': 2 * 1024**3}, ('process',), source_domains=('local',),
        online_reclamation_domains=('local',)),)
    domains = {source: 'local' for source in graph.sources}
    whole = _compile_whole_physical(graph, snapshots, splits, policy=policy, hosts=hosts,
        bounds=bounds, constants_ref=constants(graph),
        source_domains=domains, _preserve_chunk_sources=True)
    candidate = _compile_chunk_candidate(graph, whole, hosts=hosts, source_domains=domains)
    assert len(candidate.chunk_policies) == len(counts) - int(opaque_tail)
    return graph, whole, candidate, hosts, domains, paths


def query(graph, physical):
    return chunk_requirements(graph, physical.stages, exchanges=physical.exchanges,
        snapshots=physical.sources, splits=physical.splits, policy=physical.policy,
        bounds=physical.bounds, chunk_policies=physical.chunk_policies)


def test_two_original_domains_and_outside_whole_keep_one_cut_and_all_edges(original):
    graph, whole, physical, _, _, paths = original
    assert physical.sources == whole.sources and physical.splits == whole.splits
    assert [s.partitions for s in physical.stages] == [s.partitions for s in whole.stages]
    assert {p.occurrences for p in physical.chunk_policies.values()} == set(paths[:2])
    outside = {edge.edge_id for edge in graph.edges if edge.producer in paths[2]}
    assert [e for e in physical.exchanges if e.edge_id in outside] == [
        e for e in whole.exchanges if e.edge_id in outside]
    works, overhead, progress = query(graph, physical)
    assert set(overhead.domains) == set(physical.chunk_policies)
    assert set(overhead.whole_units) == {s.stage_id for s in physical.stages
        if set(s.occurrences).intersection(paths[2])}
    assert set(works) == {s.stage_id for s in whole.stages}
    assert physical.residency.checkpoint_workspace_bytes == overhead.memory.additional_bytes > 0
    assert physical.checkpoint_storage_bytes == progress > 0
    assert physical.residency.required_spill_bytes == (progress
        + sum(c.max_pending_chunks*c.max_chunk_spill_bytes for c in physical.chunk_policies.values())
        + sum(e.storage_bytes for e in physical.exchanges if e.chunk_domain_id is None
              and e.mode in ('finite_sealed', 'durable_incremental')))
    validate_physical_dataflow(graph, physical, completion_bound=False)


def test_distinct_domain_windows_never_enlarge_the_other_domain(original):
    graph, whole, before, hosts, domains, _ = original
    first, second = before.chunk_policies.values()
    selected = {first.domain_id:first, second.domain_id:replace(second, max_pending_chunks=3,
        max_chunk_metadata_bytes=before.bounds.max_control_bytes)}
    value = _prove_policies(graph, whole.stages, whole.sources, whole.splits,
        whole.exchanges, whole.residency, selected, policy=whole.policy, bounds=whole.bounds,
        hosts=hosts, source_domains=domains, whole_capture=whole.checkpoint_storage_bytes is not None)
    # The larger window must not borrow from another domain or grow the
    # original grants. Preserve that rejected request, then prove contraction.
    assert value is None
    selected[second.domain_id] = replace(second, max_pending_chunks=1)
    value = _prove_policies(graph, whole.stages, whole.sources, whole.splits,
        whole.exchanges, whole.residency, selected, policy=whole.policy, bounds=whole.bounds,
        hosts=hosts, source_domains=domains, whole_capture=whole.checkpoint_storage_bytes is not None)
    assert value is not None
    policies, progress, stages, exchanges, residency = value
    assert policies[first.domain_id] == first
    assert policies[second.domain_id].max_pending_chunks == 1
    from demiflow.planning.dataflow_distribution import bind_layouts
    stages, exchanges = bind_layouts(graph, stages, exchanges)
    physical = replace(before, stages=stages, exchanges=exchanges, residency=residency,
        chunk_policies=policies, checkpoint_storage_bytes=progress)
    physical = replace(physical, plan_id=compute_physical_digest(physical))
    validate_physical_dataflow(graph, physical, completion_bound=False)
    assert query(graph, physical)[2] == progress


def test_missing_outside_member_proof_is_never_a_zero_cost(original):
    graph, _, physical, *_ = original
    changed = replace(physical, sources=(*physical.sources[:-1],
        replace(physical.sources[-1], kind='materialized')))
    assert query(graph, changed) is None
    with pytest.raises(DataflowError, match='complete owner'):
        validate_chunk_candidate(graph, changed)


@pytest.mark.parametrize('field', ['checkpoint_storage_bytes', 'checkpoint_workspace_bytes'])
def test_global_cut_is_required_once_and_cannot_be_undersealed(original, field):
    graph, _, physical, *_ = original
    if field == 'checkpoint_storage_bytes':
        changed = replace(physical, checkpoint_storage_bytes=physical.checkpoint_storage_bytes-1)
    else:
        changed = replace(physical, residency=replace(physical.residency,
            checkpoint_workspace_bytes=physical.residency.checkpoint_workspace_bytes-1))
    with pytest.raises(DataflowError, match='workspace|storage'):
        validate_chunk_candidate(graph, changed)

from test_module_04_contract_fixtures import constants
