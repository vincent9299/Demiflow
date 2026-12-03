"""Discover original linear regions without claiming cross-owner admission."""
from dataclasses import replace
from types import SimpleNamespace

from demiflow.data.dataset import Dataset
from demiflow.data.plan import LogicalPlan
from demiflow.data.sources import ItemsSource
from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileInputs
from demiflow.execution.contracts.dataflow import ActionRequest, DataflowGraph, GraphEdge, SourceSnapshot
from demiflow.execution.contracts.dataflow_codec import compute_graph_digest
from demiflow.execution.sources.snapshots import _split
from demiflow.planning.dataflow_chunks import _domain, _linear_source_domains
from demiflow.planning.dataflow_compile import _Capture, _hash, validate_graph
from demiflow.planning.dataflow_place import partition_stages
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from test_module_04_layouts import compiled


def _rows(first, owner):
    return Dataset(ItemsSource(({'id': first}, {'id': first + 1})), LogicalPlan(), owner)


def _facts(graph, stages, *, split_count=1):
    snapshots = tuple(SourceSnapshot(source, 'items', {'count': 2}, True, 'seek', None)
                      for source in graph.sources)
    splits = tuple(_split(source, {'partition': index, 'start': index if split_count == 2 else 0,
                        'end': index + 1 if split_count == 2 else 2}, {'index': 0},
                        estimated_bytes=None, required_domain='local')
                   for source in graph.sources for index in range(split_count))
    return graph, stages, snapshots, splits, {source: 'local' for source in graph.sources}


def _two_paths(*, opaque_second=False):
    owner = object()
    first = _rows(0, owner).select_columns(['id'])
    second = _rows(10, owner)
    second = second.map(lambda row: row) if opaque_second else second.select_columns(['id'])
    policy, bounds = resolve_runtime_policy({}, {}, provider='local')
    request = ActionRequest('run', first._source, first._plan, {}, None, (), 'local',
                            SimpleNamespace(action_id='m04-domains'))
    capture = _Capture(request, bounds, CompileInputs())
    paths, terminals = [], []
    for index, dataset in enumerate((first, second)):
        start = len(capture.nodes)
        producer = capture.capture_chain(dataset._source, dataset._plan, (str(index),))
        terminal = capture.capture_terminal(producer)
        terminals.append(capture.nodes[terminal].occurrence_id)
        paths.append(tuple(node.occurrence_id for node in capture.nodes[start:]))
    nodes = tuple(capture.nodes)
    edges = tuple(GraphEdge(_hash(['dataflow-edge-v3', nodes[p].occurrence_id, op,
                                  nodes[c].occurrence_id, ip]), nodes[p].occurrence_id,
                            op, nodes[c].occurrence_id, ip) for p, op, c, ip in capture.edges)
    graph = DataflowGraph(schema='demiflow.dataflow_graph.v3', action_id=request.action.action_id,
                          dag_id='0' * 64, nodes=nodes, edges=edges,
                          sources=tuple(node.occurrence_id for node in nodes if node.kind == 'source'),
                          terminals=tuple(terminals))
    graph = replace(graph, dag_id=compute_graph_digest(graph))
    validate_graph(graph, bounds=bounds)
    return _facts(graph, partition_stages(graph, policy=policy, bounds=bounds)), tuple(paths)


def test_disjoint_paths_keep_original_ids_and_all_source_split_membership():
    args, originals = _two_paths()
    paths = _linear_source_domains(*args)
    assert paths == originals
    assert not set(paths[0]) & set(paths[1])
    assert _domain(*args) is None  # old whole-graph owner proofs cannot admit these yet
    graph, _, _, stages = compiled(_rows(0, object()).select_columns(['id']))
    split_args = _facts(graph, stages, split_count=2)
    assert _linear_source_domains(*split_args) == (tuple(node.occurrence_id for node in graph.nodes),)
    assert len(split_args[3]) == 2
    assert _domain(*split_args) is None  # discovery does not erase the launch constraint
    assert _domain(*_facts(graph, stages)) == tuple(node.occurrence_id for node in graph.nodes)


def test_unknown_callback_excludes_only_its_own_structural_path():
    args, originals = _two_paths(opaque_second=True)
    assert _linear_source_domains(*args) == originals[:1]


def test_paths_cannot_swallow_a_shared_complete_input_boundary():
    owner = object()
    ds = _rows(0, owner).select_columns(['id']).union(_rows(10, owner).select_columns(['id']))
    graph, _, _, stages = compiled(ds)
    assert _linear_source_domains(*_facts(graph, stages)) == ()


def test_shared_physical_owner_cannot_be_split_across_independent_domains():
    args, _ = _two_paths()
    graph, stages, snapshots, splits, domains = args
    first, second = (next(stage for stage in stages if source in stage.occurrences)
                     for source in graph.sources)
    fused = replace(first, occurrences=first.occurrences + second.occurrences)
    stages = tuple(fused if stage is first else stage for stage in stages if stage is not second)
    assert _linear_source_domains(graph, stages, snapshots, splits, domains) == ()
