"""Existing legal fusion paths consume the current six-action declarations."""
import pytest

from demiflow.data.dataset import Dataset
from demiflow.data.plan import LogicalPlan
from demiflow.data.sources import ItemsSource
from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileAction, CompileInputs
from demiflow.execution.contracts.dataflow import HostDescriptor
from demiflow.planning.dataflow_compile import lower_action
from demiflow.planning.dataflow_budget import minimum_workspace_graph
from demiflow.planning.dataflow_finite_fusion import fuse_finite_suffix
from demiflow.planning.dataflow_fusion import fuse_single_worker_pipeline
from demiflow.planning.dataflow_place import partition_stages
from demiflow.planning.dataflow_policy import resolve_runtime_policy


@pytest.mark.parametrize('kind,arguments', [
    ('take', {'n': 1}), ('take_all', {'max_rows': 10, 'max_bytes': 1024}),
    ('iter_rows', {}), ('iter_batches', {}), ('materialize', {}), ('run', {}),
])
@pytest.mark.parametrize('finite', [False, True])
def test_current_consumers_keep_legal_synchronous_fusion(kind, arguments, finite):
    dataset = Dataset(ItemsSource(({'k': 1},)), LogicalPlan(), object())
    dataset = dataset.sort('k') if finite else dataset.select_columns(['k'])
    policy, bounds = resolve_runtime_policy({'max_active_workers': 1}, {}, provider='local')
    request = CompileAction(kind=kind, arguments=arguments, source=dataset._source,
                            plan=dataset._plan, action_id='fusion-actions')
    graph = lower_action(request, bounds=bounds, inputs=CompileInputs()).graph
    graph = minimum_workspace_graph(graph, bounds)
    stages = partition_stages(graph, policy=policy, bounds=bounds)
    host = HostDescriptor('host', 'local', 'test', ('local',),
                          {'cpu_millis': 8000, 'memory_bytes': 1 << 30}, ())
    fuse = fuse_finite_suffix if finite else fuse_single_worker_pipeline
    selected = fuse(graph, stages, policy=policy, bounds=bounds, hosts=(host,))
    terminal = next(stage for stage in selected if graph.terminals[0] in stage.occurrences)
    transform = next(node.occurrence_id for node in graph.nodes if node.kind == 'transform')
    assert transform in terminal.occurrences
    assert set(occ for stage in selected for occ in stage.occurrences) == {node.occurrence_id for node in graph.nodes}
    if finite:
        assert not set(terminal.occurrences).intersection(graph.sources)
