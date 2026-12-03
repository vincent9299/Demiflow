"""Explicit graph readers project their own router bucket, without dropping others."""
from dataclasses import replace
from types import SimpleNamespace

import pytest

from demiflow.data.plan import CallableSpec, LogicalPlan, MapOp
from demiflow.data.sources import ItemsSource
from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileAction, CompileInputs
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.planning.dataflow_compile import lower_action
from demiflow.planning.dataflow_distribution import bind_layouts, infer_layouts, validate_layouts
from demiflow.planning.dataflow_graph_adapter import (
    specialize_graph_exchanges, specialize_graph_stages, translate_graph,
)
from demiflow.planning.dataflow_place import partition_stages, plan_exchanges
from demiflow.planning.dataflow_policy import resolve_runtime_policy


def identity(row):
    return row


def candidate():
    repeated = MapOp(CallableSpec(identity))
    source = translate_graph({'source': ItemsSource(({'x': 1},)),
        'ancestor': {'plan': LogicalPlan((repeated, repeated))},
        'targets': [{'reader_id': reader, 'plan': LogicalPlan()} for reader in ('left', 'right')],
        'routing': 'broadcast'})
    policy, bounds = resolve_runtime_policy({}, {}, provider='local')
    request = CompileAction(kind='materialize', source=source, plan=LogicalPlan(),
                            arguments={'graph': source.declaration}, action_id='router-projection')
    graph = lower_action(request, bounds=bounds, inputs=CompileInputs()).graph
    stages = specialize_graph_stages(graph, partition_stages(graph, policy=policy, bounds=bounds),
                                    policy=policy, bounds=bounds)
    stages, exchanges = plan_exchanges(graph, stages, policy=policy, bounds=bounds)
    return graph, stages, specialize_graph_exchanges(graph, stages, exchanges, bounds=bounds)


def test_original_router_reader_projection_is_valid():
    graph, stages, exchanges = candidate()
    outputs, routed, selected = infer_layouts(graph, stages, exchanges)
    router = next(node for node in graph.nodes if 'graph_route' in node.kernel.configuration)
    branches = {edge.edge_id for edge in graph.edges if edge.producer == router.occurrence_id}
    assert {edge.producer_partitions for edge in selected if edge.edge_id in branches} == {('left',), ('right',)}
    observed = next(node for node in graph.nodes if 'graph_literal_prefix' in node.kernel.configuration)
    prefix = observed.kernel.configuration['graph_literal_prefix']
    assert len(prefix) == 3 and len(set(prefix)) == 3
    stages, selected = bind_layouts(graph, stages, selected)
    validate_layouts(graph, SimpleNamespace(stages=stages, exchanges=selected))


def test_graph_reader_cannot_borrow_another_router_bucket():
    graph, stages, exchanges = candidate()
    router = next(node.occurrence_id for node in graph.nodes if 'graph_route' in node.kernel.configuration)
    branch = next(edge for edge in graph.edges if edge.producer == router)
    original = next(edge for edge in exchanges if edge.edge_id == branch.edge_id)
    wrong = ('right',) if original.producer_partitions == ('left',) else ('left',)
    with pytest.raises(DataflowError, match='original producer'):
        infer_layouts(graph, stages, tuple(replace(edge, producer_partitions=wrong)
            if edge.edge_id == branch.edge_id else edge for edge in exchanges))


@pytest.mark.parametrize('change', ['reader_all_buckets', 'route'])
def test_final_layout_retains_original_graph_routing(change):
    graph, stages, exchanges = candidate()
    router = next(node.occurrence_id for node in graph.nodes if 'graph_route' in node.kernel.configuration)
    if change == 'reader_all_buckets':
        selected = next(edge.edge_id for edge in graph.edges if edge.producer == router)
        exchanges = tuple(replace(edge, producer_partitions=('left', 'right'))
                          if edge.edge_id == selected else edge for edge in exchanges)
    else:
        selected = next(edge.edge_id for edge in graph.edges if edge.consumer == router)
        exchanges = tuple(replace(edge, routing='rebalance')
                          if edge.edge_id == selected else edge for edge in exchanges)
    # Consistent derived distribution facts alone do not prove that the route
    # still implements the declared broadcast and each named reader branch.
    stages, exchanges = bind_layouts(graph, stages, exchanges)
    with pytest.raises(DataflowError, match='declared graph routing'):
        validate_layouts(graph, SimpleNamespace(stages=stages, exchanges=exchanges))
