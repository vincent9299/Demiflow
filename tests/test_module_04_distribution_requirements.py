"""Actual routes must satisfy the consumer's sealed key ownership contract."""
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.planning.dataflow_place import plan_exchanges
from test_module_04_layouts import compiled, dataset


@pytest.mark.parametrize('mutation', ['forward', 'rebalance', 'wrong_key', 'missing_bucket'])
def test_keyed_input_cannot_accept_a_consistent_but_wrong_layout(mutation):
    graph, policy, bounds, stages = compiled(
        dataset().reduce_by_key('k', lambda state, row: row), default_partitions=4)
    stages, exchanges = plan_exchanges(graph, stages, policy=policy, bounds=bounds)
    reducer, = (node for node in graph.nodes if node.kernel.kind == 'reduce')
    edge_id, = (edge.edge_id for edge in graph.edges if edge.consumer == reducer.occurrence_id)
    original = next(edge for edge in exchanges if edge.edge_id == edge_id)
    assert original.routing == 'hash' and original.keys == ('k',)
    assert len(original.consumer_partitions) == 4
    if mutation in ('forward', 'rebalance'):
        changed = replace(original, routing=mutation, keys=(), distribution=None)
    elif mutation == 'wrong_key':
        changed = replace(original, keys=('v',), distribution=None)
    else:
        changed = replace(original, consumer_partitions=original.consumer_partitions[:1], distribution=None)
    overrides = tuple(changed if edge.edge_id == edge_id else edge for edge in exchanges)
    with pytest.raises(DataflowError, match='input distribution'):
        plan_exchanges(graph, stages, policy=policy, bounds=bounds, exchange_overrides=overrides)


def test_single_owner_keyed_input_keeps_legal_forward_route():
    graph, policy, bounds, stages = compiled(
        dataset().reduce_by_key('k', lambda state, row: row), default_partitions=1)
    stages, exchanges = plan_exchanges(graph, stages, policy=policy, bounds=bounds)
    overrides = tuple(replace(edge, routing='forward', keys=(), distribution=None) for edge in exchanges)
    _, selected = plan_exchanges(graph, stages, policy=policy, bounds=bounds, exchange_overrides=overrides)
    assert all(edge.routing == 'forward' and edge.distribution.kind == 'single' for edge in selected)
