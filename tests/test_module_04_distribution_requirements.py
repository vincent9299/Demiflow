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
    with pytest.raises(DataflowError, match='input distribution|original.*partitions'):
        plan_exchanges(graph, stages, policy=policy, bounds=bounds, exchange_overrides=overrides)


def test_single_owner_keyed_input_keeps_legal_forward_route():
    graph, policy, bounds, stages = compiled(
        dataset().reduce_by_key('k', lambda state, row: row), default_partitions=1)
    stages, exchanges = plan_exchanges(graph, stages, policy=policy, bounds=bounds)
    overrides = tuple(replace(edge, routing='forward', keys=(), distribution=None) for edge in exchanges)
    _, selected = plan_exchanges(graph, stages, policy=policy, bounds=bounds, exchange_overrides=overrides)
    assert all(edge.routing == 'forward' and edge.distribution.kind == 'single' for edge in selected)


@pytest.mark.parametrize('side', ['producer', 'consumer'])
@pytest.mark.parametrize('mutation', ['missing', 'reordered'])
def test_unspecified_distribution_still_requires_every_original_partition(side, mutation):
    graph, policy, bounds, stages = compiled(dataset().select_columns(['k']), default_partitions=4)
    stages, exchanges = plan_exchanges(graph, stages, policy=policy, bounds=bounds)
    original = exchanges[0]
    values = getattr(original, side + '_partitions')
    assert len(values) == 4
    changed = replace(original, routing='rebalance', distribution=None,
                      **{side + '_partitions': values[:1] if mutation == 'missing' else values[::-1]})
    with pytest.raises(DataflowError, match='original.*partitions'):
        plan_exchanges(graph, stages, policy=policy, bounds=bounds,
                       exchange_overrides=(changed, *exchanges[1:]))


def _planned(ds):
    graph, policy, bounds, stages = compiled(ds, default_partitions=4)
    stages, channels = plan_exchanges(graph, stages, policy=policy, bounds=bounds)
    return graph, stages, channels


@pytest.mark.parametrize('how', ['inner', 'left', 'semi', 'anti'])
def test_reuse_only_matching_relational_buckets(how):
    from demiflow import data
    from demiflow.execution.contracts.operator_routes import operator_route_targets
    a, b, c = (data.from_items([{'k': 1, name: i}]) for i, name in enumerate('abc'))
    graph, stages, channels = _planned(a.join(b, on='k', how=how).join(c, on='k'))
    joins = {n.occurrence_id for n in graph.nodes if n.kernel.kind == 'join'}
    logical, = [e for e in graph.edges if {e.producer, e.consumer} == joins]
    edge, = [e for e in channels if e.edge_id == logical.edge_id]
    assert edge.routing == 'forward' and edge.keys == () and edge.mode == 'finite_sealed'
    assert '/forward:reuse_hash' in edge.reason
    assert edge.distribution.kind == 'hash' and edge.distribution.keys == ('k',)
    assert edge.distribution.order == 'none'
    assert sum(e.routing == 'hash' for e in channels) == 3
    assert len(edge.consumer_partitions) == len(edge.producer_partitions) == 4
    for p, c in zip(edge.producer_partitions, edge.consumer_partitions):
        assert operator_route_targets(edge, p) == (c,)


@pytest.mark.parametrize('second,expected', [
    (lambda a, b: a.join(b, on=['k', 'v']), 'forward'),
    (lambda a, b: a.join(b, on=['v', 'k']), 'hash'),
    (lambda a, b: a.join(b, on='k'), 'hash'),
    (lambda a, b: a.map(lambda r: r).join(b, on=['k', 'v']), 'hash'),
    (lambda a, b: a.rename_columns({'k': 'x'}).join(b, on=['x', 'v']), 'hash'),
])
def test_join_checks_exact_key_order_and_lineage(second, expected):
    from demiflow import data
    a, b, c = (data.from_items([{'k': i, 'v': 1, name: i}]) for i, name in enumerate('abc'))
    graph, _, channels = _planned(second(a.join(b, on=['k', 'v']), c))
    by_id = {e.edge_id: e for e in channels}
    selected, = [by_id[e.edge_id] for e in graph.edges if e.input_port == 'left' and e.producer not in graph.sources]
    assert selected.routing == expected


def test_both_inputs_can_reuse_and_old_claims_are_verified_as_one_graph():
    from types import SimpleNamespace
    from demiflow import data
    from demiflow.planning.dataflow_distribution import validate_layouts, infer_layouts
    a, b, c, d = (data.from_items([{'k': 1, name: i}]) for i, name in enumerate('abcd'))
    graph, stages, channels = _planned(a.join(b, on='k').join(c.join(d, on='k'), on='k'))
    links = {e.edge_id for e in graph.edges if e.input_port in ('left', 'right')
             and e.producer not in graph.sources}
    assert len(links) == 2 and all(e.routing == 'forward' for e in channels if e.edge_id in links)
    validate_layouts(graph, SimpleNamespace(stages=stages, exchanges=channels))

    original = tuple(replace(e, routing='hash', keys=('k',), distribution=None)
                     if e.edge_id in links else e for e in channels)
    outputs, routed, _ = infer_layouts(graph, stages, original, _legacy_joins=True)
    legacy = tuple(replace(s, output_distributions={o: outputs[o] for o in s.occurrences}) for s in stages)
    original = tuple(replace(e, distribution=routed[e.edge_id]) for e in original)
    validate_layouts(graph, SimpleNamespace(stages=legacy, exchanges=original))
    with pytest.raises(DataflowError, match='input distribution'):
        validate_layouts(graph, SimpleNamespace(stages=legacy, exchanges=channels))
    changed = next(i for i, (new, old) in enumerate(zip(stages, legacy)) if new != old)
    mixed = (*legacy[:changed], stages[changed], *legacy[changed + 1:])
    with pytest.raises(DataflowError, match='Stage layout'):
        validate_layouts(graph, SimpleNamespace(stages=mixed, exchanges=original))
