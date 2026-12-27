"""Layout transfer uses actual lowered operations and selected bucket ordinals."""
from dataclasses import replace

import pytest

import compile_contract_corpus as corpus
from demiflow import data
from demiflow.execution.contracts.dataflow import Distribution
from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileAction, CompileInputs
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.planning.dataflow_compile import lower_action
from demiflow.planning.dataflow_distribution import infer_output_distribution, routed_distribution
from test_runtime_v3_c import make

P = ('stage-b-bucket-0', 'stage-b-bucket-1')
HASH = Distribution('demiflow.distribution.v1', 'hash', ('a0', 'a1'), ('k',),
                    'relational-key-v1', 'sha256_u64be_mod_v1', 'source_partition')


def node(dataset):
    request = CompileAction(kind='take', source=dataset._source, plan=dataset._plan,
        arguments={'limit': 1}, action_id='distribution')
    graph = lower_action(request, bounds=corpus.bounds(), inputs=CompileInputs()).graph
    return next(n for n in graph.nodes if n.kind == 'transform')


@pytest.mark.parametrize('operation,expected', [
    (lambda ds: ds.filter(corpus.keep), ('hash', ('k',))),
    (lambda ds: ds.select_columns(['k']), ('hash', ('k',))),
    (lambda ds: ds.select_columns(['x']), ('unknown', ())),
    (lambda ds: ds.drop_columns(['x']), ('hash', ('k',))),
    (lambda ds: ds.drop_columns(['k']), ('unknown', ())),
    (lambda ds: ds.rename_columns({'k': '新.键'}), ('unknown', ())),
    (lambda ds: ds.rename_columns({'x': 'k'}), ('unknown', ())),
    (lambda ds: ds.rename_columns({'x': '新.键'}), ('hash', ('k',))),
    (lambda ds: ds.map(corpus.identity), ('unknown', ())),
    (lambda ds: ds.map_batches(corpus.identity, batch_size=4, batch_format='rows'), ('unknown', ())),
])
def test_actual_operator_lineage_preserves_only_proven_hash_keys(operation, expected):
    value = node(operation(data.from_items([{'k': 'a', 'x': 1}])))
    result = infer_output_distribution(value, {'main': HASH}, output_partitions=P)
    assert (result.kind, result.keys) == expected
    assert result.partitions == P
    if result.kind == 'hash':
        assert result.key_encoding_version == 'relational-key-v1'
        assert result.order == 'source_partition'


def test_forward_remaps_ordinals_not_equal_partition_names_and_broadcast_proves_no_hash():
    edge = make('ExchangeSpec', routing='forward', producer_partitions=HASH.partitions,
                consumer_partitions=P)
    forwarded = routed_distribution(HASH, edge, {})
    assert forwarded == replace(HASH, partitions=P)
    assert routed_distribution(HASH, replace(edge, routing='broadcast'), {}).kind == 'unknown'
    assert routed_distribution(HASH, replace(edge, routing='rebalance'), {}).kind == 'round_robin'


def test_wrong_ports_and_unimplemented_range_cannot_invent_layout():
    value = node(data.from_items([{'k': 'a', 'x': 1}]).filter(corpus.keep))
    with pytest.raises(DataflowError, match='all original input'):
        infer_output_distribution(value, {}, output_partitions=P)
    from test_runtime_v3_c import aref
    with pytest.raises(DataflowError, match='Range'):
        infer_output_distribution(value, {'main': replace(HASH, kind='range', boundaries_ref=aref())},
                                  output_partitions=P)


def test_actual_hash_router_uses_the_same_mapping_equality_as_relational_kernels():
    import hashlib
    from demiflow.execution.contracts.record_codec import _encode_payload
    from demiflow.execution.contracts.relational_keys import group_key
    from demiflow.execution.exchange.dataflow_channels import route_record
    from demiflow.execution.exchange.dataflow_state import RoutingCounters
    consumers = tuple('bucket-' + str(i) for i in range(29))
    distribution = replace(HASH, partitions=consumers)
    edge = make('ExchangeSpec', routing='hash', keys=('k',), consumer_partitions=consumers,
                distribution=distribution, mode='memory_incremental', credit_bytes=65536)
    for key in ({'a': 1, 'b': [2, None]}, {'b': [2, None], 'a': 1}, -0.0, 0.0, 1, True, (1,), [1]):
        row = {'k': key}
        record = make('Record', inline=row, encoded_bytes=len(_encode_payload(row, max_bytes=65536)))
        routed, = route_record(record, spec=edge, state=RoutingCounters(values={edge.channel_id: 0}, route_epoch=0))
        expected = int.from_bytes(hashlib.sha256(group_key(row, ('k',)).encode()).digest()[:8], 'big') % len(consumers)
        assert routed.reader_id == consumers[expected]
    assert group_key({'k': {'a': 1, 'b': 2}}, ('k',)) == group_key({'k': {'b': 2, 'a': 1}}, ('k',))
    assert len({group_key({'k': x}, ('k',)) for x in (-0.0, 0.0, 1, True, (1,), [1])}) == 6


def test_forward_route_uses_authenticated_producer_ordinal():
    from demiflow.execution.exchange.dataflow_channels import _route_targets
    edge = make('ExchangeSpec', routing='forward', producer_partitions=('p9', 'p1'),
                consumer_partitions=('c1', 'c9'))
    assert _route_targets(None, spec=edge, ordinal=900, window=1, producer_partition='p9') == ('c1',)
    assert _route_targets(None, spec=edge, ordinal=0, window=1, producer_partition='p1') == ('c9',)
    with pytest.raises(DataflowError, match='original producer'):
        _route_targets(None, spec=edge, ordinal=0, window=1)
    with pytest.raises(DataflowError, match='sealed channel'):
        _route_targets(None, spec=edge, ordinal=0, window=1, producer_partition='foreign')


def test_real_plan_seals_derived_layout_and_rejects_forged_claims(tmp_path):
    from test_checkpoint_work_window import identity_row
    from test_checkpoint_plan_storage import prepared
    from demiflow.planning.dataflow_place import validate_physical_dataflow
    from demiflow.execution.contracts.dataflow_codec import compute_physical_digest
    with prepared(tmp_path, data.range(8).map(identity_row), control_bytes=64 << 20,
                  memory_bytes=1 << 30, scratch_bytes=2 << 30) as (execution, _):
        physical = execution._physical
        assert physical.schema == 'demiflow.physical_dataflow.v9'
        validate_physical_dataflow(execution._graph, physical)
        for stage in physical.stages:
            assert set(stage.output_distributions) == set(stage.occurrences)
            assert stage.instance_resident_bytes + stage.work_buffer_bytes == stage.resident_bytes
        edge = physical.exchanges[0]
        forged = replace(edge, distribution=replace(edge.distribution, order='global'))
        changed = replace(physical, exchanges=(forged, *physical.exchanges[1:]))
        changed = replace(changed, plan_id=compute_physical_digest(changed))
        with pytest.raises(DataflowError, match='Exchange distribution'):
            validate_physical_dataflow(execution._graph, changed)


@pytest.mark.parametrize('first, second', [(('k',), ('k',)), (('k', 'v'), ('k', 'v')), (('k', 'v'), ('v', 'k'))])
def test_redundant_hash_exchange_keeps_distribution_and_required_transport(first, second):
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.planning.dataflow_distribution import infer_layouts
    from test_runtime_v3_e import make_physical
    dataset = data.from_items([{'k': 'a'}]).filter(corpus.keep).filter(corpus.keep)
    request = CompileAction(kind='take', source=dataset._source, plan=dataset._plan,
        arguments={'limit': 1}, action_id='hash-reuse')
    graph = lower_action(request, bounds=corpus.bounds(), inputs=CompileInputs()).graph
    nodes = []
    keys = (first, second, second)
    for i, value in enumerate(graph.nodes):
        if value.kind == 'transform':
            config = thaw_json(value.kernel.configuration)
            facts = dict(config['execution_contract'])
            facts['input_distribution'] = {'main': dict(kind='hash', keys=list(keys[i-1]),
                key_encoding_version='relational-key-v1', partition_function='sha256_u64be_mod_v1')}
            config['execution_contract'] = facts
            value = replace(value, kernel=replace(value.kernel, configuration=config))
        nodes.append(value)
    graph = replace(graph, nodes=tuple(nodes))
    base = make_physical().stages[0]
    stages = tuple(replace(base, stage_id='stage-' + str(i), occurrences=(value.occurrence_id,),
        partitions=(str(i) + '-0', str(i) + '-1'), replica_target=2, replica_max=2)
        for i, value in enumerate(nodes))
    owners = {value.occurrences[0]: value for value in stages}
    channels = tuple(make('ExchangeSpec', edge_id=edge.edge_id, mode='memory_incremental',
        routing='hash', keys=keys[i], producer_partitions=owners[edge.producer].partitions,
        consumer_partitions=owners[edge.consumer].partitions,
        distribution=replace(HASH, keys=keys[i], order='none', partitions=owners[edge.consumer].partitions),
        transport_requirement='same_host_shared') for i, edge in enumerate(graph.edges))
    outputs, routed, selected = infer_layouts(graph, stages, channels, optimize=True)
    # The first hash establishes the layout. Reuse requires the same ordered key vector.
    assert selected[0].routing == 'hash'
    assert selected[1].routing == ('forward' if second == first else 'hash')
    assert selected[1].transport_requirement == 'same_host_shared'
    assert selected[1].distribution == routed[selected[1].edge_id]
    assert selected[1].distribution.kind == 'hash'
    assert selected[1].distribution.partitions == selected[1].consumer_partitions
    _, unchanged, _ = infer_layouts(graph, stages, channels, optimize=False)
    assert routed[selected[1].edge_id] == unchanged[selected[1].edge_id]


def test_stored_join_write_plan_keeps_logical_credit_and_physical_workspace_separate(tmp_path):
    from demiflow.execution.contracts.dataflow import REF_CARRIER
    from demiflow.planning.dataflow_place import partition_stages
    from demiflow.planning.dataflow_budget import minimum_workspace_graph
    from demiflow.lance.model import LanceWriteSpec
    from demiflow.planning.dataflow_place import plan_exchanges
    from demiflow.planning.dataflow_policy import resolve_runtime_policy

    dataset = data.from_items([{'k': 1, 'value': b'payload'}]).join(
        data.from_items([{'k': 1, 'tag': 'a'}]), on='k', how='left')
    dataset = dataset.write(LanceWriteSpec(str(tmp_path / 'out.lance'), mode='create'), mode='create')
    # Bind the actual minimum workspaces before run admission. At this
    # deliberately small ceiling the separate checkpoint owners do not fit.
    policy, bounds = resolve_runtime_policy({'fusion': False}, {
        'memory_bytes': 64 << 20, 'max_row_bytes': 16 << 20, 'max_batch_bytes': 32 << 20}, provider='local')
    request = CompileAction(kind='run', source=dataset._source, plan=dataset._plan,
                            arguments={}, action_id='reference-credit')
    graph = lower_action(request, bounds=bounds, inputs=CompileInputs()).graph
    graph = minimum_workspace_graph(graph, bounds)
    stages = partition_stages(graph, policy=policy, bounds=bounds)
    _, original = plan_exchanges(graph, stages, policy=policy, bounds=bounds, seal_windows=False)
    stages, channels = plan_exchanges(graph, stages, policy=policy, bounds=bounds)
    nodes = {node.occurrence_id: node for node in graph.nodes}
    owners = {occ: stage for stage in stages for occ in stage.occurrences}
    logical = {edge.edge_id: edge for edge in graph.edges}
    reference_edges = []
    for edge, before in zip(channels, original, strict=True):
        link = logical[edge.edge_id]
        producer, consumer = nodes[link.producer], nodes[link.consumer]
        if (producer.kernel.configuration.get('output_carrier') == REF_CARRIER
                and consumer.kernel.configuration.get('input_carrier') == REF_CARRIER):
            reference_edges.append(edge)
            assert edge.credit_bytes == before.credit_bytes
            assert edge.credit_bytes > owners[link.consumer].work_buffer_bytes
        else:
            assert edge.credit_bytes <= min(owners[link.producer].work_buffer_bytes,
                                            owners[link.consumer].work_buffer_bytes)
    assert len(reference_edges) == 2  # Original join → WriteOp → run.
    assert bounds.max_resident_bytes == 64 << 20


def test_relational_key_v1_retains_fixed_original_bytes_and_partition():
    from hashlib import sha256
    from demiflow.execution.contracts.relational_keys import group_key
    raw = group_key({'k': {'b': [2, None], 'a': 1}}, ('k',)).encode()
    assert raw == b'[["d",[[["s","a"],["i",1]],[["s","b"],["l",[["i",2],["n"]]]]]]]'
    digest = sha256(raw).digest()
    assert digest.hex() == '2789e8db169cfe6689ba52c4d1d9b4098a4a94b44280899a6fd6df6182c30a3b'
    assert int.from_bytes(digest[:8], 'big') % 29 == 6


@pytest.mark.parametrize('mutation', ['right_on', 'right_type', 'bucket_order', 'width', 'graph_route'])
def test_join_does_not_invent_a_left_key_proof(mutation):
    from test_module_04_layouts import compiled
    left = data.from_items([{'k': 1}])
    right = data.from_items([{'k': 1, 'other': 1}])
    right_key = 'other' if mutation == 'right_on' else 'k'
    graph, *_ = compiled(left.join(right, on='k', right_on=right_key), default_partitions=2)
    join, = [n for n in graph.nodes if n.kernel.kind == 'join']
    if mutation == 'graph_route':
        from demiflow.execution.contracts.dataflow import thaw_json
        cfg = {**thaw_json(join.kernel.configuration), 'graph_route': {'routing': 'target'}}
        join = replace(join, kernel=replace(join.kernel, configuration=cfg))
    second = replace(HASH, keys=(right_key,))
    if mutation == 'right_type':
        second = replace(second, key_encoding_version='typed-record-v3')
    if mutation == 'bucket_order':
        second = replace(second, partitions=HASH.partitions[::-1])
    if mutation == 'width':
        second = replace(second, partitions=(*HASH.partitions, 'extra'))
    layout = infer_output_distribution(join, {'left': HASH, 'right': second},
                                       output_partitions=HASH.partitions)
    assert layout.kind == 'unknown' and not layout.keys
