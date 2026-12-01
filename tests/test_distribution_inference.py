"""Layout transfer uses actual lowered operations and selected bucket ordinals."""
from dataclasses import replace

import pytest

import compile_contract_corpus as corpus
from demiflow import data
from demiflow.execution.contracts.dataflow import Distribution, ActionRequest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.planning.dataflow_compile import lower_action
from demiflow.planning.dataflow_distribution import infer_output_distribution, routed_distribution
from test_runtime_v3_c import make

P = ('stage-b-bucket-0', 'stage-b-bucket-1')
HASH = Distribution('demiflow.distribution.v1', 'hash', ('a0', 'a1'), ('k',),
                    'relational-key-v1', 'sha256_u64be_mod_v1', 'source_partition')


def node(dataset):
    request = ActionRequest(kind='take', source=dataset._source, plan=dataset._plan,
        arguments={'limit': 1}, sink=None, programs=(),
        action=type('Action', (), {'action_id': 'distribution'})(), provider='local')
    graph = lower_action(request, bounds=corpus.bounds()).graph
    return next(n for n in graph.nodes if n.kind == 'transform')


@pytest.mark.parametrize('operation,expected', [
    (lambda ds: ds.filter(corpus.keep), ('hash', ('k',))),
    (lambda ds: ds.select_columns(['k']), ('hash', ('k',))),
    (lambda ds: ds.select_columns(['x']), ('unknown', ())),
    (lambda ds: ds.drop_columns(['x']), ('hash', ('k',))),
    (lambda ds: ds.drop_columns(['k']), ('unknown', ())),
    (lambda ds: ds.rename_columns({'k': '新.键'}), ('hash', ('新.键',))),
    (lambda ds: ds.map(corpus.identity), ('unknown', ())),
    (lambda ds: ds.add_column('k', corpus.identity), ('unknown', ())),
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
