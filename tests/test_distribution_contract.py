"""A distribution proves bucket layout, never host placement or authority."""
from dataclasses import asdict, replace
import json

import pytest

from demiflow.execution.contracts.dataflow import Distribution
from demiflow.execution.contracts import dataflow_codec as codec
from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_runtime_v3_c import aref, bounds


def layout(**values):
    fields = dict(schema='demiflow.distribution.v1', kind='hash', partitions=('left-0', 'left-1'),
                  keys=('用户.主键', 'key with space'), key_encoding_version='relational-key-v1',
                  partition_function='sha256_u64be_mod_v1', order='source_partition')
    fields.update(values)
    return Distribution(**fields)


@pytest.mark.parametrize('encoding', ['typed-record-v3', 'relational-key-v1'])
def test_layout_preserves_bucket_order_business_columns_and_encoding(encoding):
    partitions = ['p1', 'p0']
    columns = ['用户.主键', 'key with space']
    value = layout(partitions=partitions, keys=columns, key_encoding_version=encoding)
    partitions.reverse()
    columns.clear()
    assert value.partitions == ('p1', 'p0') and len(value.keys) == 2
    raw = codec.encode_wire(value, type_name='Distribution', bounds=bounds())
    assert json.loads(raw)['schema'] == 'demiflow.runtime_wire.v6'
    assert codec.decode_wire(raw, type_name='Distribution', bounds=bounds()) == value
    codec._validate_payload(json.loads(raw)['payload'], 'Distribution')


@pytest.mark.parametrize('changes', [
    {'schema': 'demiflow.distribution.v0'}, {'kind': 'host'}, {'order': 'guessed'},
    {'partitions': ()}, {'partitions': ('p0', 'p0')}, {'keys': ()}, {'keys': ('x', 'x')},
    {'keys': ('',)}, {'keys': ('x' * 257,)}, {'key_encoding_version': 'same-as-join'},
    {'partition_function': 'python-hash'}, {'boundaries_ref': aref()},
    {'kind': 'unknown'}, {'kind': 'single'}, {'kind': 'round_robin'},
])
def test_invalid_layout_rejected_by_constructor_and_validate_only(changes):
    raw = json.loads(codec.encode_wire(layout(), type_name='Distribution', bounds=bounds()))
    raw['payload'].update(json.loads(json.dumps(changes, default=asdict)))
    with pytest.raises(DataflowError) as typed:
        layout(**changes)
    with pytest.raises(DataflowError) as document:
        codec._validate_payload(raw['payload'], 'Distribution')
    assert typed.value.code == document.value.code == 'INVALID_CONTRACT'


def test_single_requires_one_bucket_and_unknown_never_carries_hash_proof():
    single = layout(kind='single', partitions=('p0',), keys=(),
                    key_encoding_version=None, partition_function=None, order='global')
    with pytest.raises(DataflowError):
        replace(single, partitions=('p0', 'p1'))
    unknown = replace(single, kind='unknown', partitions=('p0', 'p1'), order='none')
    assert codec.decode_wire(codec.encode_wire(unknown, type_name='Distribution', bounds=bounds()),
                             type_name='Distribution', bounds=bounds()) == unknown


def test_closed_wire_range_declaration_does_not_invent_execution_capability():
    value = layout(kind='range', boundaries_ref=aref())
    raw = json.loads(codec.encode_wire(value, type_name='Distribution', bounds=bounds()))
    assert codec.decode_wire_document(raw, type_name='Distribution', bounds=bounds()) == value
    raw['payload']['host_id'] = 'host-1'
    with pytest.raises(DataflowError, match='closed'):
        codec.decode_wire_document(raw, type_name='Distribution', bounds=bounds())
