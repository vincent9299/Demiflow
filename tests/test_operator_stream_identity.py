from collections import UserDict
from itertools import permutations
from types import MappingProxyType

import pytest

from demiflow.execution.contracts.operator_checkpoint import operator_stream_id
from demiflow.execution.contracts.recovery_contract import identity, RecoveryContractError
from demiflow.execution.contracts.dataflow_errors import DataflowError


def stream():
    return dict(producer_unit_id='a'*64, edge_id='out', output_port='main',
                target_partition='p0', route_epoch=0)


@pytest.mark.parametrize('epoch', [0, 2**63-1])
@pytest.mark.parametrize('length', [1, 128])
@pytest.mark.parametrize('mapping', [dict, MappingProxyType, UserDict])
def test_boundary_identifiers_keep_exact_original_digest(epoch, length, mapping):
    value = stream()
    value.update(edge_id='Z'*length, output_port='_'*length,
                 target_partition='-'*length, route_epoch=epoch)
    assert operator_stream_id(mapping(value)) == identity(['operator-output-stream-v1', value])


def test_key_order_does_not_change_original_stream_and_every_coordinate_matters():
    value = stream()
    expected = identity(['operator-output-stream-v1', value])
    for order in permutations(value.items()):
        assert operator_stream_id(dict(order)) == expected
    for key, changed in dict(producer_unit_id='b'*64, edge_id='in', output_port='other',
                             target_partition='p1', route_epoch=1).items():
        alternative = dict(value, **{key: changed})
        assert operator_stream_id(alternative) != expected
        assert operator_stream_id(alternative) == identity(['operator-output-stream-v1', alternative])


@pytest.mark.parametrize(('field','value'), [
    ('producer_unit_id', 'A'*64), ('producer_unit_id', 'a'*65),
    ('producer_unit_id', b'a'*64), ('edge_id', ''), ('edge_id', 'x'*129),
    ('edge_id', 'x\n'), ('edge_id', '中文'), ('output_port', 'x"'),
    ('output_port', 'x\\'), ('target_partition', None), ('target_partition', 1),
    ('route_epoch', True), ('route_epoch', -1), ('route_epoch', 2**63), ('route_epoch', 1.0),
])
def test_invalid_streams_still_reject_before_hashing(field, value):
    with pytest.raises(DataflowError):
        operator_stream_id(dict(stream(), **{field:value}))


def test_missing_extra_and_non_mapping_streams_still_reject():
    for value in (None, [], dict(stream(), extra='x'), {'edge_id':'out'}):
        with pytest.raises(DataflowError):
            operator_stream_id(value)


def test_key_and_scalar_subclasses_keep_original_strict_json_rejection():
    class Text(str):
        pass
    value = stream()
    key = next(iter(value))
    value[Text(key)] = value.pop(key)
    with pytest.raises(RecoveryContractError, match='keys'):
        operator_stream_id(value)
    with pytest.raises(DataflowError):
        operator_stream_id(dict(stream(), edge_id=Text('out')))
