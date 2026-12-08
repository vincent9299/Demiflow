"""Canonical validation must survive eliminating a second complete typed tree."""
from copy import deepcopy
from datetime import datetime, timezone
from decimal import Decimal

import pytest

from demiflow.execution.contracts import record_codec as codec
from demiflow.execution.contracts.dataflow_errors import DataflowError


def reference_accepts(node):
    try:
        decoded = codec._decode_value(node)
        return codec._same_codec_tree(codec._encode_value(decoded), node)
    except (DataflowError, ValueError, TypeError, OverflowError):
        return False


@pytest.mark.parametrize('value', [
    {'ordered': [1, True, None, '雪', float('nan')], 'tuple': (-0.0, 3.5)},
    {'bytes': b'\x00\xff', 'set': {(1, 'a'), (2, 'b')}},
    {'decimal': Decimal('1.20'), 'time': datetime(2026, 12, 8, tzinfo=timezone.utc)},
    frozenset({False, 'x', (4, 5)}),
])
def test_nested_canonical_values_and_unknown_fields_match_original_roundtrip(value):
    original = codec._encode_value(value)
    for node in (original, {**deepcopy(original), 'unexpected': 0}):
        if reference_accepts(node):
            decoded = codec._decode_value(node, _canonical=True)
            assert codec._same_codec_tree(codec._encode_value(decoded), node)
        else:
            with pytest.raises(DataflowError):
                codec._decode_value(node, _canonical=True)


@pytest.mark.parametrize('node', [
    {'t': 'bytes', 'v': 'Zh=='},  # Nonzero unused base64 bits normalize to Zg==.
    {'t': 'bytes', 'v': 'Zg==='},
    {'t': 'map', 'v': [['x', {'t': 'int', 'v': 1}], ['x', {'t': 'int', 'v': 2}]]},
    {'t': 'set', 'v': [{'t': 'int', 'v': 2}, {'t': 'int', 'v': 1}]},
    {'t': 'set', 'v': [{'t': 'bool', 'v': True}, {'t': 'int', 'v': 1}]},
    {'t': 'tuple', 'v': [{'t': 'float', 'v': 1}]},
    {'t': 'list', 'v': [{'t': 'null', 'v': None}]},
    {'t': 'frozenset', 'v': [{'t': 'list', 'v': []}]},
])
def test_nested_normalization_type_order_and_duplicate_failures_still_reject(node):
    wrapped = {'t': 'map', 'v': [['payload', {'t': 'list', 'v': [node]}]]}
    assert not reference_accepts(wrapped)
    with pytest.raises(DataflowError):
        codec._decode_value(wrapped, _canonical=True)


def test_numpy_dtype_aliases_and_payload_bits_keep_original_canonical_checks():
    import numpy as np
    for value in (np.arange(12, dtype='>i4').reshape(3, 4), np.float64(-0.0), np.zeros((0, 3))):
        node = codec._encode_value(value)
        assert reference_accepts(node)
        assert codec._same_codec_tree(codec._encode_value(codec._decode_value(node, _canonical=True)), node)
    node = codec._encode_value(np.arange(4, dtype='int32'))
    node['dtype'] = 'int32'
    assert not reference_accepts(node)
    with pytest.raises(DataflowError, match='canonical'):
        codec._decode_value({'t': 'tuple', 'v': [node]}, _canonical=True)
