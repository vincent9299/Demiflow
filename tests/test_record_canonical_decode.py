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


def test_validation_checks_original_shell_and_payload_without_refreezing_arrays(monkeypatch):
    import numpy as np
    from demiflow.execution.contracts import array_values
    from test_runtime_v3_x import make_record, make_bounds
    record = make_record({'array': np.arange(16, dtype='int32'), 'nested': [[1, 2], [3]]})
    bounds = make_bounds()
    raw = codec.encode_document(record, bounds)
    def no_copy(*args, **kwargs):
        pytest.fail('Validation froze an array that nobody consumes')
    monkeypatch.setattr(array_values, 'freeze_array', no_copy)
    assert codec.validate_record_document(raw, record_id=record.record_id,
        sequence=record.sequence, bounds=bounds) is None
    with pytest.raises(DataflowError):
        codec.validate_record_document(raw, record_id='bad', sequence=0, bounds=bounds)
    with pytest.raises(DataflowError):
        codec.validate_record_document(raw, record_id=record.record_id, sequence=-1, bounds=bounds)
    document = codec._codec_loads(raw)
    document['eb'] += 1
    with pytest.raises(DataflowError, match='size mismatch'):
        codec.validate_record_document(codec._codec_dumps(document),
            record_id=record.record_id, sequence=0, bounds=bounds)


@pytest.mark.parametrize('change', ['whitespace', 'order', 'escaped_metadata', 'false_size', 'oversize'])
def test_raw_payload_size_subtraction_never_accepts_noncanonical_document(change):
    from dataclasses import replace
    from test_runtime_v3_x import make_record, make_bounds
    bounds = make_bounds()
    record = make_record({'value': 'x'*256}, source_position={'origin': '雪', 'next': 1})
    raw = codec.encode_document(record, bounds)
    if change == 'whitespace':
        raw = raw.replace(b',"', b', "', 1)
    elif change == 'order':
        document = codec._codec_loads(raw)
        import json
        raw = json.dumps(dict(reversed(tuple(document.items()))), ensure_ascii=False,
                         separators=(',', ':')).encode()
    elif change == 'escaped_metadata':
        raw = raw.replace('雪'.encode(), b'\\u96ea')
    elif change == 'false_size':
        document = codec._codec_loads(raw)
        document['eb'] += 1
        raw = codec._codec_dumps(document)
    else:
        bounds = replace(bounds, max_row_bytes=128)
    for function in (codec.decode_document, codec.validate_record_document):
        with pytest.raises(DataflowError):
            function(raw, record_id=record.record_id, sequence=0, bounds=bounds)


def test_decoded_record_defers_unused_body_measurements_but_keeps_exact_byte_fact(monkeypatch):
    from test_runtime_v3_x import make_record, make_bounds
    bounds = make_bounds()
    record = make_record({'text': '雪\n', 'values': [1, 2, None]})
    raw = codec.encode_document(record, bounds)
    def unused(*args, **kwargs):
        pytest.fail('Decoding eagerly measured a body before any consumer requested it')
    with monkeypatch.context() as patch:
        patch.setattr(codec, '_typed_shape', unused)
        decoded = codec.decode_document(raw, record_id=record.record_id, sequence=0, bounds=bounds)
        assert codec.validate_record_document(raw, record_id=record.record_id, sequence=0, bounds=bounds) is None
    assert decoded._body_facts.typed_bytes == record.encoded_bytes
    assert decoded._body_facts.typed_workspace_bytes is None
    assert codec.encode_document(decoded, bounds) == raw
