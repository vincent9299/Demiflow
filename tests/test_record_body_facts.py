"""Measurements belong to frozen bodies; actual owners still admit every shell."""
from dataclasses import fields, replace
from decimal import Decimal
from types import SimpleNamespace
import sys

import numpy as np
import pytest

from demiflow.execution.contracts import record_codec as codec
from demiflow.execution.contracts.dataflow import Record, clone_record, describe_buffer_block, restore_buffer_block
from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_runtime_v3_c import bounds


def record(value, position=None):
    return Record('a' * 64, position or {}, None, value,
                  codec._typed_shape(value, 2**22, need='encoded')[0], 0)


def no_encoding(*args, **kwargs):
    pytest.fail('size-only path encoded a payload or traversed unrequested facts')


@pytest.mark.parametrize('value', [
    {'text': '中文\n"😀', 'payload': b'\0\xff' * 200},
    {'nested': [(1, None), {1, 2}], 'float': float('inf')},
    {'array': np.arange(32, dtype='>i4'), 'decimal': Decimal('12.345')},
])
def test_requested_measurements_preserve_original_bytes_without_encoding(value, monkeypatch):
    expected = codec._encode_payload(value, max_bytes=2**22)
    all_parts = codec._typed_shape(value, 2**22)
    monkeypatch.setattr(codec, '_encode_payload', no_encoding)
    monkeypatch.setattr(codec.base64, 'b64encode', no_encoding)
    from demiflow.execution.sources.source_readers import _encoded_size
    assert _encoded_size(value, max_bytes=2**22) == len(expected) == all_parts[0]
    assert codec._typed_shape(value, 2**22, need='encoded') == (all_parts[0], None, None)
    assert codec._typed_shape(value, 2**22, need='typed') == (all_parts[0], None, all_parts[2])
    # Native measurement does not even compute JSON escape/number strings.
    monkeypatch.setattr(codec, '_json_shape', no_encoding)
    monkeypatch.setattr(codec, '_string_size', no_encoding)
    assert codec._typed_shape(value, 1, need='native') == (None, all_parts[1], None)


def test_frozen_clone_facts_reused_but_each_metadata_and_bound_rechecked(monkeypatch):
    b = bounds(max_row_bytes=16384, max_control_bytes=4096)
    original = record({'body': ['x' * 1000, b'y' * 1000]}, {'offset': 1})
    facts = codec.record_body_facts(original, b, need='native')
    assert facts.typed_bytes is facts.typed_workspace_bytes is None
    held = codec.retained_record_bytes(original, b)
    changed = clone_record(original, record_id='b' * 64, sequence=3,
                           source_position={'offset': 1, 'notes': 'n' * 500})
    assert changed.inline is original.inline and changed._body_facts is facts
    monkeypatch.setattr(codec, '_typed_shape', no_encoding)
    assert codec.retained_record_bytes(changed, b) > held
    with pytest.raises(DataflowError, match='control byte budget'):
        codec.retained_record_bytes(changed, replace(b, max_control_bytes=64))
    with pytest.raises(DataflowError, match='row byte budget'):
        codec.retained_record_bytes(changed, replace(b, max_row_bytes=100))
    replacement = clone_record(original, inline={'different': 2}, encoded_bytes=48)
    assert replacement._body_facts is not facts and replacement._body_facts.native_bytes is None
    with pytest.raises(TypeError):
        Record('c' * 64, {}, None, {'x': 1}, 48, 0, _body_facts=facts)


def test_facts_never_enter_identity_wire_or_checkpoint(monkeypatch):
    from demiflow.execution.contracts.dataflow_codec import _identity_project
    from demiflow.execution.contracts.state_codec import record_fragment
    b = bounds(max_row_bytes=4096, max_resident_bytes=2**20)
    row = record({'x': 'original-body'})
    identity = _identity_project(row)
    before = codec.encode_document(row, b)
    checkpoint = record_fragment(row, max_bytes=2**20)
    facts = codec.record_body_facts(row, b, need='all')
    assert all(v is not None for v in (facts.native_bytes, facts.typed_bytes, facts.typed_workspace_bytes))
    assert '_body_facts' not in {f.name for f in fields(row)}
    monkeypatch.setattr(codec, '_typed_shape', no_encoding)
    assert _identity_project(row) == identity
    assert codec.encode_document(row, b) == before
    assert record_fragment(row, max_bytes=2**20) == checkpoint
    # Real current ownership is re-admitted even when measurements are cached.
    with pytest.raises(DataflowError, match='workspace'):
        codec.encode_document(row, b, resident_bytes=128)


def test_output_record_freezes_then_measures_without_serializing(monkeypatch):
    from demiflow.execution.kernels.dataflow import _output_record
    b = bounds(max_row_bytes=4096)
    value = {'value': [b'bytes', 1], 'array': np.arange(3)}
    expected = codec._encode_payload(value, max_bytes=b.max_row_bytes)
    monkeypatch.setattr(codec, '_encode_payload', no_encoding)
    output = _output_record('a' * 64, {}, value, 0, SimpleNamespace(bounds=b))
    value['value'][1] = 2
    value['array'][0] = 99
    assert output.inline['value'][1] == 1 and output.inline['array'][0] == 0
    assert output.encoded_bytes == output._body_facts.typed_bytes == len(expected)
    assert output._body_facts.native_bytes is output._body_facts.typed_workspace_bytes is None
    monkeypatch.setattr(codec, '_typed_shape', no_encoding)
    assert codec.record_body_facts(output, b, need='encoded').typed_bytes == len(expected)


@pytest.mark.parametrize('need', ['native', 'encoded', 'typed', 'all'])
def test_each_measurement_keeps_closed_types_and_structure_budget(need):
    for bad in (object(), {'x': object()}, np.array([object()], dtype=object)):
        with pytest.raises(DataflowError, match='INVALID_CONTRACT'):
            codec._typed_shape(bad, 2**22, need=need)
    deep = 1
    for _ in range(34):
        deep = [deep]
    for bad in (deep, [0] * 65536):
        with pytest.raises(DataflowError, match='depth/node'):
            codec._typed_shape(bad, 2**22, need=need)


def test_buffer_facts_never_read_large_payload_and_deduplicate_backing(monkeypatch):
    from demiflow.execution.contracts import buffer_layout
    b = bounds(max_row_bytes=2**20, max_resident_bytes=2**22)
    source = (record({'blob': b'a' * 100000, 'vector': np.arange(64)}),)
    block = describe_buffer_block(source, bounds=b)
    assert block is not None
    rows = restore_buffer_block(block.layout, block.buffers, owner=block.owner, bounds=b)
    row = rows[0]
    projected = row.inline.project((('blob', 'payload'),))
    monkeypatch.setattr(buffer_layout.BufferRowRef, '__getitem__', no_encoding)
    monkeypatch.setattr(buffer_layout, 'layout_bytes', no_encoding)
    with pytest.raises(DataflowError, match='structural bounds'):
        codec._typed_shape(row.inline, b.max_row_bytes, need='native', depth=33)
    facts = codec.record_body_facts(row, b, need='all')
    assert facts.typed_bytes == source[0].encoded_bytes
    assert facts.native_bytes >= 100000
    twin = clone_record(row, sequence=1, source_position={'offset': 1})
    combined = codec.retained_records_bytes((row, twin), b)
    individual = codec.retained_record_bytes(row, b) + codec.retained_record_bytes(twin, b)
    assert combined == (individual + sys.getsizeof((row, twin))
                        - row.inline.block.resident_bytes - row.inline.block._layout_resident_bytes)
    projected_record = record(projected)
    assert codec.record_body_facts(projected_record, b, need='encoded').typed_bytes < facts.typed_bytes


def test_frame_join_error_releases_original_document_and_record(monkeypatch):
    b = bounds(max_row_bytes=4096, max_resident_bytes=2**20)
    row = record({'x': 1})
    actual_parts = codec.frame_parts
    saved = []
    def capture(*args, **kwargs):
        result = actual_parts(*args, **kwargs)
        saved.append(result[1])
        return result
    monkeypatch.setattr(codec, 'frame_parts', capture)
    monkeypatch.setattr(codec._RecordFrameParts, '__next__', lambda self: (_ for _ in ()).throw(RuntimeError('actual join failed')))
    with pytest.raises(RuntimeError, match='actual join failed'):
        codec.encode_frame(row, b)
    assert saved[0]._record is saved[0]._raw is saved[0]._suffix is saved[0]._chunks is None


def test_size_only_keeps_original_invalid_utf8_rejection():
    from demiflow.execution.sources.source_readers import _encoded_size
    for value in ({'bad': '\ud800'}, {'\udfff': 1}):
        with pytest.raises(UnicodeEncodeError):
            codec._encode_payload(value, max_bytes=4096)
        with pytest.raises(UnicodeEncodeError):
            _encoded_size(value, max_bytes=4096)


def test_freeze_admission_does_not_reserve_unperformed_encoding():
    value = {'payload': b'x' * 4096}
    b = bounds(max_row_bytes=8192, max_resident_bytes=2**20)
    _, native, _ = codec._typed_shape(value, b.max_row_bytes, need='native')
    assert codec.admit_row_copies(value, b, resident_bytes=2 * native) == native
    row = record(value)
    with pytest.raises(DataflowError, match='workspace'):
        codec.encode_document(row, b, resident_bytes=2 * native)


def test_decode_reuses_authenticated_payload_fact_without_another_size_walk(monkeypatch):
    b = bounds(max_row_bytes=4096, max_resident_bytes=2**20)
    row = record({'payload': b'original-content'})
    raw = codec.encode_document(row, b)
    restored = codec.decode_document(raw, record_id=row.record_id, sequence=0, bounds=b)
    monkeypatch.setattr(codec, '_typed_shape', no_encoding)
    assert codec.record_body_facts(restored, b, need='encoded').typed_bytes == row.encoded_bytes


def test_given_frame_document_rechecks_current_provenance_bound():
    original = bounds(max_row_bytes=4096, max_control_bytes=4096, max_resident_bytes=2**20)
    row = record({'x': 1}, {'provenance': 'z' * 512})
    raw = codec.encode_document(row, original)
    with pytest.raises(DataflowError, match='control byte budget'):
        codec.frame_parts(row, replace(original, max_control_bytes=128), raw=raw)


def test_pending_source_total_updates_at_replacement_and_counts_lazy_fact_growth(monkeypatch):
    from demiflow.execution.sources.source_readers import ItemsReader
    from demiflow.execution.contracts.dataflow import SourceSnapshot
    b = bounds(max_row_bytes=4096)
    reader = ItemsReader(SourceSnapshot('a'*64, 'items', {}, True, 'seek', None),
                         services=SimpleNamespace(bounds=b, store=None, assignment=None))
    reader._literal_rows = SimpleNamespace(retained_bytes=0, buffered_bytes=0)
    reader._opened = True
    row = record({'value': b'x'*100}, {'offset': 0})
    reader._pending_record = row
    before = reader.pending_record_bytes
    expected = codec.retained_record_bytes(row, b)
    assert before == expected and reader.pending_inline_bytes == row._body_facts.native_bytes
    monkeypatch.setattr(codec, 'retained_record_bytes', no_encoding)
    assert reader.pending_record_bytes == before
    codec.record_body_facts(row, b, need='all')
    assert reader.pending_record_bytes > before
    reader.acknowledge_output()
    assert reader.pending_record_bytes == reader.pending_inline_bytes == 0
