"""Fixed primitive types preserve schema decoding and original native checks."""
import base64
from types import SimpleNamespace

import pyarrow as pa
import pytest
from demiflow.execution.contracts import buffer_layout as module
from demiflow.execution.worker.arrow_output import _native_batch_records
from test_runtime_v3_s import make_bounds
from demiflow.execution.contracts.dataflow import Record


def encoded(kind, **kwargs):
    return base64.b64encode(pa.schema([pa.field('value', kind, **kwargs)]).serialize()).decode('ascii')


def test_fixed_types_do_not_parse_again_or_cache_input_schemas(monkeypatch):
    catalog = module._primitive_arrow_types()
    assert len(catalog) == 18
    expected = {key: pa.ipc.read_schema(pa.BufferReader(base64.b64decode(key))).field(0).type
                for key in catalog}
    def forbidden(*args, **kwargs):
        pytest.fail('fixed admitted type was parsed again')
    monkeypatch.setattr(pa.ipc, 'read_schema', forbidden)
    for _ in range(3):
        for key, kind in expected.items():
            assert module._value_arrow_type({'type_schema': key}) == kind
    with pytest.raises(TypeError):
        catalog['new'] = pa.int8()
    assert module._primitive_arrow_types() is catalog


@pytest.mark.parametrize('kind', [pa.timestamp('ns', tz='Asia/Shanghai'), pa.duration('us'),
    pa.decimal128(18, 7), pa.list_(pa.int32()), pa.struct([pa.field('x', pa.string())]), pa.binary(7)])
def test_parameterized_types_keep_exact_original_decoder(monkeypatch, kind):
    before = dict(module._primitive_arrow_types())
    source = encoded(kind)
    calls = []
    original = pa.ipc.read_schema
    def observed(*args, **kwargs):
        calls.append(True)
        return original(*args, **kwargs)
    monkeypatch.setattr(pa.ipc, 'read_schema', observed)
    assert module._value_arrow_type({'type_schema': source}) == kind
    assert calls == [True] and dict(module._primitive_arrow_types()) == before


@pytest.mark.parametrize('kwargs', [{'nullable': False}, {'metadata': {b'custom': b'preserved'}}])
def test_different_primitive_descriptor_uses_original_decoder(monkeypatch, kwargs):
    module._primitive_arrow_types()
    calls = []
    original = pa.ipc.read_schema
    def observed(*args, **kw):
        calls.append(True)
        return original(*args, **kw)
    monkeypatch.setattr(pa.ipc, 'read_schema', observed)
    assert module._value_arrow_type({'type_schema': encoded(pa.int64(), **kwargs)}) == pa.int64()
    assert calls == [True]


def test_fixed_type_lookup_does_not_skip_actual_array_validation():
    bounds = make_bounds(max_resident_bytes=8 << 20)
    batch = pa.record_batch({'text': ['a']})
    records = _native_batch_records(batch, owner=batch, bounds=bounds, admit=lambda _: None,
        make_record=lambda i, row, size: Record('f'*64, {}, None, row, size, i))
    block = records[0].inline.block
    index = next(i for i, node in enumerate(block.layout['values']) if node['kind'] == 'arrow_array')
    node = block.layout['values'][index]
    buffers = list(block.buffers)
    buffers[node['buffer_indices'][2]] = memoryview(b'\xff')
    bad = SimpleNamespace(layout=block.layout, buffers=tuple(buffers), owner=object())
    with pytest.raises(pa.ArrowInvalid):
        module._value(bad, index)
