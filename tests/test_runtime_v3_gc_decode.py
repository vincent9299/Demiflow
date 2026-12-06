"""Collector decode admission must hold before any Python JSON expansion."""
import json
from dataclasses import replace
from types import SimpleNamespace

import pytest

from demiflow.execution.storage.gc import _Trace
from demiflow.execution.contracts.errors import UnprovenGC


def trace(*, memory=1024 * 1024, depth=64):
    value = object.__new__(_Trace)
    value.bounds = SimpleNamespace(max_resident_bytes=memory, max_depth=depth)
    value.workspace_bytes = memory
    calls = []
    value.check = lambda: calls.append(True)
    return value, calls


@pytest.mark.parametrize('value', [
    {'digest': 'a' * 64, 'size_bytes': 12, 'key': 'a' * 64},
    {'rows': [None, True, -0.0, {'text': 'escaped \\" : [ { 中文'}]},
    ['state', ['record', 'id', 1, '{"nested":{"a":[1,2]}}']],
])
def test_small_original_carriers_decode_without_changing_values_or_scan_steps(value):
    reader, calls = trace()
    raw = json.dumps(value, ensure_ascii=False).encode()
    assert reader.decode(raw) == value
    assert calls == [True]


def test_punctuation_inside_a_string_uses_original_scan_when_bound_is_conservative():
    reader, calls = trace(memory=1024 * 1024)
    value = {'text': '[{,:' * 2048}
    assert reader.decode(json.dumps(value).encode()) == value
    assert calls == [True]


@pytest.mark.parametrize('raw,memory,depth', [
    (b'[0,0,0,0,0]', 4096, 64),  # raw bytes fit, container expansion does not
    (b'[' * 9 + b'0' + b']' * 9, 1024 * 1024, 8),
    (b'"' + b'a' * 1024 + b'"', 4096, 64),
])
def test_excess_workspace_or_depth_is_rejected_before_json_allocation(monkeypatch, raw, memory, depth):
    reader, _ = trace(memory=memory, depth=depth)
    def forbidden(*args, **kwargs):
        pytest.fail('collector decoded before proving its original memory/depth budget')
    monkeypatch.setattr(json, 'loads', forbidden)
    with pytest.raises(UnprovenGC):
        reader.decode(raw)


def test_large_carrier_retains_original_periodic_scan_steps():
    reader, calls = trace(memory=4 * 1024 * 1024)
    raw = b'"' + b'a' * 65536 + b'"'
    assert reader.decode(raw) == 'a' * 65536
    assert calls == [True, True]


@pytest.mark.parametrize('raw,memory,depth', [
    (b'[' + b'0,' * 1000 + b'0]', 4096, 64),
    (b'[' * 9 + b'0' + b']' * 9, 1024 * 1024, 8),
])
def test_typed_kernel_trace_admits_shape_before_json_allocation(monkeypatch, raw, memory, depth):
    reader, _ = trace(memory=memory, depth=depth)
    def forbidden(*args, **kwargs):
        pytest.fail('kernel trace decoded before checking its original workspace')
    monkeypatch.setattr(json, 'loads', forbidden)
    with pytest.raises(UnprovenGC):
        reader.decode_kernel_image(raw)


def test_short_carrier_cannot_skip_original_scan_deadline():
    reader, _ = trace()
    def expired():
        raise UnprovenGC('original deadline')
    reader.check = expired
    with pytest.raises(UnprovenGC, match='original deadline'):
        reader.decode(b'{"ref":1}')


@pytest.mark.parametrize('raw', [b'{"ref":}', b'[{]', b'{"a":"unfinished'])
def test_invalid_short_json_remains_invalid(raw):
    reader, _ = trace()
    with pytest.raises(ValueError):
        reader.decode(raw)


def test_typed_closure_accounts_actual_members_and_reports_exhaustion_as_budget(tmp_path):
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.storage.gc import material_closure_members
    from test_runtime_v3_artifact_accounting import store_fixture
    from test_runtime_v3_published_gc import put

    with store_fixture(tmp_path) as (run, store, _):
        refs = tuple(put(store, f'leaf-{index}'.encode()) for index in range(40))
        bounds = replace(store._bounds, max_state_bytes=64 * 1024)
        assert material_closure_members(run, bounds, refs + refs) == refs
        with pytest.raises(DataflowError, match='retained metadata workspace') as exhausted:
            material_closure_members(run, replace(bounds, max_state_bytes=2048), refs)
        assert exhausted.value.code == 'BUDGET_EXCEEDED'

        missing = replace(refs[0], digest='a' * 64, key='a' * 64)
        with pytest.raises(DataflowError) as invalid:
            material_closure_members(run, bounds, (missing,))
        assert invalid.value.code == 'CORRUPT_ARTIFACT'

        reader = _Trace(run.journal, replace(bounds, max_state_bytes=512), typed_roots=True)
        with pytest.raises(UnprovenGC, match='retained metadata workspace'):
            reader.add(refs[0])
        assert not (reader.refs or reader.sizes or reader.pending or reader._strings)


@pytest.mark.parametrize('with_material', [False, True])
def test_record_closure_uses_original_frame_bound_and_keeps_materials(tmp_path, with_material):
    from demiflow.execution.contracts.dataflow import Record
    from demiflow.execution.contracts.record_codec import row_bytes, frame_parts, line_limit
    from demiflow.execution.storage.gc import material_closure_members
    from demiflow.execution.storage.segments import RECORDS_MEDIA, MATERIAL_RECORDS_MEDIA
    from test_runtime_v3_artifact_accounting import store_fixture
    from test_runtime_v3_published_gc import put
    with store_fixture(tmp_path) as (run, store, _):
        bounds = replace(store._bounds, max_row_bytes=4096, max_batch_bytes=8192,
                         max_control_bytes=2048, max_resident_bytes=1024**2)
        row = {'value':'"\\' * 1000}
        material = put(store, b'original typed material') if with_material else None
        record = Record('a'*64, {'source':'original'}, None, row,
                        row_bytes(row, max_bytes=4096), 0,
                        material_refs=() if material is None else (material,))
        size, parts = frame_parts(record, bounds)
        raw = b''.join(parts)
        assert size == len(raw) and bounds.max_batch_bytes < len(raw) < line_limit(bounds)
        ref = put(store, raw, MATERIAL_RECORDS_MEDIA if with_material else RECORDS_MEDIA)
        members = material_closure_members(run, bounds, (ref,))
        assert set(members) == ({ref, material} if with_material else {ref})
        assert b''.join(store.read(ref, max_bytes=ref.size_bytes)) == raw


@pytest.mark.parametrize('limit', ['frame', 'resident'])
@pytest.mark.parametrize('terminated', [False, True])
def test_record_closure_rejects_oversize_line_before_decode(tmp_path, monkeypatch, limit, terminated):
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.contracts.record_codec import line_limit
    from demiflow.execution.storage.gc import material_closure_members
    from demiflow.execution.storage.segments import RECORDS_MEDIA
    from test_runtime_v3_artifact_accounting import store_fixture
    from test_runtime_v3_published_gc import put
    with store_fixture(tmp_path) as (run, store, _):
        bounds = replace(store._bounds, max_row_bytes=4096, max_batch_bytes=8192,
                         max_control_bytes=2048, max_resident_bytes=1024**2)
        if limit == 'resident':
            bounds = replace(bounds, max_resident_bytes=128*1024)
        maximum = line_limit(bounds) if limit == 'frame' else bounds.max_resident_bytes//16
        ref = put(store, b'"'+b'x'*maximum+b'"'+(b'\n' if terminated else b''), RECORDS_MEDIA)
        monkeypatch.setattr(_Trace, 'decode', lambda *a: pytest.fail('oversize line decoded'))
        # This original large top-level string is not a Record envelope. The
        # streaming closed-object reader can reject its first token without
        # retaining the old line or invoking JSON allocation.
        with pytest.raises(DataflowError) as error:
            material_closure_members(run, bounds, (ref,))
        assert error.value.code == 'CORRUPT_ARTIFACT'


@pytest.mark.parametrize('terminated', [False, True])
def test_record_closure_preserves_original_line_ceiling_while_streaming(tmp_path, monkeypatch, terminated):
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.contracts.record_codec import line_limit
    from demiflow.execution.storage.gc import material_closure_members
    from demiflow.execution.storage.segments import RECORDS_MEDIA
    from test_runtime_v3_artifact_accounting import store_fixture
    from test_runtime_v3_published_gc import put
    with store_fixture(tmp_path) as (run, store, _):
        bounds = replace(store._bounds, max_row_bytes=4096, max_batch_bytes=8192,
                         max_control_bytes=2048, max_resident_bytes=1024**2)
        # Valid object prefix postpones field-set checks; the original finite
        # line ceiling must reject before the unfinished envelope can allocate.
        raw = b'{' + b' ' * line_limit(bounds) + b'}' + (b'\n' if terminated else b'')
        ref = put(store, raw, RECORDS_MEDIA)
        monkeypatch.setattr(_Trace, 'decode', lambda *a: pytest.fail('oversize line decoded'))
        with pytest.raises(DataflowError, match='line bound') as error:
            material_closure_members(run, bounds, (ref,))
        assert error.value.code == 'BUDGET_EXCEEDED'
