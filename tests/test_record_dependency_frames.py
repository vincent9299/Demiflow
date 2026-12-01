"""The collector shares bounded Record framing without decoding business values."""
from dataclasses import asdict, replace
import hashlib
import json
import time
import tracemalloc

import pytest

from demiflow.execution.contracts.dataflow import Record
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.errors import UnprovenGC
from demiflow.execution.contracts import record_codec as codec
from demiflow.execution.storage.gc import material_closure_members, _Trace
from demiflow.execution.storage.segments import RECORDS_MEDIA, MATERIAL_RECORDS_MEDIA
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_published_gc import put


def row_record(row, bounds, *, materials=()):
    return Record('a'*64, {}, None, row, codec.row_bytes(row, max_bytes=bounds.max_row_bytes),
                  0, material_refs=materials)


def dependencies(raw, bounds, **kwargs):
    return list(codec.iter_record_dependencies((raw[i:i+17] for i in range(0, len(raw), 17)),
                bounds, max_bytes=len(raw), max_rows=2, **kwargs))


def test_wide_record_closure_authenticates_original_bytes_without_business_decode(tmp_path, monkeypatch):
    with store_fixture(tmp_path, ceiling=64*1024**2) as (run, store, port):
        bounds = port._bounds
        material = put(store, b'original material')
        record = row_record({'payload': b'wide\x00original'*750000}, bounds, materials=(material,))
        size, parts = codec.frame_parts(record, bounds)
        ref = store.put(parts, max_bytes=size, media_type=MATERIAL_RECORDS_MEDIA)
        def forbidden(*args, **kwargs):
            pytest.fail('GC decoded a business payload or the old parallel JSONL carrier')
        monkeypatch.setattr(codec, '_decode_value', forbidden)
        monkeypatch.setattr(_Trace, 'decode', forbidden)
        tracemalloc.start()
        try:
            assert set(material_closure_members(run, bounds, (ref,))) == {ref, material}
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        assert peak <= bounds.max_resident_bytes//4
        assert hashlib.sha256(b''.join(store.read(ref, max_bytes=ref.size_bytes))).hexdigest() == ref.digest


@pytest.mark.parametrize('media', [RECORDS_MEDIA, MATERIAL_RECORDS_MEDIA, codec.RECORD_FRAMES_MEDIA_TYPE])
def test_dependency_frame_retains_actual_sidecar_fact(tmp_path, media):
    with store_fixture(tmp_path) as (run, store, port):
        material = put(store, b'child')
        bounds = port._bounds
        record = row_record({'literal':'not an artifact URI'}, bounds, materials=(material,))
        raw = codec.encode_frame(record, bounds)
        assert dependencies(raw, bounds) == [((), (material,), None, True)]
        ref = put(store, raw, media)
        assert set(material_closure_members(run, bounds, (ref,))) == {ref, material}
        legacy = codec.encode_frame(row_record({'value':1}, bounds), bounds)
        assert dependencies(legacy, bounds) == [((), (), None, False)]
        legacy_ref = put(store, legacy, media)
        if media == MATERIAL_RECORDS_MEDIA:
            with pytest.raises(DataflowError) as error:
                material_closure_members(run, bounds, (legacy_ref,))
            assert error.value.code == 'CORRUPT_ARTIFACT'
            assert 'sidecar' in str(error.value.__cause__)
        else:
            assert material_closure_members(run, bounds, (legacy_ref,)) == (legacy_ref,)


@pytest.mark.parametrize('damage', ['missing_sidecar', 'unknown_field', 'foreign_field', 'provenance', 'incomplete'])
def test_dependency_frame_refuses_unknown_envelope_without_business_decode(tmp_path, monkeypatch, damage):
    with store_fixture(tmp_path) as (run, store, port):
        bounds = port._bounds
        material = put(store, b'child')
        record = row_record({'value': b'opaque'}, bounds, materials=(material,))
        raw = codec.encode_frame(record, bounds)
        frame = json.loads(raw)
        doc = json.loads(frame['document'])
        if damage == 'missing_sidecar': del doc['mr']
        elif damage == 'unknown_field': doc['unknown'] = 1
        elif damage == 'foreign_field': doc['mr'][0]['owner'] = 'other'
        elif damage == 'provenance': doc['sp'] = []
        frame['document'] = json.dumps(doc, separators=(',', ':'))
        raw = json.dumps(frame, separators=(',', ':')).encode() + b'\n'
        if damage == 'incomplete': raw = raw[:-1]
        monkeypatch.setattr(codec, '_decode_value', lambda *a: pytest.fail('business decoder called'))
        with pytest.raises(DataflowError): dependencies(raw, bounds)


def test_dependency_preparse_depth_and_memory_stop_before_inner_json(tmp_path, monkeypatch):
    with store_fixture(tmp_path) as (_, store, port):
        bounds = replace(port._bounds, max_depth=4)
        raw = b'{"eb":1,"p":[[[[[0]]]]],"r":null,"sp":{},"v":3}'
        def forbidden(*args, **kwargs): pytest.fail('inner JSON allocated before admission')
        with monkeypatch.context() as patch:
            patch.setattr(codec.json, 'loads', forbidden)
            with pytest.raises(DataflowError, match='depth'):
                codec._decode_record_dependencies(raw, record_id='a'*64, sequence=0, bounds=bounds)
            with pytest.raises(DataflowError, match='workspace'):
                codec._decode_record_dependencies(b'{"eb":1,"p":1,"r":null,"sp":{},"v":3}',
                    record_id='a'*64, sequence=0, bounds=bounds, resident_bytes=128)


def test_dependency_iterator_keeps_original_byte_row_and_eof_bounds(tmp_path):
    with store_fixture(tmp_path) as (_, store, port):
        bounds = port._bounds
        raw = codec.encode_frame(row_record({'value':1}, bounds), bounds)
        with pytest.raises(DataflowError, match='byte ceiling'):
            list(codec.iter_record_dependencies((raw,), bounds, max_bytes=len(raw)-1, max_rows=1))
        with pytest.raises(DataflowError, match='row ceiling'):
            list(codec.iter_record_dependencies((raw+raw,), bounds, max_bytes=2*len(raw), max_rows=1))
        with pytest.raises(DataflowError, match='trailing frame'):
            dependencies(raw[:-1], bounds)


def test_record_closure_requires_actual_store_digest_and_complete_deadline(tmp_path):
    with store_fixture(tmp_path) as (run, store, port):
        bounds = port._bounds
        raw = codec.encode_frame(row_record({'value': 1}, bounds), bounds)
        ref = put(store, raw, RECORDS_MEDIA)
        with pytest.raises(UnprovenGC, match='deadline'):
            _Trace(run.journal, bounds, deadline=time.monotonic()-1, typed_roots=True).walk(roots=(ref,))
        changed = raw.replace(b'\\"v\\":1', b'\\"v\\":2')
        assert len(changed) == len(raw) and changed != raw
        store._object_path(ref).write_bytes(changed)
        with pytest.raises(DataflowError) as error:
            material_closure_members(run, bounds, (ref,))
        assert error.value.code == 'CORRUPT_ARTIFACT'


@pytest.mark.parametrize('media', [RECORDS_MEDIA, MATERIAL_RECORDS_MEDIA])
def test_dependency_collector_preserves_original_optional_routing_field(tmp_path, media):
    with store_fixture(tmp_path) as (run, store, port):
        material = put(store, b'child')
        bounds = port._bounds
        raw = codec.encode_frame(row_record({'value':1}, bounds, materials=(material,)),
                                 bounds, target='original-partition')
        with pytest.raises(DataflowError, match='frame fields'):
            dependencies(raw, bounds)
        assert dependencies(raw, bounds, allow_target=True) == [((), (material,), None, True)]
        ref = put(store, raw, media)
        assert set(material_closure_members(run, bounds, (ref,))) == {ref, material}
        # The distinct full-Record stream never accepted routing targets.
        stream = put(store, raw, codec.RECORD_FRAMES_MEDIA_TYPE)
        with pytest.raises(DataflowError): material_closure_members(run, bounds, (stream,))


def test_dependency_collector_preserves_bounded_legacy_delivery_reference(tmp_path, monkeypatch):
    with store_fixture(tmp_path) as (run, store, port):
        bounds = port._bounds
        child = put(store, b'legacy delivery')
        position = {'queue_delivery_ref':json.dumps(asdict(child), separators=(',', ':'))}
        record = replace(row_record({'value':1}, bounds), source_position=position)
        raw = codec.encode_frame(record, bounds)
        ref = put(store, raw, RECORDS_MEDIA)
        observed = []
        original = _Trace.decode
        def decode(self, raw, *, retained=0):
            observed.append(retained)
            return original(self, raw, retained=retained)
        monkeypatch.setattr(_Trace, 'decode', decode)
        assert set(material_closure_members(run, bounds, (ref,))) == {ref, child}
        assert observed and all(held >= 3 * codec.read_chunk_bytes(bounds, bounds.max_resident_bytes//4)
                                + len(position['queue_delivery_ref']) for held in observed)
        bad = replace(record, source_position={'queue_delivery_ref':None})
        with pytest.raises(DataflowError, match='legacy delivery reference'):
            dependencies(codec.encode_frame(bad, bounds), bounds)
        # The legacy decoder retains its old estimate and charges the caller's
        # still-live facts before any JSON allocation, even for a tiny carrier.
        trace = _Trace(run.journal, bounds, typed_roots=True)
        with monkeypatch.context() as patch:
            patch.setattr(json, 'loads', lambda *a: pytest.fail('decoded before original hold admission'))
            with pytest.raises(UnprovenGC, match='workspace'):
                trace.decode(b'{}', retained=bounds.max_resident_bytes//4)
