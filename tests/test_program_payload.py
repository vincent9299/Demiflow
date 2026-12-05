"""Sealed payload loading validates bytes and preserves current program behavior."""
import io
import pickle
import time

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.seal.program_pickle import load_payload, load_private_payload
from demiflow.execution.seal import program_codec
from test_runtime_v3_artifact_accounting import store_fixture


def encoded(value):
    raw, retained, peak = program_codec.encode(value, maximum=2**31)
    return raw, dict(decoder_profile=program_codec.PROFILE, retained_bytes=retained, decode_peak_bytes=peak)


def loading(store, proof):
    return dict(loading_bytes=store._bounds.max_resident_bytes,
                deadline=time.monotonic() + store._bounds.timeout_ms / 1000, proof=proof)


def test_arrow_module_uses_loaded_fixed_profile_without_native_class_reconstruction(tmp_path, monkeypatch):
    import pyarrow as pa
    raw, proof = encoded(pa)
    with store_fixture(tmp_path) as (_, store, _):
        ref = store.put([raw], max_bytes=len(raw), media_type='application/octet-stream')
        assert load_private_payload(store, ref, **loading(store, proof)) is pa
        monkeypatch.setattr(pa, '__version__', '24.0.0')
        with pytest.raises(DataflowError, match='Arrow ABI'):
            load_private_payload(store, ref, **loading(store, proof))


def test_private_large_unicode_does_not_duplicate_program_buffer(tmp_path):
    import pickle
    import tracemalloc
    value = 'a' * (4 << 20)
    raw, proof = encoded(value)
    with store_fixture(tmp_path, ceiling=8 << 20) as (_, store, _):
        ref = store.put([raw], max_bytes=len(raw), media_type='application/octet-stream')
        tracemalloc.start()
        try:
            loaded = load_private_payload(store, ref, **loading(store, proof))
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
    assert loaded == value
    assert peak < len(raw) * 2.5


@pytest.mark.parametrize('private', [False, True])
def test_payload_roundtrip_preserves_local_exception_qualified_name(private, tmp_path):
    class LocalFailure(Exception):
        pass
    raw, proof = encoded(LocalFailure)
    with store_fixture(tmp_path) as (_, store, _):
        ref = store.put(iter((raw,)), max_bytes=len(raw), media_type='application/octet-stream')
        if private:
            decoded = load_private_payload(store, ref, **loading(store, proof))
        else:
            decoded = load_payload(store.read(ref, max_bytes=ref.size_bytes),
                                   store=store, payload_ref=ref, bounds=store._bounds, **loading(store, proof))
    assert decoded.__qualname__ == LocalFailure.__qualname__
    assert issubclass(decoded, Exception)


def test_private_bytes_are_verified_before_pickle_can_execute(tmp_path):
    marker = tmp_path / 'unpickled'
    class Effect:
        def __reduce__(self):
            return eval, (f"open({str(marker)!r}, 'w').write('executed')",)
    raw = pickle.dumps(Effect())
    # Intentionally invalid payload: original byte authentication must fail
    # before any reconstruction/proof can be consumed.
    proof = dict(decoder_profile=program_codec.PROFILE, retained_bytes=0, decode_peak_bytes=0)
    with store_fixture(tmp_path) as (_, store, _):
        ref = store.put([b'0' * len(raw)], max_bytes=len(raw), media_type='application/octet-stream')
        store._object_path(ref).write_bytes(raw)
        with pytest.raises(DataflowError, match='bytes do not match its reference'):
            load_private_payload(store, ref, **loading(store, proof))
    assert not marker.exists()


def test_chunk_verification_finishes_before_pickle_can_execute(tmp_path):
    marker = tmp_path / 'unpickled'
    class Effect:
        def __reduce__(self):
            return eval, (f"open({str(marker)!r}, 'w').write('executed')",)
    raw = pickle.dumps(Effect())
    # Intentionally invalid payload: original byte authentication must fail
    # before any reconstruction/proof can be consumed.
    proof = dict(decoder_profile=program_codec.PROFILE, retained_bytes=0, decode_peak_bytes=0)
    def corrupt_chunks():
        yield raw
        raise DataflowError('CORRUPT_ARTIFACT', 'chunk digest differs')
    from test_runtime_v3_artifact_accounting import store_fixture
    with store_fixture(tmp_path/'run') as (_, store, _):
        ref = store.put(iter((raw,)), max_bytes=len(raw), media_type='application/octet-stream')
        with pytest.raises(DataflowError, match='chunk digest differs'):
            load_payload(corrupt_chunks(), store=store, payload_ref=ref, bounds=store._bounds, **loading(store, proof))
    assert not marker.exists()
