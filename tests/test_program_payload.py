"""Sealed payload loading validates bytes and preserves current program behavior."""
import io
import pickle

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.seal.program_pickle import ProgramPickler, load_payload, load_private_payload
from test_runtime_v3_artifact_accounting import store_fixture


def test_private_large_unicode_does_not_duplicate_program_buffer(tmp_path):
    import pickle
    import tracemalloc
    value = 'a' * (4 << 20)
    raw = pickle.dumps(value, protocol=5)
    with store_fixture(tmp_path, ceiling=8 << 20) as (_, store, _):
        ref = store.put([raw], max_bytes=len(raw), media_type='application/octet-stream')
        tracemalloc.start()
        try:
            loaded = load_private_payload(store, ref)
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
    assert loaded == value
    assert peak < len(raw) * 2.5


@pytest.mark.parametrize('private', [False, True])
def test_payload_roundtrip_preserves_local_exception_qualified_name(private, tmp_path):
    class LocalFailure(Exception):
        pass
    stream = io.BytesIO()
    ProgramPickler(stream).dump(LocalFailure)
    raw = stream.getvalue()
    with store_fixture(tmp_path) as (_, store, _):
        ref = store.put(iter((raw,)), max_bytes=len(raw), media_type='application/octet-stream')
        if private:
            decoded = load_private_payload(store, ref)
        else:
            decoded = load_payload(store.read(ref, max_bytes=ref.size_bytes),
                                   store=store, payload_ref=ref, bounds=store._bounds)
    assert decoded.__qualname__ == LocalFailure.__qualname__
    assert issubclass(decoded, Exception)


def test_private_bytes_are_verified_before_pickle_can_execute(tmp_path):
    marker = tmp_path / 'unpickled'
    class Effect:
        def __reduce__(self):
            return eval, (f"open({str(marker)!r}, 'w').write('executed')",)
    raw = pickle.dumps(Effect())
    with store_fixture(tmp_path) as (_, store, _):
        ref = store.put([b'0' * len(raw)], max_bytes=len(raw), media_type='application/octet-stream')
        store._object_path(ref).write_bytes(raw)
        with pytest.raises(DataflowError, match='bytes do not match its reference'):
            load_private_payload(store, ref)
    assert not marker.exists()


def test_chunk_verification_finishes_before_pickle_can_execute(tmp_path):
    marker = tmp_path / 'unpickled'
    class Effect:
        def __reduce__(self):
            return eval, (f"open({str(marker)!r}, 'w').write('executed')",)
    raw = pickle.dumps(Effect())
    def corrupt_chunks():
        yield raw
        raise DataflowError('CORRUPT_ARTIFACT', 'chunk digest differs')
    from test_runtime_v3_artifact_accounting import store_fixture
    with store_fixture(tmp_path/'run') as (_, store, _):
        ref = store.put(iter((raw,)), max_bytes=len(raw), media_type='application/octet-stream')
        with pytest.raises(DataflowError, match='chunk digest differs'):
            load_payload(corrupt_chunks(), store=store, payload_ref=ref, bounds=store._bounds)
    assert not marker.exists()
