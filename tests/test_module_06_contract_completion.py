"""Failures release the original program reader before its scratch owner."""
from contextlib import contextmanager
import hashlib
import time
from demiflow.execution.seal import program_codec as codec

import cloudpickle
import pytest

from demiflow.execution.contracts.dataflow import ArtifactRef, ArtifactFileWindow
from demiflow.execution.seal.program_pickle import load_payload
from demiflow.execution.seal.sealed_plans import sealed_read_bounds


@pytest.mark.parametrize('readonly', [False, True])
@pytest.mark.parametrize('cleanup_fails', [False, True])
def test_copy_failure_closes_payload_reader_before_scratch(monkeypatch, readonly, cleanup_fails):
    import demiflow.resources.capacity as capacity
    events = []
    raw, retained, peak = codec.encode({'sealed': True}, maximum=sealed_read_bounds().max_resident_bytes)
    proof = dict(decoder_profile=codec.PROFILE, retained_bytes=retained, decode_peak_bytes=peak)
    copy_error = OSError('copy failed')
    ref = ArtifactRef(hashlib.sha256(raw).hexdigest(), len(raw), 'store', 'payload',
                      'application/octet-stream')

    class Reader:
        sent = False
        def __iter__(self):
            return self
        def __next__(self):
            if self.sent:
                raise StopIteration
            self.sent = True
            return raw
        def close(self):
            events.append('reader-close')
            if cleanup_fails:
                raise OSError('reader cleanup failed')

    class CopyTarget:
        def writelines(self, chunks):
            for chunk in chunks:
                self.write_at(0, chunk)
        def write_at(self, position, chunk):
            raise copy_error
        def write(self, chunk):
            raise copy_error

    @contextmanager
    def temporary(**kwargs):
        try:
            yield CopyTarget()
        finally:
            events.append('scratch-close')

    class Store:
        def file_window(self, *, maximum):
            return ArtifactFileWindow(20, 3, 4, 5)
        def require_file_slots(self, count, *, maximum):
            pass
        scratch = staticmethod(temporary)

    store = Store()
    store.readonly = readonly
    reader = Reader()  # Retain the reader: traceback/GC is not release evidence.
    monkeypatch.setattr(capacity, 'allocation_temporary_file', temporary)
    monkeypatch.setattr(codec, 'decode', lambda *a, **k: pytest.fail('decoded incomplete payload'))
    with pytest.raises(OSError) as error:
        load_payload(reader, store=store, payload_ref=ref, bounds=sealed_read_bounds(),
            loading_bytes=sealed_read_bounds().max_resident_bytes, deadline=time.monotonic()+30, proof=proof)
    assert error.value is copy_error
    assert events == ['reader-close', 'scratch-close']
    if cleanup_fails:
        assert any('reader cleanup failed' in note for note in error.value.__notes__)


@pytest.mark.parametrize('readonly', [False, True])
def test_admission_failure_closes_unconsumed_reader_without_fallback(monkeypatch, readonly):
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from test_m06_contract_requirements_20261204 import PublicModeStore
    import demiflow.resources.capacity as capacity
    events = []
    class Reader:
        def __iter__(self):
            return self
        def __next__(self):
            pytest.fail('read before admission')
        def close(self):
            events.append('reader-close')

    @contextmanager
    def refused(**kwargs):
        assert readonly, 'writable rejection fell back to allocation scratch'
        raise DataflowError('FENCED', 'original admission refused')
        yield  # Context manager never admits an owner.

    monkeypatch.setattr(capacity, 'allocation_temporary_file', refused)
    store = PublicModeStore(readonly, events, fail=True)
    with pytest.raises(DataflowError, match='FENCED'):
        load_payload(Reader(), store=store, payload_ref=ArtifactRef('a' * 64, 1, 'store', 'payload',
                     'application/octet-stream'), bounds=sealed_read_bounds(),
            loading_bytes=sealed_read_bounds().max_resident_bytes, deadline=time.monotonic()+30,
            proof=dict(decoder_profile=codec.PROFILE, retained_bytes=0, decode_peak_bytes=0))
    assert events.count('reader-close') == 1
