"""Fixed source/kernel values; async Worker assembly is tested separately."""
import gc
import hashlib
import weakref
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow import ArtifactRef, SourceSnapshot, SourceSplit
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.sources.source_readers import (
    RangeReader, capture_source_state, persist_source_state,
)
from demiflow.data.sources import RangeSource
from demiflow.planning.dataflow_policy import resolve_runtime_policy


class Files:
    """Source codec test store; no claim of journal/P authority."""
    def __init__(self, root):
        self.root, self.writes = root, 0

    def put(self, chunks, *, max_bytes, media_type):
        raw = b''.join(chunks)
        assert len(raw) <= max_bytes
        digest = hashlib.sha256(raw).hexdigest()
        (self.root / digest).write_bytes(raw)
        self.writes += 1
        return ArtifactRef(digest, len(raw), 'capture-tests', digest, media_type)

    def read(self, ref, *, max_bytes, **kwargs):
        raw = (self.root / ref.key).read_bytes()
        assert len(raw) <= max_bytes
        yield raw


def range_reader(store, bounds):
    source = 'a' * 64
    services = SimpleNamespace(store=store, bounds=bounds, assignment=None,
        check_stop=lambda: None, programs={source: SimpleNamespace(value=RangeSource(5))})
    snapshot = SourceSnapshot(source, 'RangeSource', {'count': 5}, True, 'seek', None)
    locator = {'start': 0, 'end': 5}
    split = SourceSplit(identity([source, locator]), source, locator, {'next': 0}, None, 'local')
    reader = RangeReader(snapshot, services=services)
    reader.open(split, None)
    return reader, snapshot, split, services


def test_source_capture_never_writes_and_saved_cursor_ignores_later_reader_progress(tmp_path):
    bounds = resolve_runtime_policy({}, {}, provider='local')[1]
    store = Files(tmp_path)
    reader, snapshot, split, services = range_reader(store, bounds)
    first = reader.next_record().record
    capture = capture_source_state(reader, bounds=bounds)
    assert store.writes == 0 and capture.pending_records == (first,)
    with pytest.raises(TypeError):
        capture.cursor.offset['next'] = 99
    assert reader.next_record().record.inline['id'] == 1
    current = reader._pending_record
    cursor, building, ready = persist_source_state(capture, store=store, bounds=bounds)
    assert building is None and ready == () and cursor.next_sequence == 1
    assert cursor.offset['next'] == 1 and len(cursor.pending_refs) == 1
    assert reader._pending_record is current and reader._next_sequence == 2
    restored = RangeReader(snapshot, services=services)
    restored.open(split, cursor)
    assert restored.next_record().record.record_id == first.record_id
    assert restored.next_record().record.inline['id'] == 1
    restored.close()
    reader.close()


def test_source_capture_keeps_no_reader_and_survives_its_real_close(tmp_path):
    bounds = resolve_runtime_policy({}, {}, provider='local')[1]
    store = Files(tmp_path)
    reader, _, _, _ = range_reader(store, bounds)
    reader.next_record()
    capture = capture_source_state(reader, bounds=bounds)
    owner = weakref.ref(reader)
    reader.close()
    del reader
    gc.collect()
    assert owner() is None and store.writes == 0
    cursor, _, _ = persist_source_state(capture, store=store, bounds=bounds)
    assert cursor.next_sequence == 1 and len(cursor.pending_refs) == 1


def test_source_snapshot_remains_a_synchronous_cursor_wrapper(tmp_path):
    bounds = resolve_runtime_policy({}, {}, provider='local')[1]
    store = Files(tmp_path)
    reader, _, _, _ = range_reader(store, bounds)
    reader.next_record()
    saved = reader.snapshot()
    assert reader._pending_record is None and reader._pending == saved.pending_refs
    assert reader.snapshot() == saved and store.writes == 1
    reader.close()


def test_spool_capture_keeps_typed_pending_without_flushing_live_port(tmp_path):
    from demiflow.execution.contracts.dataflow import Record
    from demiflow.execution.contracts.record_codec import row_bytes
    from demiflow.execution.kernels.operator import _SpoolPort
    bounds = resolve_runtime_policy({}, {}, provider='local')[1]
    store = Files(tmp_path)
    services = SimpleNamespace(store=store, bounds=bounds, assignment=None, check_stop=lambda: None)
    port = _SpoolPort('input', services, segment_rows=8)
    value = {'value': 3}
    record = Record('e' * 64, {'position': 0}, None, value,
                    row_bytes(value, max_bytes=bounds.max_row_bytes), 0)
    port.push(record)
    pending_bytes = tuple(port._pending)
    captured = port.snapshot()
    assert store.writes == 0 and tuple(port._pending) == pending_bytes
    assert captured['pending'][0].record_id == record.record_id
    port.push(record)
    assert len(captured['pending']) == 1 and port.count == 2
    restored = _SpoolPort('input', services, segment_rows=8)
    restored.restore(captured)
    assert [item.record_id for item in restored.records()] == [record.record_id]
