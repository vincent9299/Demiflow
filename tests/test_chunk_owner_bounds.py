"""Owner format proofs use actual cursor, frame, index and reservation grammar."""
import hashlib
import json
from dataclasses import replace
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow import ArtifactRef, Record, SourceCursor, SourceSnapshot, SourceSplit
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.sources.source_readers import source_chunk_metadata_bounds
from demiflow.execution.sources.chunk_metadata import (
    validate_source_chunk_metadata, validate_source_control, source_control_memory_bound,
)
from demiflow.execution.storage.segments import chunk_storage_bound, SegmentForest, RECORDS_MEDIA
from demiflow.execution.storage.staging import staging_reservation_bound, grow_staging
from test_runtime_v3_x import make_bounds


def source(kind='range', **facts):
    snapshot = SourceSnapshot('a' * 64, kind, dict(count=2**63-1, **facts), True, 'seek', None)
    locator = {'partition': 0, 'start': 0, 'end': 2**63-1}
    offset = {'next': 0} if kind == 'range' else {'index': 0}
    if kind == 'file':
        locator, offset = {'file_index': 0}, {'file_index': 0, 'record_index': 0}
    split = SourceSplit(identity([snapshot.source_id, locator]), snapshot.source_id,
                        locator, offset, None, 'local')
    return snapshot, split


@pytest.mark.parametrize('kind', ['range', 'items', 'materialized', 'file', 'datasource', 'iterable'])
def test_source_closed_maxima_cover_actual_cursor_and_record_without_reading(kind, monkeypatch):
    snapshot, split = source(kind)
    bounds = make_bounds()
    def forbidden(*args, **kwargs):
        raise AssertionError('passive query opened a source')
    monkeypatch.setattr('builtins.open', forbidden)
    cursor_limit, record_limit = source_chunk_metadata_bounds(snapshot, split, bounds=bounds)
    offset = {name: 2**63-1 for name in split.start_cursor}
    cursor = SourceCursor(split.split_id, offset, 2**63-1, False, None, ())
    record = Record('b' * 64, offset, None, {'x': 1}, 32, 2**63-2)
    validate_source_chunk_metadata(snapshot, split, cursor, record, bounds=bounds)
    assert 0 < cursor_limit < bounds.max_control_bytes
    assert 0 < record_limit < bounds.max_control_bytes
    from demiflow.execution.contracts.record_codec import metadata_structure_bound
    from demiflow.execution.contracts.dataflow_codec import encode_wire
    memory = source_control_memory_bound(snapshot, split, bounds=bounds)
    actual = json.loads(encode_wire(cursor, type_name='SourceCursor', bounds=bounds))['payload']
    assert metadata_structure_bound(actual) < memory <= bounds.max_resident_bytes
    with pytest.raises(DataflowError, match='undeclared'):
        validate_source_chunk_metadata(snapshot, split, replace(cursor, offset=dict(offset, extra=1)),
                                       record, bounds=bounds)


def test_unknown_source_width_has_no_small_sample_fallback():
    snapshot, split = source()
    assert source_chunk_metadata_bounds(replace(snapshot, kind='sql'), split, bounds=make_bounds()) is None
    assert source_chunk_metadata_bounds(replace(snapshot, kind='lance'), split, bounds=make_bounds()) is None
    assert source_chunk_metadata_bounds(snapshot, split, bounds=make_bounds(max_control_bytes=128)) is None
    assert source_control_memory_bound(replace(snapshot, kind='sql'), split, bounds=make_bounds()) is None
    assert source_control_memory_bound(replace(snapshot, kind='lance'), split, bounds=make_bounds()) is None
    assert source_control_memory_bound(snapshot, split, bounds=make_bounds(max_control_bytes=128)) is None
    assert source_control_memory_bound(snapshot, split, bounds=make_bounds(max_resident_bytes=128)) is None
    with pytest.raises(DataflowError, match='identity'):
        source_chunk_metadata_bounds(snapshot, replace(split, source_id='b' * 64), bounds=make_bounds())


def test_control_guard_preserves_opaque_fields_and_rejects_overflow_before_read():
    snapshot, split = source()
    for value in (True, -1, 2**63):
        with pytest.raises(DataflowError):
            validate_source_control(snapshot, {'next': value}, 0)
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        validate_source_control(snapshot, {'next': 2**63-1}, 2**63-1, advance=1)
    # Native IDs and business keys are not engine loop counters.
    validate_source_control(replace(snapshot, kind='sql'), {'last_key': -(2**100)}, 0)
    validate_source_control(replace(snapshot, kind='lance'),
                            {'version': 2**100, 'fragment_id': 2**120, 'row_offset': 0}, 0)


def test_real_segment_indexes_and_old_roots_fit_the_durable_bound():
    bounds = make_bounds(max_spill_bytes=64 << 20, max_control_bytes=8192)
    class Store:
        def __init__(self):
            self.objects = {}
            self.reservations = []
        def put(self, chunks, *, max_bytes, media_type):
            raw = b''.join(chunks)
            assert len(raw) <= max_bytes
            digest = hashlib.sha256(raw).hexdigest()
            self.objects[digest] = raw
            self.reservations.append((media_type, max_bytes, len(raw)))
            return ArtifactRef(digest, len(raw), 'run', digest, media_type)
    store = Store()
    forest = SegmentForest(store, bounds)
    count, size = 16, 37
    for index in range(count):
        ref = store.put(iter([(str(index) + 'x' * size).encode()]), max_bytes=size+2, media_type=RECORDS_MEDIA)
        forest.append(ref, rows=1)
        forest.seal()  # Keep every previous sealed root, not only the last.
    payload = sum(len(raw) for key, raw in store.objects.items() if raw[:1] != b'{')
    proof = chunk_storage_bound(payload_bytes=payload, record_count=count, bounds=bounds)
    assert sum(map(len, store.objects.values())) <= proof <= bounds.max_spill_bytes
    assert all(reserved == actual for media, reserved, actual in store.reservations if media != RECORDS_MEDIA)
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        chunk_storage_bound(payload_bytes=payload, record_count=count, bounds=replace(bounds, max_spill_bytes=4096))


@pytest.mark.parametrize('step', [1, 65535, 65536, 65537, 600000])
def test_staging_query_covers_real_geometric_reservation_steps(step):
    maximum = 8 << 20
    class Journal:
        def artifact(self, command):
            return SimpleNamespace(charged_bytes=command.size_bytes)
    reserved = 0
    for required in range(step, min(maximum, 3 << 20), step):
        if required > reserved:
            reserved = grow_staging(Journal(), 'a' * 64, reserved=reserved,
                                    required=required, maximum=maximum, spill_budget=maximum)
        assert required <= reserved <= staging_reservation_bound(required, maximum=maximum, spill_budget=maximum)
    assert staging_reservation_bound(0, maximum=maximum, spill_budget=maximum) == 0


def test_real_reader_rejects_sequence_overflow_before_the_next_source_pull(monkeypatch):
    from test_runtime_v3_s import _range_setup, open_reader
    _, _, snapshot, split, services = _range_setup(2)
    reader = open_reader(snapshot, split, services)
    try:
        reader._next_sequence = 2**63-1
        def forbidden():
            raise AssertionError('source was pulled after the original counter was full')
        monkeypatch.setattr(reader, '_advance', forbidden)
        with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
            reader.next_record()
    finally:
        reader.close()
