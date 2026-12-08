"""A closed source grammar proves payload bytes independently of sampled data."""
from dataclasses import replace
import json

import pytest

from demiflow.data.sources import RangeSource
from demiflow.execution.contracts.dataflow import CONTROL_INT_MAX, SourceCursor
from demiflow.execution.contracts.record_codec import encode_document
from demiflow.execution.sources import snapshots
from demiflow.execution.sources.chunk_metadata import source_inline_payload_bound
from test_module_05_native_followthrough import fixture

# M09-M05-SOURCE-OPEN-OWNERSHIP-T1: this file's writer keeps every source
# opening owner handed to register_opening and cleans it through that owner.
_SOURCE_OPENINGS = []


def register_opening(opening):
    _SOURCE_OPENINGS.append(opening)


@pytest.fixture(autouse=True)
def _close_source_openings():
    start = len(_SOURCE_OPENINGS)
    yield
    owners = _SOURCE_OPENINGS[start:]
    del _SOURCE_OPENINGS[start:]
    for owner in reversed(owners):
        owner.close()


@pytest.mark.parametrize('count', [0, 1, 10, 11, 1000, CONTROL_INT_MAX])
def test_range_bound_covers_actual_reader_and_original_codec_at_digit_boundaries(count):
    snapshot, split, services = fixture(RangeSource(count))
    limit = source_inline_payload_bound(snapshot, bounds=services.bounds)
    # Restore only the final two members, including the int63 boundary; this
    # verifies the real reader without expanding a huge synthetic Dataset.
    start = max(0, count - 2)
    cursor = SourceCursor(split.split_id, {'next': start}, start, False, None, ())
    reader = snapshots.open_source_reader(snapshot, split, cursor=cursor, services=services, register_opening=register_opening)
    rows = []
    try:
        while True:
            poll = reader.next_record()
            if poll.status == 'eoi':
                break
            assert poll.status == 'record'
            record = poll.record
            rows.append(record.inline['id'])
            document = json.loads(encode_document(record, services.bounds))
            # The public frame includes provenance metadata; the source proof
            # covers only its original tagged payload, measured independently.
            payload = json.dumps(document['p'], separators=(',', ':'), ensure_ascii=False).encode()
            assert record.encoded_bytes == len(payload) <= limit
            reader.acknowledge_output()
    finally:
        reader.close()
    assert rows == list(range(start, count))


def test_payload_query_does_not_open_a_reader_or_measure_unknown_sources(monkeypatch):
    snapshot, _, services = fixture(RangeSource(100))
    def forbidden(*args, **kwargs):
        pytest.fail('passive proof opened a reader')
    monkeypatch.setattr(snapshots, 'open_source_reader', forbidden)
    limit = source_inline_payload_bound(snapshot, bounds=services.bounds)
    assert 0 < limit <= services.bounds.max_row_bytes
    assert source_inline_payload_bound(replace(snapshot, kind='items'), bounds=services.bounds) is None
    assert source_inline_payload_bound(replace(snapshot, replay='attempt_only'), bounds=services.bounds) is None
    assert source_inline_payload_bound(replace(snapshot, immutable_identity={
        **snapshot.immutable_identity, 'opaque': 'unknown grammar'}), bounds=services.bounds) is None
    assert source_inline_payload_bound(snapshot, bounds=replace(services.bounds, max_row_bytes=1)) is None


def test_small_range_window_composes_with_other_worker_owners_without_losing_either_limit():
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    snapshot, split, services = fixture(RangeSource(CONTROL_INT_MAX))
    services.sealed_bounds = services.bounds
    services.bounds = replace(services.bounds, max_resident_bytes=65536)
    services.measured_workspace = True
    cursor = SourceCursor(split.split_id, {'next': CONTROL_INT_MAX - 1},
                          CONTROL_INT_MAX - 1, False, None, ())
    reader = snapshots.open_source_reader(snapshot, split, cursor=cursor, services=services,
                                         register_opening=register_opening)
    retained = 80000  # Other Worker owners already exceed this source's grant.
    calls = []
    def shared(function, *args, **kwargs):
        calls.append(function)
        return function(*args, resident_bytes=128 << 10, retained=retained, **kwargs)
    reader.bind_frame_call(shared)
    try:
        assert reader.next_record().record.inline['id'] == CONTROL_INT_MAX - 1
        assert calls
        retained = (128 << 10) - 1
        with pytest.raises(DataflowError, match='resident budget'):
            reader.measured_row_size({'id': CONTROL_INT_MAX - 1})
        retained = 0
        services.bounds = replace(services.bounds, max_resident_bytes=1)
        before = len(calls)
        with pytest.raises(DataflowError, match='resident budget'):
            reader.measured_row_size({'id': CONTROL_INT_MAX - 1})
        assert len(calls) == before
    finally:
        reader.close()
