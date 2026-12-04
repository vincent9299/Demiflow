"""M09-WHOLE-NATIVE-SOURCE-BATCH-1: native batch/probe pending, ACK and capture.

A returned slice keeps its original source positions and Record identity,
stays counted with its real parent buffers, is captured through the original
SourceCapture/pending_refs form even when undelivered, and only the actually
acknowledged prefix leaves the pending set.
"""
import pytest
import pyarrow as pa

from demiflow.data.sources import LanceSource
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.sources import snapshots as source
from demiflow.execution.sources.source_readers import capture_source_state, persist_source_state
from test_module_05_native_followthrough import fixture, collect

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


def _lance(tmp_path, rows=6, batch_size=4, bounds=None):
    lance = pytest.importorskip('lance')
    from demiflow.lance.model import LanceScanSpec
    path = tmp_path / 'native.lance'
    lance.write_dataset(pa.table({'x': list(range(rows)), 's': [f'v{i}' for i in range(rows)]}), str(path))
    # The native fast path exists only for an exactly pinned table version.
    version = lance.dataset(str(path)).version
    return fixture(LanceSource(LanceScanSpec(uri=str(path), version=version, batch_size=batch_size)), bounds=bounds)


def _open(snapshot, split, services, cursor=None):
    return source.open_source_reader(snapshot, split, cursor=cursor, services=services,
                                     register_opening=register_opening)


def _ordinary(snapshot, split, services):
    reader = _open(snapshot, split, services)
    try:
        return collect(reader)
    finally:
        reader.close()


def test_undelivered_slice_is_captured_with_original_identity_and_replayed(tmp_path):
    snapshot, split, services = _lance(tmp_path)
    expected = _ordinary(snapshot, split, services)
    reader = _open(snapshot, split, services)
    assert reader.supports_native_batches()
    piece = reader.next_arrow_batch(3, services.bounds.max_batch_bytes)
    assert piece.num_rows == 3 and reader.read_sequence == 3
    native = reader.pending_native
    assert (native.fragment_id, native.row_offset, native.start_sequence, native.row_count) == (0, 0, 0, 3)
    # The real parent buffers stay counted while the slice is pending.
    assert reader.buffered_bytes >= piece.get_total_buffer_size() > 0
    capture = capture_source_state(reader, bounds=services.bounds)
    assert [r.record_id for r in capture.pending_records] == [r.record_id for r in expected[:3]]
    assert [r.source_position for r in capture.pending_records] == [r.source_position for r in expected[:3]]
    assert [r.sequence for r in capture.pending_records] == [0, 1, 2]
    assert capture.retained_bytes >= reader.buffered_bytes
    cursor, _, _ = persist_source_state(capture, store=services.store, bounds=services.bounds)
    assert cursor.next_sequence == 3 and len(cursor.pending_refs) == 3
    reader.close()
    restored = _open(snapshot, split, services, cursor=cursor)
    try:
        records = collect(restored)
    finally:
        restored.close()
    assert [r.record_id for r in records] == [r.record_id for r in expected]
    assert [r.inline['x'] for r in records] == list(range(6))


def test_partial_ack_advances_only_the_real_prefix(tmp_path):
    snapshot, split, services = _lance(tmp_path)
    expected = _ordinary(snapshot, split, services)
    reader = _open(snapshot, split, services)
    try:
        assert reader.supports_native_batches()
        reader.next_arrow_batch(3, services.bounds.max_batch_bytes)
        reader.acknowledge_native_rows(2)
        native = reader.pending_native
        assert (native.row_offset, native.start_sequence, native.row_count) == (2, 2, 1)
        capture = capture_source_state(reader, bounds=services.bounds)
        assert [r.record_id for r in capture.pending_records] == [expected[2].record_id]
        with pytest.raises(DataflowError):
            reader.acknowledge_native_rows(2)  # beyond the remaining real slice
        reader.acknowledge_native_rows(1)
        assert reader.pending_native is None
        assert capture_source_state(reader, bounds=services.bounds).pending_records == ()
    finally:
        reader.close()


def test_later_read_waits_for_actual_transfer_and_hold_released_at_end(tmp_path):
    # 16 SourceReader: a later read is allowed only after the prior remainder
    # actually transfers; capture or a new pull never acknowledges it.
    snapshot, split, services = _lance(tmp_path, rows=5, batch_size=8)
    reader = _open(snapshot, split, services)
    try:
        assert reader.supports_native_batches()
        first = reader.next_arrow_batch(3, services.bounds.max_batch_bytes)
        sequence = reader.read_sequence
        for pull in (lambda: reader.next_arrow_batch(3, services.bounds.max_batch_bytes), reader.next_record):
            with pytest.raises(DataflowError) as caught:
                pull()
            assert caught.value.code == 'CAPACITY_PENDING'
        capture_source_state(reader, bounds=services.bounds)
        assert reader.read_sequence == sequence and reader.pending_native.row_count == 3
        reader.acknowledge_native_rows(3)
        second = reader.next_arrow_batch(3, services.bounds.max_batch_bytes)
        assert first.num_rows == 3 and second.num_rows == 2
        assert reader.pending_native.start_sequence == 3
        reader.acknowledge_native_rows(2)
        assert reader.next_arrow_batch(3, services.bounds.max_batch_bytes) is None
        assert reader.pending_native is None and reader.buffered_bytes == 0 and reader.native_holdings == ()
    finally:
        reader.close()


def test_identity_at_and_native_holdings_follow_the_real_parent(tmp_path):
    snapshot, split, services = _lance(tmp_path, rows=6, batch_size=8)
    expected = _ordinary(snapshot, split, services)
    reader = _open(snapshot, split, services)
    try:
        assert reader.supports_native_batches()
        reader.next_arrow_batch(2, services.bounds.max_batch_bytes)
        native = reader.pending_native
        lineage = [native.identity_at(i) for i in range(native.row_count)]
        assert [x.record_id for x in lineage] == [r.record_id for r in expected[:2]]
        assert [dict(x.source_position) for x in lineage] == [dict(r.source_position) for r in expected[:2]]
        assert [x.sequence for x in lineage] == [0, 1]
        with pytest.raises(DataflowError):
            native.identity_at(2)
        holdings = reader.native_holdings
        # One live parent (remainder and returned slice share it), charged once.
        assert len(holdings) == 1 and holdings[0].backing_bytes > 0
        assert holdings[0].backing_bytes == holdings[0].body_charge
        assert reader.hydration_bytes == 0
        assert reader.retained_bytes >= reader.buffered_bytes > 0
        reader.acknowledge_native_rows(1)
        assert reader.pending_native.identity_at(0).record_id == expected[1].record_id
    finally:
        reader.close()
    assert reader.native_holdings == ()


def test_slice_never_exceeds_the_capturable_pending_window(tmp_path):
    from test_runtime_v3_s import make_bounds
    snapshot, split, services = _lance(tmp_path, rows=6, batch_size=8,
                                       bounds=make_bounds(max_nodes=65536, max_pending_events=2))
    reader = _open(snapshot, split, services)
    try:
        assert reader.supports_native_batches()
        piece = reader.next_arrow_batch(6, services.bounds.max_batch_bytes)
        assert services.bounds.max_pending_events == 2 and piece.num_rows == 2
        assert len(capture_source_state(reader, bounds=services.bounds).pending_records) == 2
    finally:
        reader.close()


def test_acknowledge_output_clears_native_pending(tmp_path):
    snapshot, split, services = _lance(tmp_path)
    reader = _open(snapshot, split, services)
    try:
        assert reader.supports_native_batches()
        reader.next_arrow_batch(2, services.bounds.max_batch_bytes)
        reader.acknowledge_output()
        assert reader.pending_native is None
    finally:
        reader.close()


def test_probe_slice_is_pending_until_confirmed_and_captured_with_identity(tmp_path):
    snapshot, split, services = _lance(tmp_path, rows=4, batch_size=4)
    expected = _ordinary(snapshot, split, services)
    reader = _open(snapshot, split, services)
    scan = reader.pinned_keys('x', positions=True)
    assert scan is not None
    try:
        _, count, _ = scan.advance(2, services.bounds.max_row_bytes)
        assert count == 2 and reader.pending_native.row_count == 2
        capture = capture_source_state(reader, bounds=services.bounds)
        assert [r.record_id for r in capture.pending_records] == [r.record_id for r in expected[:2]]
        assert [r.inline for r in capture.pending_records] == [dict(r.inline) for r in expected[:2]]
        with pytest.raises(DataflowError) as caught:
            scan.advance(2, services.bounds.max_row_bytes)
        assert caught.value.code == 'CAPACITY_PENDING' and reader.read_sequence == 2
        assert len(reader.native_holdings) == 1
        reader.acknowledge_native_rows(2)  # the probe output actually transferred
        scan.advance(2, services.bounds.max_row_bytes)
        assert reader.pending_native.start_sequence == 2
    finally:
        scan.close()
        reader.close()
    assert reader.pending_native is None


def test_chunk_wrapped_reader_refuses_pinned_probe():
    from demiflow.execution.sources import source_readers as sr
    reader = sr.LanceReader.__new__(sr.LanceReader)
    reader._chunk_services_base, reader._chunk_wrapped = None, True
    with pytest.raises(DataflowError, match='chunk boundary'):
        reader.pinned_keys('x', positions=True)


# -- 09 Q4: cold native batch keeps the ordinary Record identity ------------------

def _lineage(identity):
    return (identity.record_id, dict(identity.source_position), identity.sequence,
            identity.schema_ref, tuple(identity.material_refs))


def _record_lineage(record):
    return (record.record_id, dict(record.source_position), record.sequence,
            record.schema_ref, tuple(record.material_refs))


def test_cold_native_identity_equals_ordinary_record_field_by_field(tmp_path):
    snapshot, split, services = _lance(tmp_path, rows=6, batch_size=4)
    expected = _ordinary(snapshot, split, services)
    assert expected[0].schema_ref is not None
    reader = _open(snapshot, split, services)  # cold: nothing read before the batch
    try:
        assert reader.supports_native_batches()
        got = []
        while True:
            piece = reader.next_arrow_batch(3, services.bounds.max_batch_bytes)
            if piece is None:
                break
            native = reader.pending_native
            got.extend(_lineage(native.identity_at(i)) for i in range(native.row_count))
            # Captured pending Records carry the very same five fields.
            capture = capture_source_state(reader, bounds=services.bounds)
            assert [_record_lineage(r) for r in capture.pending_records] == got[-native.row_count:]
            reader.acknowledge_native_rows(native.row_count)
        assert got == [_record_lineage(r) for r in expected]
    finally:
        reader.close()


def test_schema_store_failure_neither_moves_cursor_nor_exposes_pending(tmp_path):
    snapshot, split, services = _lance(tmp_path, rows=4, batch_size=4)
    reader = _open(snapshot, split, services)
    try:
        assert reader.supports_native_batches()
        put = reader._schemas.put
        def refuse(schema):
            raise DataflowError('BUDGET_EXCEEDED', 'schema store refused')
        reader._schemas.put = refuse
        with pytest.raises(DataflowError, match='schema store refused'):
            reader.next_arrow_batch(2, services.bounds.max_batch_bytes)
        assert reader.read_sequence == 0 and reader.pending_native is None
        assert reader.buffered_bytes == 0 and reader.native_holdings == ()
        reader._schemas.put = put
        piece = reader.next_arrow_batch(2, services.bounds.max_batch_bytes)
        assert piece.num_rows == 2 and reader.pending_native.identity_at(0).schema_ref is not None
    finally:
        reader.close()


def test_new_parent_is_admitted_before_any_reference_is_exposed(tmp_path):
    snapshot, split, services = _lance(tmp_path, rows=4, batch_size=4)
    reader = _open(snapshot, split, services)
    try:
        assert reader.supports_native_batches()
        seen = []
        def frame(function, *args, **kwargs):
            seen.append((args[0], reader.buffered_bytes, reader.pending_native))
            raise DataflowError('BUDGET_EXCEEDED', 'original frame grant exhausted')
        reader.bind_frame_call(frame)
        with pytest.raises(DataflowError, match='frame grant exhausted'):
            reader.next_arrow_batch(2, services.bounds.max_batch_bytes)
        # Admission saw the full parent before it was held or exposed.
        assert seen and seen[0][0] > 0 and seen[0][1] == 0 and seen[0][2] is None
        assert reader.read_sequence == 0 and reader.pending_native is None and reader.native_holdings == ()
    finally:
        reader.bind_frame_call(None)
        reader.close()


def test_failed_tail_keeps_original_holding_and_lineage(tmp_path):
    snapshot, split, services = _lance(tmp_path, rows=5, batch_size=8)
    expected = _ordinary(snapshot, split, services)
    reader = _open(snapshot, split, services)
    try:
        assert reader.supports_native_batches()
        reader.next_arrow_batch(3, services.bounds.max_batch_bytes)
        reader.acknowledge_native_rows(1)  # only the first row actually transferred
        held = reader.buffered_bytes
        with pytest.raises(DataflowError):
            reader.next_arrow_batch(3, services.bounds.max_batch_bytes)
        native = reader.pending_native
        assert reader.buffered_bytes == held > 0 and native.row_count == 2
        assert [_lineage(native.identity_at(i)) for i in range(2)] == [_record_lineage(r) for r in expected[1:3]]
        capture = capture_source_state(reader, bounds=services.bounds)
        assert [_record_lineage(r) for r in capture.pending_records] == [_record_lineage(r) for r in expected[1:3]]
    finally:
        reader.close()


def test_native_revision_advances_on_accept_handoff_ack_and_release(tmp_path):
    snapshot, split, services = _lance(tmp_path, rows=2, batch_size=8)
    reader = _open(snapshot, split, services)
    try:
        assert reader.supports_native_batches()
        revisions = [reader._native_revision]
        reader.next_arrow_batch(2, services.bounds.max_batch_bytes)  # accept parent + handoff
        revisions.append(reader._native_revision)
        reader.acknowledge_native_rows(2)  # ack + real release of the last reference
        revisions.append(reader._native_revision)
        assert revisions[0] < revisions[1] < revisions[2] and reader.native_holdings == ()
    finally:
        reader.close()
