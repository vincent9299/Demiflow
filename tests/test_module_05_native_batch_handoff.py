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
from test_module_05_native_residual import snapshot16_double  # noqa: F401

# Q3: until 16 commits the required non_native_retained_bytes, every snapshot
# here uses the test-only double of the frozen 16 value (module evidence only).
pytestmark = pytest.mark.usefixtures('snapshot16_double')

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
        assert reader.pending_native is None and reader.buffered_bytes == 0 and reader.native_holdings.holdings == ()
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
        holdings = reader.native_holdings.holdings
        # One live parent (remainder and returned slice share it), charged once.
        assert len(holdings) == 1 and holdings[0][1].backing_bytes > 0
        assert holdings[0][1].backing_bytes == holdings[0][1].body_charge
        assert reader.hydration_bytes == 0
        assert reader.retained_bytes >= reader.buffered_bytes > 0
        reader.acknowledge_native_rows(1)
        assert reader.pending_native.identity_at(0).record_id == expected[1].record_id
    finally:
        reader.close()
    assert reader.native_holdings.holdings == ()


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
        assert len(reader.native_holdings.holdings) == 1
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
        assert reader.buffered_bytes == 0 and reader.native_holdings.holdings == ()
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
        assert reader.read_sequence == 0 and reader.pending_native is None and reader.native_holdings.holdings == ()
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
        assert revisions[0] < revisions[1] < revisions[2] and reader.native_holdings.holdings == ()
    finally:
        reader.close()


# -- M09-M16-PUBLIC-BACKING-HOLDING-FACTS (16 NativeHoldingSnapshot) ---------------
# Contract double for 09 FrameWorkspace.account_native(provider, snapshot):
# test-only, injected through the public bind_native_accounting boundary. It
# admits proposed additions against a byte limit and observes removals.

class AccountDouble:
    """Test-only stand-in for the 09 physical account (decision #native-holdings)."""
    def __init__(self, limit=None):
        self.limit, self.calls, self.committed = limit, [], {}

    def __call__(self, owner, snapshot):
        from demiflow.execution.contracts.buffer_layout import NativeHoldingSnapshot
        assert type(snapshot) is NativeHoldingSnapshot
        previous = self.committed.get(id(owner))
        if previous is not None and snapshot.revision <= previous.revision:
            raise DataflowError('INVALID_CONTRACT', 'stale native revision')
        size = sum(f.backing_bytes + f.layout_bytes for _, f in snapshot.holdings)
        if self.limit is not None and size > self.limit:
            raise DataflowError('CAPACITY_PENDING', 'native holding awaits workspace')
        self.calls.append(snapshot)
        self.committed[id(owner)] = snapshot


def test_holdings_are_16_snapshots_admitted_before_exposure_and_released(tmp_path):
    from demiflow.execution.contracts.buffer_layout import NativeHoldingSnapshot, native_buffer_holding_facts
    snapshot, split, services = _lance(tmp_path, rows=5, batch_size=8)
    reader = _open(snapshot, split, services)
    account, wakes = AccountDouble(), []
    try:
        assert reader.supports_native_batches()
        reader.bind_native_accounting(account, bounds=services.bounds)
        reader.bind_native_wakeup(lambda: wakes.append(reader.native_holdings.revision))
        assert account.calls[-1].holdings == ()  # binding submits the current snapshot
        piece = reader.next_arrow_batch(3, services.bounds.max_batch_bytes)
        current = reader.native_holdings
        assert type(current) is NativeHoldingSnapshot and len(current.holdings) == 1
        hold_id, facts = current.holdings[0]
        # Real parent/layout facts of 16, pinned; full body charge.
        assert facts == native_buffer_holding_facts(facts.block, bounds=services.bounds)
        assert facts.body_charge == facts.backing_bytes > 0
        # The parent was proposed (revision+1, with the hold) before exposure.
        proposals = [s for s in account.calls if s.holdings]
        assert proposals[0].holdings[0][0] == hold_id
        reader.acknowledge_native_rows(3)
        reader.next_arrow_batch(3, services.bounds.max_batch_bytes)
        reader.acknowledge_native_rows(2)
        assert reader.next_arrow_batch(3, services.bounds.max_batch_bytes) is None
        assert reader.native_holdings.holdings == () and account.calls[-1].holdings == ()
        revisions = [s.revision for s in account.calls]
        assert revisions == sorted(set(revisions))  # strictly monotonic local revisions
        assert wakes and wakes == sorted(wakes)
    finally:
        reader.close()


def test_rejected_proposal_changes_no_hold_revision_or_cursor_and_retries(tmp_path):
    snapshot, split, services = _lance(tmp_path, rows=4, batch_size=4)
    reader = _open(snapshot, split, services)
    try:
        assert reader.supports_native_batches()
        account = AccountDouble(limit=1)  # one byte short of any parent
        reader.bind_native_accounting(account, bounds=services.bounds)
        before = reader.native_holdings
        with pytest.raises(DataflowError) as caught:
            reader.next_arrow_batch(2, services.bounds.max_batch_bytes)
        assert caught.value.code == 'CAPACITY_PENDING'
        after = reader.native_holdings
        assert after == before and reader.read_sequence == 0 and reader.pending_native is None
        account.limit = None  # a real wake: workspace became available
        piece = reader.next_arrow_batch(2, services.bounds.max_batch_bytes)
        assert piece.num_rows == 2 and reader.native_holdings.revision > before.revision
    finally:
        reader.close()


def test_probe_parent_is_a_hold_replaced_only_after_release(tmp_path):
    snapshot, split, services = _lance(tmp_path, rows=6, batch_size=2)
    reader = _open(snapshot, split, services)
    scan = reader.pinned_keys('x', positions=True)
    account = AccountDouble()
    reader.bind_native_accounting(account, bounds=services.bounds)
    try:
        _, count, _ = scan.advance(2, services.bounds.max_row_bytes)
        first = reader.native_holdings.holdings
        assert count == 2 and len(first) == 1
        reader.acknowledge_native_rows(2)
        scan.advance(2, services.bounds.max_row_bytes)
        second = reader.native_holdings.holdings
        assert len(second) == 1 and second[0][0] != first[0][0]
    finally:
        scan.close()
        reader.close()
    assert reader.native_holdings.holdings == () and account.calls[-1].holdings == ()


def test_close_failure_keeps_holdings_until_successful_retry(tmp_path):
    snapshot, split, services = _lance(tmp_path, rows=4, batch_size=8)
    reader = _open(snapshot, split, services)
    account = AccountDouble()
    reader.bind_native_accounting(account, bounds=services.bounds)
    assert reader.supports_native_batches()
    reader.next_arrow_batch(2, services.bounds.max_batch_bytes)
    real = reader._batch_scan
    class FailOnce:
        failed = False
        def close(self):
            if not self.failed:
                self.failed = True
                raise OSError('scan close')
            real.close()
    reader._batch_scan = FailOnce()
    with pytest.raises(OSError):
        reader.close()
    assert len(reader.native_holdings.holdings) == 1  # still held, still reported
    reader.close()
    assert reader.native_holdings.holdings == () and account.calls[-1].holdings == ()
