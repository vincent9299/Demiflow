"""Q3 (decision CONTRACT-DECISIONS-POST-REVIEW-20261204 #q3): 05 complete
same-revision NativeHoldingSnapshot with the required non_native_retained_bytes.

16 has not committed the new required field yet, so ``snapshot16_double``
injects a TEST-ONLY double of the frozen value at its public module boundary
(demiflow.execution.contracts.buffer_layout.NativeHoldingSnapshot). It
validates exactly what the decision fixes: required int63>=0 residual, bounded
unique hold ids and the real 16 BufferHoldingFacts. 05's real code is tested;
this is module evidence, not the real 16 combination.
"""
from dataclasses import dataclass

import pytest
import pyarrow as pa

from demiflow.data.sources import LanceSource, FileSource
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.sources import snapshots as source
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


@pytest.fixture
def snapshot16_double(monkeypatch):
    from demiflow.execution.contracts import buffer_layout

    @dataclass(frozen=True)
    class NativeHoldingSnapshot:
        """Test-only double of the frozen 16 value (Q3)."""
        revision: int
        holdings: tuple
        non_native_retained_bytes: int  # required, no default

        def __post_init__(self):
            for name in ('revision', 'non_native_retained_bytes'):
                value = getattr(self, name)
                if type(value) is not int or not 0 <= value < 2 ** 63:
                    raise DataflowError('INVALID_CONTRACT', name + ' must be int63>=0')
            ids = [pair[0] for pair in self.holdings]
            if len(ids) != len(set(ids)) or any(type(p[1]) is not buffer_layout.BufferHoldingFacts
                                                for p in self.holdings):
                raise DataflowError('INVALID_CONTRACT', 'holdings need unique ids and real facts')

    monkeypatch.setattr(buffer_layout, 'NativeHoldingSnapshot', NativeHoldingSnapshot)
    return NativeHoldingSnapshot


class AccountDouble:
    """Test-only stand-in for 09 FrameWorkspace.account_native (Q3 semantics):
    native facts union plus each owner's explicit residual, within a limit."""
    def __init__(self, limit=None):
        self.limit, self.calls, self.committed, self.attempted, self.log = limit, [], {}, [], []

    def total(self, snapshot):
        spans = {}
        for _, facts in snapshot.holdings:
            spans[facts.identity] = facts.body_charge + facts.layout_bytes
        return sum(spans.values()) + snapshot.non_native_retained_bytes

    def __call__(self, owner, snapshot):
        previous = self.committed.get(id(owner))
        if previous is not None:
            if snapshot.revision < previous.revision or (
                    snapshot.revision == previous.revision and snapshot != previous):
                raise DataflowError('INVALID_CONTRACT', 'one revision carries two values')
        total = self.total(snapshot)
        self.attempted.append(total)
        if self.limit is not None and total > self.limit:
            self.log.append((total, self.limit, False))
            raise DataflowError('CAPACITY_PENDING', 'awaits original workspace')
        self.log.append((total, self.limit, True))
        self.calls.append(snapshot)
        self.committed[id(owner)] = snapshot


def _lance(tmp_path, rows=6, batch_size=4, pinned=True):
    lance = pytest.importorskip('lance')
    from demiflow.lance.model import LanceScanSpec
    path = tmp_path / 'q3.lance'
    lance.write_dataset(pa.table({'x': list(range(rows)), 's': [f'v{i}' for i in range(rows)]}), str(path))
    version = lance.dataset(str(path)).version if pinned else None
    return fixture(LanceSource(LanceScanSpec(uri=str(path), version=version, batch_size=batch_size)))


def _open(snapshot, split, services):
    return source.open_source_reader(snapshot, split, cursor=None, services=services,
                                     register_opening=register_opening)


def _pull(reader):
    """One pull: 'record', 'pending' (refused native hold) or the refusal code."""
    try:
        return reader.next_record().status
    except DataflowError as error:
        return error.code


def _first_row(snapshot, split, services):
    reader = _open(snapshot, split, services)
    try:
        return reader.next_record().record.record_id
    finally:
        reader.close()


def _represented(reader):
    return sum(reader._native_represented.values())


def test_cold_lance_residual_is_explicit_never_retained_minus_facts(tmp_path, snapshot16_double):
    # Original Q3 counterexample shape: old retained is far below facts body +
    # layout, so retained - facts is negative. The residual is explicit.
    snapshot, split, services = _lance(tmp_path, pinned=False)  # ordinary native-block rows
    reader = _open(snapshot, split, services)
    try:
        poll = reader.next_record()
        assert poll.status == 'record'
        value = reader.native_holdings
        facts = sum(f.body_charge + f.layout_bytes for _, f in value.holdings)
        # The naive "old retained minus facts" is a different number (it mixes
        # the reader's own layout estimate with 16 facts); 05 never uses it.
        assert value.holdings and reader.retained_bytes - facts != value.non_native_retained_bytes
        # residual is the reader's own non-native components only
        assert value.non_native_retained_bytes == reader.pending_record_bytes + reader.hydration_bytes
        assert value.non_native_retained_bytes + _represented(reader) == reader.retained_bytes
        assert value.non_native_retained_bytes >= 0
    finally:
        reader.close()


def test_same_revision_never_carries_two_values(tmp_path, snapshot16_double):
    snapshot, split, services = _lance(tmp_path)
    reader = _open(snapshot, split, services)
    try:
        first = reader.native_holdings
        assert reader.native_holdings == first  # unchanged state, same revision and value
        reader.next_record()  # residual (pending record) changes
        second = reader.native_holdings
        assert second.revision > first.revision
        assert second.non_native_retained_bytes != first.non_native_retained_bytes
    finally:
        reader.close()


def test_residual_growth_is_proposed_first_and_rejection_changes_nothing(tmp_path, snapshot16_double):
    snapshot, split, services = _lance(tmp_path, pinned=False)
    reader = _open(snapshot, split, services)
    account = AccountDouble()
    reader.bind_native_accounting(account, bounds=services.bounds)
    try:
        before = reader.native_holdings
        account.limit = account.total(before)  # exactly the current charge: no growth fits
        for _ in range(2):  # repeated refusals stay side-effect free
            outcome = _pull(reader)
            assert outcome in ('pending', 'CAPACITY_PENDING')
            assert reader.read_sequence == 0 and reader.pending_record is None
            assert reader.native_holdings.holdings == before.holdings
        account.limit = None  # a real wake: room became available
        expected = _first_row(snapshot, split, services)
        poll = reader.next_record()
        assert poll.status == 'record' and poll.record.record_id == expected  # nothing skipped
        grown = account.calls[-1]
        assert grown.non_native_retained_bytes >= 0 and grown.revision > before.revision
    finally:
        reader.close()


def test_exact_room_succeeds_and_one_byte_less_is_refused(tmp_path, snapshot16_double):
    # Each proposal is refused at one byte below its exact total (reader
    # unchanged) and accepted at exactly its total; nothing is skipped.
    snapshot, split, services = _lance(tmp_path, pinned=False)
    expected = _first_row(snapshot, split, services)
    reader = _open(snapshot, split, services)
    account = AccountDouble(limit=0)
    reader.bind_native_accounting(account, bounds=services.bounds)
    try:
        for _ in range(12):
            outcome = _pull(reader)
            if outcome == 'record':
                break
            assert outcome in ('pending', 'CAPACITY_PENDING') and reader.read_sequence == 0
            exact = account.attempted[-1]
            account.limit = exact - 1  # one byte short of the refused proposal
            if _pull(reader) == 'record':
                break  # a retried proposal may legitimately be smaller
            assert reader.read_sequence == 0 and account.attempted[-1] > account.limit
            account.limit = account.attempted[-1]  # exactly the proposal: must fit
        else:
            raise AssertionError('pull never fitted its exact proposals')
        assert reader.pending_record.record_id == expected and reader.read_sequence == 1
        # every accepted snapshot fitted the limit in force when it was offered
        assert all(total <= limit for total, limit, accepted in account.log if accepted and limit is not None)
        assert all(total > limit for total, limit, accepted in account.log if not accepted)
    finally:
        account.limit = None
        reader.close()


def test_native_batch_holds_carry_residual_and_last_release_reports_zero(tmp_path, snapshot16_double):
    snapshot, split, services = _lance(tmp_path, rows=5, batch_size=8)
    reader = _open(snapshot, split, services)
    account, wakes = AccountDouble(), []
    reader.bind_native_accounting(account, bounds=services.bounds)
    reader.bind_native_wakeup(lambda: wakes.append(1))
    try:
        assert reader.supports_native_batches()
        reader.next_arrow_batch(3, services.bounds.max_batch_bytes)
        value = reader.native_holdings
        assert len(value.holdings) == 1
        # the parent body is represented by the hold, not by the residual
        assert value.non_native_retained_bytes == reader.retained_bytes - reader.buffered_bytes
        held = value.holdings[0][1]
        reader.acknowledge_native_rows(3)
        reader.next_arrow_batch(3, services.bounds.max_batch_bytes)
        reader.acknowledge_native_rows(2)
        assert reader.next_arrow_batch(3, services.bounds.max_batch_bytes) is None
        last = account.calls[-1]
        assert last.holdings == () and last.non_native_retained_bytes == 0 and wakes
        # an old snapshot still pins its original parent after the owner released it
        assert held.block is not None and held.backing_bytes > 0
    finally:
        reader.close()
    assert reader.native_holdings.holdings == () and reader.native_holdings.non_native_retained_bytes == 0


def test_probe_hydration_is_residual_growth_and_release(tmp_path, snapshot16_double):
    snapshot, split, services = _lance(tmp_path, rows=4, batch_size=4)
    reader = _open(snapshot, split, services)
    scan = reader.pinned_keys('x', positions=True)
    account = AccountDouble()
    reader.bind_native_accounting(account, bounds=services.bounds)
    try:
        projected, count, _ = scan.next_probe(2, services.bounds.max_row_bytes)
        assert count == 2 and len(reader.native_holdings.holdings) == 1
        seen = []
        for record in scan.matched_records(*projected, pa.array([0, 1], type=pa.int64())):
            seen.append(reader.native_holdings.non_native_retained_bytes)
        assert seen and max(seen) > 0  # hydration charged while the table lived
        assert reader.hydration_bytes == 0  # released after its generator ended
        residuals = [s.non_native_retained_bytes for s in account.calls]
        assert max(residuals) > residuals[-1] or residuals[-1] == reader.native_holdings.non_native_retained_bytes
        reader.acknowledge_native_rows(count)
    finally:
        scan.close()
        reader.close()


def test_file_reader_decoder_body_moves_to_the_block_hold(tmp_path, snapshot16_double):
    import pyarrow.parquet as pq
    path = tmp_path / 'q3.parquet'
    pq.write_table(pa.table({'x': list(range(8))}), path, row_group_size=4)
    snapshot, split, services = fixture(FileSource('parquet', (str(path),), {}))
    reader = _open(snapshot, split, services)
    try:
        assert reader.next_record().status == 'record'
        value = reader.native_holdings
        assert value.holdings  # the decoded batch is a native block hold
        # decoder-held body is represented once (by the hold), not in residual
        body = sum(f.backing_bytes for _, f in value.holdings)
        assert value.non_native_retained_bytes <= reader.retained_bytes - min(body, reader._decode_hold)
        assert value.non_native_retained_bytes + _represented(reader) == reader.retained_bytes
    finally:
        reader.close()


def test_chunk_wrapper_includes_its_own_metadata_and_original_reader(tmp_path):
    from test_module_09_source_fixture import memory_source
    from test_runtime_v3_artifact_accounting import store_fixture
    with store_fixture(tmp_path) as (_, store, _), memory_source(3, store=store) as (reader, _):
        inner = reader.reader.native_holdings
        outer = reader.native_holdings
        assert outer.non_native_retained_bytes > inner.non_native_retained_bytes
        assert set(f.identity for _, f in outer.holdings) >= set(f.identity for _, f in inner.holdings)
