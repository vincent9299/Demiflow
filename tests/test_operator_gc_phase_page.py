"""Bounded GC phases preserve durable order, real leases and retry authority."""
import pytest

from demiflow.execution.storage import gc
from demiflow.execution.storage.lease import exclusive_object_here
from test_operator_gc_refund_page import retired


def test_pages_hold_actual_objects_and_commit_each_phase_before_physical_change(retired, monkeypatch):
    with retired(10) as (ledger, store, refs, head, memory, available, collect):
        journal, before, files = ledger.journal, available(), store.open_file_slots
        prepared, quarantined = [], []
        prepare, quarantine, remove = journal.prepare_operator_gc_page, journal.confirm_operator_gc_quarantine_page, gc._remove_quarantined
        def observe_prepare(fence, items):
            prepared.append(len(items))
            assert memory.retained > 8192
            for store_id, digest, _, _, _, proof in items:
                assert exclusive_object_here(store.root, store_id, digest, proof['object_version'],
                    path=store.root / store_id / 'objects' / digest)
            ids = prepare(fence, items)
            # A separate reader sees the committed phase before any rename.
            with journal._connection() as db:
                for gc_id in ids:
                    assert db.execute('SELECT status FROM runtime_dataflow_gc WHERE gc_id=?', (gc_id,)).fetchone() == ('prepared',)
            return ids
        def observe_quarantine(fence, items):
            quarantined.append(len(items))
            with journal._connection() as db:
                for gc_id, proof in items:
                    store_id, digest, status = db.execute('SELECT store_id,digest,status FROM runtime_dataflow_gc WHERE gc_id=?', (gc_id,)).fetchone()
                    assert status == 'prepared'
                    assert not (store.root / store_id / 'objects' / digest).exists()
                    assert exclusive_object_here(store.root, store_id, digest, proof['object_version'],
                        path=store.root / store_id / 'gc' / gc_id)
            return quarantine(fence, items)
        def observe_unlink(journal, fence, item, **kwargs):
            with journal._connection() as db:
                assert db.execute('SELECT status FROM runtime_dataflow_gc WHERE gc_id=?', (item['gc_id'],)).fetchone() == ('quarantined',)
            return remove(journal, fence, item, **kwargs)
        monkeypatch.setattr(journal, 'prepare_operator_gc_page', observe_prepare)
        monkeypatch.setattr(journal, 'confirm_operator_gc_quarantine_page', observe_quarantine)
        monkeypatch.setattr(gc, '_remove_quarantined', observe_unlink)
        result = collect()
        assert result['blocked'] is None and result['removed'] == 10
        assert prepared == quarantined == [8, 2]
        assert available() == before + sum(ref.size_bytes for ref in refs)
        assert store.open_file_slots == files and memory.retained == 0
        assert store.inspect(head) and not any(store.inspect(ref) for ref in refs)


@pytest.mark.parametrize('phase', ['prepare', 'quarantine'])
@pytest.mark.parametrize('lost_reply', [False, True])
def test_phase_rollback_and_lost_reply_preserve_original_idempotent_retry(retired, monkeypatch, phase, lost_reply):
    with retired(3) as (ledger, store, refs, head, _, available, collect):
        journal, before = ledger.journal, available()
        name = 'prepare_operator_gc_page' if phase == 'prepare' else 'confirm_operator_gc_quarantine_page'
        helper = '_prepare_dataflow_gc_in_transaction' if phase == 'prepare' else '_confirm_dataflow_gc_quarantine_in_transaction'
        page, one = getattr(journal, name), getattr(journal, helper)
        mutations = []
        def fail_after_second(*args, **kwargs):
            value = one(*args, **kwargs)
            mutations.append(True)
            if len(mutations) == 2:
                raise OSError('interrupt after second phase mutation')
            return value
        def unavailable(fence, items):
            if lost_reply:
                page(fence, items)
            else:
                with monkeypatch.context() as fault:
                    fault.setattr(journal, helper, fail_after_second)
                    with pytest.raises(OSError, match='second phase mutation'):
                        page(fence, items)
                with journal._connection() as db:
                    statuses = db.execute('SELECT status FROM runtime_dataflow_gc').fetchall()
                    assert statuses == ([] if phase == 'prepare' else [('prepared',)] * 3)
            assert available() == before
            raise OSError('original phase reply unavailable')
        with monkeypatch.context() as fault:
            fault.setattr(journal, name, unavailable)
            result = collect()
        assert result['blocked'] and result['removed'] == 3
        assert available() == before + sum(ref.size_bytes for ref in refs)
        assert store.inspect(head) and collect()['bytes'] == 0


@pytest.mark.parametrize('phase', ['prepare', 'quarantine'])
def test_unavailable_phase_keeps_charge_and_recovers_through_original_intents(retired, monkeypatch, phase):
    with retired(3) as (ledger, store, refs, head, _, available, collect):
        before = available()
        def unavailable(*args, **kwargs):
            raise OSError('original phase storage unavailable')
        names = (('prepare_operator_gc_page', 'prepare_dataflow_gc') if phase == 'prepare'
                 else ('confirm_operator_gc_quarantine_page', 'confirm_dataflow_gc_quarantine'))
        with monkeypatch.context() as fault:
            for name in names:
                fault.setattr(ledger.journal, name, unavailable)
            result = collect()
        assert result['blocked'] and result['removed'] == result['bytes'] == 0
        assert available() == before
        if phase == 'prepare':
            assert all(store.inspect(ref) for ref in refs)
        result = collect()
        assert result['blocked'] is None and result['removed'] == 3
        assert available() == before + sum(ref.size_bytes for ref in refs)
        assert store.inspect(head) and collect()['bytes'] == 0


def test_original_file_allowance_flushes_smaller_pages_without_losing_progress(retired, monkeypatch):
    with retired(4) as (ledger, store, refs, head, memory, available, collect):
        before, pages, files = available(), [], store.open_file_slots
        prepare = ledger.journal.prepare_operator_gc_page
        def observed(fence, items):
            pages.append(len(items))
            return prepare(fence, items)
        monkeypatch.setattr(ledger.journal, 'prepare_operator_gc_page', observed)
        # Real shared slots, not an advisory or widened per-collector limit.
        with store.file_slots(store.available_file_slots() - 6):
            result = collect()
        assert result['blocked'] is None and result['removed'] == 4
        assert pages == [1, 1, 1, 1]
        assert available() == before + sum(ref.size_bytes for ref in refs)
        assert store.open_file_slots == files and memory.retained == 0 and store.inspect(head)


def test_interrupted_page_acquisition_closes_every_actual_lease_and_memory_hold(retired, monkeypatch):
    with retired(3) as (_, store, refs, head, memory, available, collect):
        before, files, seen = available(), store.open_file_slots, []
        verify = gc._verify_file
        def interrupt(*args, **kwargs):
            seen.append(True)
            if len(seen) == 2:
                raise KeyboardInterrupt('stop while acquiring the second original object')
            return verify(*args, **kwargs)
        with monkeypatch.context() as fault:
            fault.setattr(gc, '_verify_file', interrupt)
            with pytest.raises(KeyboardInterrupt):
                collect()
        assert store.open_file_slots == files and memory.retained == 0
        assert available() == before and all(store.inspect(ref) for ref in refs)
        assert collect()['removed'] == 3 and store.inspect(head)


def test_large_bodies_keep_scalar_locks_and_small_pages_bound_total_verified_bytes(retired, monkeypatch):
    payloads = [b'a' * (700 << 10), b'b' * (700 << 10), b'c' * ((1 << 20) + 1), b'd']
    with retired(4, payloads=payloads) as (ledger, store, refs, head, _, available, collect):
        before, pages, large = available(), [], []
        page, one = ledger.journal.prepare_operator_gc_page, ledger.journal.prepare_dataflow_gc
        def observe_page(fence, items):
            pages.append(sum(item[2] for item in items))
            return page(fence, items)
        def observe_scalar(fence, **kwargs):
            if kwargs['size'] > 1 << 20:
                large.append(kwargs['size'])
            return one(fence, **kwargs)
        monkeypatch.setattr(ledger.journal, 'prepare_operator_gc_page', observe_page)
        monkeypatch.setattr(ledger.journal, 'prepare_dataflow_gc', observe_scalar)
        result = collect()
        assert result['blocked'] is None and result['removed'] == 4
        assert pages and max(pages) <= 1 << 20 and large == [(1 << 20) + 1]
        assert available() == before + sum(ref.size_bytes for ref in refs)
        assert store.inspect(head) and not any(store.inspect(ref) for ref in refs)


@pytest.mark.parametrize('phase', ['prepare', 'quarantine'])
def test_expired_phase_does_not_start_more_scalar_transactions(retired, monkeypatch, phase):
    with retired(3) as (ledger, store, refs, head, memory, available, collect):
        before, files, expired, retries = available(), store.open_file_slots, [False], []
        check = gc._check_time
        def deadline(value):
            if expired[0]:
                raise gc.UnprovenGC('original maintenance deadline exhausted')
            return check(value)
        def exhausted(*args, **kwargs):
            expired[0] = True
            raise OSError('original phase exhausted its remaining deadline')
        def unexpected_retry(*args, **kwargs):
            retries.append(True)
            raise AssertionError('expired maintenance started another SQL operation')
        page, scalar = (('prepare_operator_gc_page', 'prepare_dataflow_gc') if phase == 'prepare'
                        else ('confirm_operator_gc_quarantine_page', 'confirm_dataflow_gc_quarantine'))
        with monkeypatch.context() as fault:
            fault.setattr(gc, '_check_time', deadline)
            fault.setattr(ledger.journal, page, exhausted)
            fault.setattr(ledger.journal, scalar, unexpected_retry)
            result = collect()
        assert result['blocked'] and result['removed'] == result['bytes'] == 0 and not retries
        assert available() == before and store.open_file_slots == files and memory.retained == 0
        assert collect()['removed'] == 3 and store.inspect(head)


def test_collection_reads_only_its_remaining_object_budget(retired, monkeypatch):
    from demiflow.execution.journal import operator_gc
    original = operator_gc.candidates
    pages = []

    def inspect(*args, **kwargs):
        rows = original(*args, **kwargs)
        pages.append((kwargs['limit'], len(rows)))
        return rows

    with retired(5) as (_, store, refs, head, memory, available, collect):
        monkeypatch.setattr(operator_gc, 'candidates', inspect)
        result = collect(max_objects=2)
        assert result['removed'] == 2 and result['blocked'] is None
        assert pages == [(2, 2)]
        assert store.inspect(head) and memory.retained == 0


def test_unbound_store_cannot_refund_or_reopen_per_object(retired, monkeypatch):
    from types import SimpleNamespace
    from demiflow.execution.storage import lease
    with retired(4) as (_, store, refs, _, _, available, collect):
        before = available()
        with monkeypatch.context() as guard:
            guard.setattr(lease, 'collector_domain', lambda *a, **kw: pytest.fail('unexpected reopen'))
            report = collect(store=SimpleNamespace(store_id=store.store_id, reclamation_binding=None))
        assert report['removed'] == report['bytes'] == 0 and available() == before
        assert 'original reclamation binding' in report['blocked']
        assert report['next_cursor'] == ('', '')  # No page of ineligible objects.
        assert collect(store=store)['removed'] >= len(refs)
