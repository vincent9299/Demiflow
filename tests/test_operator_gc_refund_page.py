"""Real removed objects settle in bounded pages without weakening GC authority."""
from contextlib import contextmanager
from functools import partial
import time

import pytest

from demiflow.execution.checkpoint.operator_workspace import OperatorVerificationWorkspace
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.storage import gc
from demiflow.execution.storage.operator_gc import collect_retired_operator_material
from test_checkpoint_capture_registration import _amounts
from test_operator_checkpoint_journal import persist, saved_value
from test_operator_checkpoint_storage import online_worker_store


@pytest.fixture
def retired(tmp_path, monkeypatch):
    # Direct ledger tests register synthetic births. Keep their original
    # preparation; actual default Worker/cold recovery is tested separately.
    from demiflow.execution.action_driver import dataflow
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow',
        partial(dataflow.compile_physical_dataflow, _operator_checkpoints=False))

    @contextmanager
    def prepare(count=10, *, payloads=None):
        with online_worker_store(tmp_path) as values:
            execution, ledger, candidate, _, _, store, _ = values
            payloads = [f'original material {i}'.encode() for i in range(count)] if payloads is None else payloads
            assert len(payloads) == count
            refs = tuple(store.put(iter((raw,)), max_bytes=max(256, len(raw)),
                media_type='application/octet-stream') for raw in payloads)
            cid, head, _ = persist(execution, ledger, saved_value(candidate))
            assert ledger.confirm(cid)
            ledger.finish(cid)
            plan = identity(['checkpoint-plan-reservation-v1', ledger.run['run_id'], ledger.action_id,
                             execution._physical.plan_id])
            memory = OperatorVerificationWorkspace(capacity=4 << 20, bounds=execution._bounds,
                                                   deadline=time.monotonic() + 30)
            def available():
                return _amounts(ledger.journal)[1][plan]
            def collect(*, max_objects=16, **kwargs):
                result = collect_retired_operator_material(execution._action,
                    bounds=execution._bounds, max_objects=max_objects, metadata_holding=memory.holding, **kwargs)
                assert memory.retained == 0
                return result
            yield ledger, store, refs, head, memory, available, collect
    return prepare


def test_page_refunds_only_after_original_fds_close_and_root_remains_held(retired, monkeypatch):
    from demiflow.execution.storage.lease import shared_here, exclusive_object_here
    with retired() as (ledger, store, refs, head, memory, available, collect):
        before, pages = available(), []
        finish = ledger.journal.finish_dataflow_gc_page
        def observed(fence, items):
            pages.append(len(items))
            assert 0 < memory.retained <= memory.capacity
            assert shared_here(store.root, store.reclamation_binding['root_identity']['root_v2'])
            with ledger.journal._connection() as db:
                for gc_id, proof in items:
                    row = db.execute('SELECT store_id,digest,status FROM runtime_dataflow_gc WHERE gc_id=?',
                                     (gc_id,)).fetchone()
                    assert row[2] == 'quarantined'
                    assert not exclusive_object_here(store.root, *row[:2], proof['object_version'], removed=True)
                    assert not (store.root / row[0] / 'objects' / row[1]).exists()
            return finish(fence, items)
        monkeypatch.setattr(ledger.journal, 'finish_dataflow_gc_page', observed)
        result = collect()
        assert result['blocked'] is None and result['removed'] == len(refs)
        assert result['bytes'] == sum(ref.size_bytes for ref in refs)
        assert pages == [8, 2]
        assert available() == before + result['bytes']
        assert store.inspect(head) and not any(store.inspect(ref) for ref in refs)
        assert collect()['bytes'] == 0


@pytest.mark.parametrize('point', [
    'after_prepare', 'after_rename', 'after_quarantine', 'after_unlink', 'after_refund'])
def test_page_physical_faults_keep_exact_original_receipts_and_refund_once(retired, monkeypatch, point):
    with retired(3) as (ledger, store, refs, head, _, available, collect):
        before, observed = available(), []
        def interrupt(actual):
            if actual == point and not observed:
                observed.append(actual)
                raise RuntimeError('interrupt original physical collector')
        with monkeypatch.context() as fault:
            fault.setattr(gc, '_fault', interrupt)
            assert collect()['blocked'] and observed == [point]
        assert collect()['blocked'] is None
        assert available() == before + sum(ref.size_bytes for ref in refs)
        assert store.inspect(head) and not any(store.inspect(ref) for ref in refs)
        assert collect()['bytes'] == 0
        with ledger.journal._connection() as db:
            assert db.execute("SELECT count(*) FROM runtime_dataflow_gc WHERE status!='done'").fetchone() == (0,)


@pytest.mark.parametrize('lost_reply', [False, True])
def test_failed_page_rolls_back_all_charges_and_scalar_retry_is_idempotent(retired, monkeypatch, lost_reply):
    with retired(3) as (ledger, store, refs, head, _, available, collect):
        journal, before, observed = ledger.journal, available(), []
        finish, one = journal.finish_dataflow_gc_page, journal._finish_dataflow_gc_in_transaction
        def fail_after_mutation(db, gc_id, **kwargs):
            amount = one(db, gc_id, **kwargs)
            observed.append(gc_id)
            if len(observed) == 2:
                raise OSError('interrupt after second original refund mutation')
            return amount
        def fail_page(fence, items):
            assert len(items) == 3
            if lost_reply:
                finish(fence, items)
            else:
                with monkeypatch.context() as fault:
                    fault.setattr(journal, '_finish_dataflow_gc_in_transaction', fail_after_mutation)
                    with pytest.raises(OSError, match='second original refund'):
                        finish(fence, items)
                assert available() == before
                with journal._connection() as db:
                    assert db.execute("SELECT count(*) FROM runtime_dataflow_gc WHERE status='quarantined'").fetchone() == (3,)
            raise OSError('original page reply unavailable')
        with monkeypatch.context() as fault:
            fault.setattr(journal, 'finish_dataflow_gc_page', fail_page)
            result = collect()
            assert result['blocked'] and result['removed'] == 3
            assert result['bytes'] == (0 if lost_reply else sum(ref.size_bytes for ref in refs))
        assert available() == before + sum(ref.size_bytes for ref in refs)
        assert store.inspect(head) and not any(store.inspect(ref) for ref in refs)
        assert collect()['bytes'] == 0


def test_unsettled_page_keeps_charge_until_original_missing_object_reconciliation(retired, monkeypatch):
    with retired(3) as (ledger, store, refs, head, _, available, collect):
        before = available()
        def unavailable(*args, **kwargs):
            raise OSError('temporary journal outage')
        with monkeypatch.context() as fault:
            fault.setattr(ledger.journal, 'finish_dataflow_gc_page', unavailable)
            fault.setattr(ledger.journal, 'finish_dataflow_gc', unavailable)
            result = collect()
            assert result['blocked'] and result['bytes'] == result['removed'] == 0
            assert available() == before
            assert not any(store.inspect(ref) for ref in refs)
        result = collect()
        assert result['blocked'] is None and result['removed'] == 3
        assert available() == before + sum(ref.size_bytes for ref in refs)
        assert store.inspect(head) and collect()['bytes'] == 0


def test_one_live_reader_does_not_block_other_original_refunds(retired):
    with retired(3) as (_, store, refs, head, _, available, collect):
        before = available()
        reader = store.read(refs[0], max_bytes=refs[0].size_bytes)
        try:
            assert next(reader)
            result = collect()
            assert result['blocked'] and result['removed'] == 2
            assert available() == before + sum(ref.size_bytes for ref in refs[1:])
            assert store.inspect(refs[0]) and store.inspect(head)
        finally:
            reader.close()
        result = collect()
        assert result['blocked'] is None and result['removed'] == 1
        assert available() == before + sum(ref.size_bytes for ref in refs)


@pytest.mark.parametrize('capacity', [1, 4200, 9000])
def test_refund_queue_uses_only_original_room_and_falls_back_when_full(retired, monkeypatch, capacity):
    with retired(4) as (ledger, store, refs, head, memory, available, collect):
        memory.capacity = capacity  # Constrain only page retention in this direct-ledger test.
        before, pages = available(), []
        finish = ledger.journal.finish_dataflow_gc_page
        def observed(fence, items):
            pages.append(len(items))
            return finish(fence, items)
        monkeypatch.setattr(ledger.journal, 'finish_dataflow_gc_page', observed)
        result = collect()
        assert result['blocked'] is None and result['removed'] == 4
        assert available() == before + sum(ref.size_bytes for ref in refs)
        assert store.inspect(head)
        if capacity <= 4200:
            assert not pages
        else:
            assert pages and max(pages) < 4


def test_bookkeeping_admission_releases_original_room_on_failure(retired):
    with retired(0) as (_, _, _, _, memory, _, _):
        for invalid in (-1, True, 0.5):
            with pytest.raises(DataflowError, match='nonnegative'):
                with memory.holding((), extra_bytes=invalid):
                    pytest.fail('invalid bookkeeping admission')
        with pytest.raises(RuntimeError, match='leave held page'):
            with memory.holding((), extra_bytes=4096):
                assert memory.retained >= 4096
                raise RuntimeError('leave held page')
        assert memory.retained == 0
