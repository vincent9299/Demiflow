"""Actual online file lifetime; 15 scope authorization is tested separately."""
from contextlib import closing
import time

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.errors import UnprovenGC
from demiflow.execution.storage import gc
from demiflow.execution.storage.lease import (
    ObjectFileLease, exclusive_access, exclusive_object_here, held_object_exclusive,
    object_lease_proof, shared_access,
)
from test_artifact_object_leases import _exclusive_probe
from test_module_14_collector_domain import prepared_domain, enter
from test_runtime_v3_artifact_accounting import consumed, store_fixture
from test_runtime_v3_published_gc import put


class ObservedIntent:
    """Observe physical calls without granting or refunding any real quota."""
    def __init__(self, journal, binding, item):
        self.original, self.directory = journal, journal.directory
        self.binding, self.item = binding, item
        self.confirmed = self.finished = 0

    def dataflow_gc_protocol(self):
        return self.original.dataflow_gc_protocol()

    def confirm_dataflow_gc_quarantine(self, fence, gc_id, *, physical_proof):
        target, quarantine = gc.gc_paths(self, self.item)
        assert not target.exists() and quarantine.exists()
        assert exclusive_object_here(self.directory / '.dataflow-store', self.item['store_id'],
            self.item['digest'], physical_proof['object_version'], path=quarantine)
        assert not _exclusive_probe(quarantine)
        self.item['status'] = 'quarantined'
        self.confirmed += 1

    def finish_dataflow_gc(self, fence, gc_id, *, physical_proof):
        assert self.item['status'] == 'quarantined'
        assert physical_proof == self.item['physical_proof']
        assert not any(path.exists() for path in gc.gc_paths(self, self.item))
        from demiflow.execution.storage.lease import shared_here
        assert shared_here(self.directory / '.dataflow-store', self.binding['root_identity']['root_v2'])
        assert not exclusive_object_here(self.directory / '.dataflow-store', self.item['store_id'],
            self.item['digest'], physical_proof['object_version'], removed=True)
        self.item['status'] = 'done'
        self.finished += 1
        return 0  # This observer is deliberately not the 15 accounting authority.


def intent(run, store, port):
    ref = put(store, b'original chunk bytes')
    path = store._object_path(ref)
    with enter(run, store, port) as (_, binding, host):
        with shared_access(store.root, store._lease_identity) as root_lease:
            with closing(ObjectFileLease(path=path, expected_size=ref.size_bytes, exclusive=True,
                    content_digest=ref.digest, root_lease=root_lease)) as lease:
                with held_object_exclusive(lease):
                    proof = object_lease_proof(lease, binding=binding, creator_host=host)
    item = dict(gc_id='g' * 64, store_id=ref.store_id, digest=ref.digest, bytes=ref.size_bytes,
        device=-1, inode=-1, status='prepared', mode='chunk_object', physical_proof=proof)
    return ref, ObservedIntent(run.journal, binding, item)


def reconcile(run, store, port, observer, *, deadline=None):
    deadline = time.monotonic() + 5 if deadline is None else deadline
    if observer.item['mode'] != 'chunk_object':
        return gc._reconcile(observer, run.fence, observer.item, deadline=deadline, bounds=store._bounds)
    # This test observes the original physical helper only. Actual03/08/15
    # domain preparation supplies its collector, while the observer still has
    # no scope permission and cannot refund a real reservation.
    with enter(run, store, port, deadline=deadline) as (view, binding, host):
        with view.file_slots(3):
            return gc._reconcile_chunk(observer, run.fence, observer.item,
                binding=binding, collector_host=host, deadline=deadline)


@pytest.mark.parametrize('fault', [None, 'after_rename', 'after_quarantine', 'after_unlink'])
def test_same_object_ex_survives_rename_and_physical_crash_reconciliation(tmp_path, monkeypatch, fault):
    with prepared_domain(tmp_path) as (run, store, port):
        ref, observer = intent(run, store, port)
        charged = consumed(run)
        target, quarantine = gc.gc_paths(observer, observer.item)
        if fault is not None:
            def fail(point):
                if point == fault:
                    raise OSError('crash at ' + fault)
            monkeypatch.setattr(gc, '_fault', fail)
            with pytest.raises(OSError, match='crash at'):
                reconcile(run, store, port, observer, deadline=time.monotonic() + 5)
            assert observer.finished == 0 and consumed(run) == charged
            monkeypatch.setattr(gc, '_fault', lambda point: None)
        assert reconcile(run, store, port, observer, deadline=time.monotonic() + 5) == 0
        assert observer.confirmed == 1 and observer.finished == 1
        assert not target.exists() and not quarantine.exists()
        assert reconcile(run, store, port, observer) == 0
        assert observer.finished == 1 and consumed(run) == charged


def test_actual_live_reader_blocks_online_deletion_without_stopping_store(tmp_path):
    with prepared_domain(tmp_path) as (run, store, port):
        ref, observer = intent(run, store, port)
        before = consumed(run)
        reader = store.read(ref, max_bytes=ref.size_bytes, chunk_bytes=1)
        assert next(reader)
        try:
            with pytest.raises(DataflowError, match='live physical lease'):
                reconcile(run, store, port, observer)
            assert observer.confirmed == observer.finished == 0
            assert store._object_path(ref).exists() and consumed(run) == before
        finally:
            reader.close()
        reconcile(run, store, port, observer)
        # The existing writer remains usable while a different object is gone.
        another = put(store, b'other live producer')
        assert store.inspect(another)


def test_new_hardlink_after_quarantine_prevents_unlink_and_refund(tmp_path, monkeypatch):
    import os
    with prepared_domain(tmp_path) as (run, store, port):
        _, observer = intent(run, store, port)
        target, quarantine = gc.gc_paths(observer, observer.item)
        alias = tmp_path / 'unowned-alias'
        def link(point):
            if point == 'after_quarantine':
                os.link(quarantine, alias)
        monkeypatch.setattr(gc, '_fault', link)
        with pytest.raises(UnprovenGC, match='physical identity changed'):
            reconcile(run, store, port, observer)
        assert observer.finished == 0 and quarantine.exists() and alias.exists()
        assert not target.exists()
        alias.unlink()
        monkeypatch.setattr(gc, '_fault', lambda point: None)
        reconcile(run, store, port, observer)
        assert observer.finished == 1


@pytest.mark.parametrize('case', ['missing_prepared', 'version', 'lock_domain', 'creator_host', 'unknown_mode'])
def test_absence_or_changed_original_witness_never_finishes(tmp_path, case):
    with prepared_domain(tmp_path) as (run, store, port):
        ref, observer = intent(run, store, port)
        if case == 'missing_prepared':
            store._object_path(ref).unlink()
        elif case == 'unknown_mode':
            observer.item['mode'] = 'future'
        else:
            field = 'object_version' if case == 'version' else case
            observer.item['physical_proof'][field] = '0' * 64
        with pytest.raises((UnprovenGC, DataflowError)):
            reconcile(run, store, port, observer)
        assert observer.finished == observer.confirmed == 0


def test_original_root_ex_does_not_downgrade_pending_object_mode(tmp_path):
    with prepared_domain(tmp_path) as (run, store, port):
        _, observer = intent(run, store, port)
        original = store._lease_identity
        store.close()
        with exclusive_access(store.root, original):
            reconcile(run, store, port, observer)
        assert observer.confirmed == observer.finished == 1
        assert observer.item['mode'] == 'chunk_object'


def test_staging_claim_needs_original_binding_and_actual_writer_release(tmp_path):
    from demiflow.execution.storage.staging import StagingLease, staging_paths, inspect_chunk_staging_owner
    with prepared_domain(tmp_path) as (run, store, port):
        binding = store.reclamation_binding
        owner, _ = staging_paths(store.root, store.store_id, 'claim-test')
        writer = StagingLease.create(owner)
        try:
            with inspect_chunk_staging_owner(port._action, store_id=store.store_id,
                    reservation_id='claim-test', bounds=store._bounds,
                    deadline=time.monotonic() + 5) as (inode, proof):
                assert StagingLease.claim(owner, inode, physical_proof=proof, reclamation_binding=binding) is None
        finally:
            writer.close()
            writer.close()
        assert StagingLease.claim(owner, inode, physical_proof=proof) is None
        assert StagingLease.claim(owner, inode, physical_proof=proof, reclamation_binding=binding) is None
        with enter(run, store, port) as (_, _, host):
            for field in ('owner_version', 'capability_digest', 'lock_domain', 'creator_host'):
                assert StagingLease.claim(owner, inode, physical_proof={**proof, field: 'bad'},
                                          reclamation_binding=binding, collector_host=host) is None
            lease = StagingLease.claim(owner, inode, physical_proof=proof,
                                      reclamation_binding=binding, collector_host=host)
            assert lease is not None and not _exclusive_probe(owner)
            try:
                store.close()
                with pytest.raises(BlockingIOError):
                    with exclusive_access(store.root, store._lease_identity):
                        pytest.fail('Claimed staging still holds its original collector root SH')
                lease.remove()
            finally:
                lease.close()
        with exclusive_access(store.root, store._lease_identity):
            pass


def test_root_sh_witness_is_current_thread_actual_lifetime_and_restores_nested_owner(tmp_path):
    import threading
    from demiflow.execution.storage.lease import shared_here
    with store_fixture(tmp_path) as (run, store, port):
        expected = store._lease_identity
        assert shared_here(store.root, expected)
        store.close()  # Exercise reader lifetimes after the writer's real exit.
        assert not shared_here(store.root, expected)
        with shared_access(store.root, expected) as outer:
            assert shared_here(store.root, expected)
            observed = []
            thread = threading.Thread(target=lambda: observed.append(shared_here(store.root, expected)))
            thread.start()
            thread.join(2)
            assert observed == [False]
            with shared_access(store.root, expected) as inner:
                assert inner is outer
                assert shared_here(store.root, expected)
                assert not shared_here(store.root, (*expected[:-1], '0' * 32))
            assert inner.fd is not None and shared_here(store.root, expected)
        assert outer.fd is None
        assert not shared_here(store.root, expected)


def test_expired_staging_maintenance_never_returns_unverified_credit(tmp_path):
    from demiflow.execution.storage.staging import recover_staging
    with store_fixture(tmp_path) as (run, store, port):
        ref = put(store, b'bounded maintenance inspection')
        before, slots = consumed(run), store.open_file_slots
        result = recover_staging(port._action, bounds=store._bounds, deadline=time.monotonic() - 1)
        assert result['limit_reached'] and result['scanned'] == result['reconciled'] == 0
        with pytest.raises(DataflowError, match='original maintenance deadline'):
            store.inspect(ref, deadline=time.monotonic() - 1)
        assert store.open_file_slots == slots and consumed(run) == before
        assert store.inspect(ref)
