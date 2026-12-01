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
from test_artifact_object_leases import _binding, _exclusive_probe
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

    def source_binding(self, key):
        from demiflow.execution.contracts.recovery_contract import identity
        assert key == identity(['artifact-reclamation-binding-v1', self.item['store_id']])
        return self.binding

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
        self.item['status'] = 'done'
        self.finished += 1
        return 0  # This observer is deliberately not the 15 accounting authority.


def intent(run, store):
    from demiflow.execution.contracts.recovery_contract import identity
    ref = put(store, b'original chunk bytes')
    binding = _binding(store)
    binding['root_identity'].update(provider_id='local', host_ids=['local'])
    binding['capability_digest'] = identity([binding['reclamation_protocol'], binding['root_identity']])
    path = store._object_path(ref)
    with shared_access(store.root, store._lease_identity) as root_lease:
        with closing(ObjectFileLease(path=path, expected_size=ref.size_bytes, exclusive=True,
                content_digest=ref.digest, root_lease=root_lease)) as lease:
            with held_object_exclusive(lease):
                proof = object_lease_proof(lease, binding=binding, creator_host='local')
    item = dict(gc_id='g' * 64, store_id=ref.store_id, digest=ref.digest, bytes=ref.size_bytes,
        device=-1, inode=-1, status='prepared', mode='chunk_object', physical_proof=proof)
    return ref, ObservedIntent(run.journal, binding, item)


@pytest.mark.parametrize('fault', [None, 'after_rename', 'after_quarantine', 'after_unlink'])
def test_same_object_ex_survives_rename_and_physical_crash_reconciliation(tmp_path, monkeypatch, fault):
    with store_fixture(tmp_path) as (run, store, port):
        ref, observer = intent(run, store)
        charged = consumed(run)
        target, quarantine = gc.gc_paths(observer, observer.item)
        if fault is not None:
            def fail(point):
                if point == fault:
                    raise OSError('crash at ' + fault)
            monkeypatch.setattr(gc, '_fault', fail)
            with pytest.raises(OSError, match='crash at'):
                gc._reconcile(observer, run.fence, observer.item, deadline=time.monotonic() + 5)
            assert observer.finished == 0 and consumed(run) == charged
            monkeypatch.setattr(gc, '_fault', lambda point: None)
        assert gc._reconcile(observer, run.fence, observer.item, deadline=time.monotonic() + 5) == 0
        assert observer.confirmed == 1 and observer.finished == 1
        assert not target.exists() and not quarantine.exists()
        assert gc._reconcile(observer, run.fence, observer.item) == 0
        assert observer.finished == 1 and consumed(run) == charged


def test_actual_live_reader_blocks_online_deletion_without_stopping_store(tmp_path):
    with store_fixture(tmp_path) as (run, store, port):
        ref, observer = intent(run, store)
        before = consumed(run)
        reader = store.read(ref, max_bytes=ref.size_bytes, chunk_bytes=1)
        assert next(reader)
        try:
            with pytest.raises(DataflowError, match='live physical lease'):
                gc._reconcile(observer, run.fence, observer.item)
            assert observer.confirmed == observer.finished == 0
            assert store._object_path(ref).exists() and consumed(run) == before
        finally:
            reader.close()
        gc._reconcile(observer, run.fence, observer.item)
        # The existing writer remains usable while a different object is gone.
        another = put(store, b'other live producer')
        assert store.inspect(another)


@pytest.mark.parametrize('case', ['missing_prepared', 'version', 'lock_domain', 'creator_host', 'unknown_mode'])
def test_absence_or_changed_original_witness_never_finishes(tmp_path, case):
    with store_fixture(tmp_path) as (run, store, port):
        ref, observer = intent(run, store)
        if case == 'missing_prepared':
            store._object_path(ref).unlink()
        elif case == 'unknown_mode':
            observer.item['mode'] = 'future'
        else:
            field = 'object_version' if case == 'version' else case
            observer.item['physical_proof'][field] = '0' * 64
        with pytest.raises((UnprovenGC, DataflowError)):
            gc._reconcile(observer, run.fence, observer.item)
        assert observer.finished == observer.confirmed == 0


def test_original_root_ex_does_not_downgrade_pending_object_mode(tmp_path):
    with store_fixture(tmp_path) as (run, store, port):
        _, observer = intent(run, store)
        original = store._lease_identity
        store.close()
        with exclusive_access(store.root, original):
            gc._reconcile(observer, run.fence, observer.item)
        assert observer.confirmed == observer.finished == 1
        assert observer.item['mode'] == 'chunk_object'


def test_staging_claim_needs_original_binding_and_actual_writer_release(tmp_path):
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.storage.staging import StagingLease, staging_paths
    with store_fixture(tmp_path) as (run, store, port):
        _, observer = intent(run, store)
        binding = observer.binding
        owner, _ = staging_paths(store.root, store.store_id, 'claim-test')
        writer = StagingLease.create(owner)
        inode = writer.inode
        lock_domain = observer.item['physical_proof']['lock_domain']
        proof = dict(schema='demiflow.staging_owner_proof.v1', capability_digest=binding['capability_digest'],
            lock_domain=lock_domain, owner_inode=inode[1], creator_host='local',
            owner_version=identity(['staging-owner-v1', lock_domain, store.store_id, 'claim-test', inode[1]]))
        assert StagingLease.claim(owner, inode, physical_proof=proof, reclamation_binding=binding) is None
        writer.close()
        writer.close()
        assert StagingLease.claim(owner, inode, physical_proof=proof) is None
        for field in ('owner_version', 'capability_digest', 'lock_domain', 'creator_host'):
            assert StagingLease.claim(owner, inode, physical_proof={**proof, field: 'bad'},
                                      reclamation_binding=binding) is None
        lease = StagingLease.claim(owner, inode, physical_proof=proof, reclamation_binding=binding)
        assert lease is not None and not _exclusive_probe(owner)
        try:
            store.close()
            with pytest.raises(BlockingIOError):
                with exclusive_access(store.root, store._lease_identity):
                    pytest.fail('Claimed staging still owns its original root SH')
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
        assert not shared_here(store.root, expected)
        with shared_access(store.root, expected):
            assert shared_here(store.root, expected)
            observed = []
            thread = threading.Thread(target=lambda: observed.append(shared_here(store.root, expected)))
            thread.start()
            thread.join(2)
            assert observed == [False]
            with shared_access(store.root, expected) as inner:
                assert shared_here(store.root, expected)
                assert not shared_here(store.root, (*expected[:-1], '0' * 32))
            assert inner.fd is None and shared_here(store.root, expected)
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
