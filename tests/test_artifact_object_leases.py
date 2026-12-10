"""Actual content locks protect reads and pins before online GC is enabled."""
import subprocess
import sys

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.storage.lease import ObjectFileLease, validate_reclamation_binding
from demiflow.execution.storage.objects import RunArtifactStore
from test_runtime_v3_artifact_accounting import consumed, store_fixture
from test_runtime_v3_published_gc import put


def _exclusive_probe(path):
    result = subprocess.run([sys.executable, '-I', '-B', '-c', '''
import fcntl, os, sys
fd = os.open(sys.argv[1], os.O_RDONLY | os.O_NOFOLLOW)
try:
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
except BlockingIOError:
    sys.exit(11)
finally:
    os.close(fd)
''', str(path)], timeout=10, capture_output=True)
    assert result.returncode in (0, 11), result.stderr
    return result.returncode == 0


def _binding(store):
    protocol = 'shared-posix-object-lease-v1'
    root = dict(schema='demiflow.shared_posix_reclamation.v1', provider_id='test-provider',
        store_id=store.store_id, host_ids=['test-host'], root_v2=list(store._lease_identity),
        object_identity='root_nonce_inode_digest_v1', semantics=dict(
            stable_cross_host_identifiers=True, coherent_flock=True, atomic_link=True,
            atomic_rename=True, durable_fsync=True))
    return dict(reclamation_protocol=protocol, root_identity=root, capability_digest=identity([protocol, root]))


def test_readonly_content_lease_survives_writer_close_and_yield(tmp_path):
    with store_fixture(tmp_path) as (run, store, port):
        ref = put(store, b'abcdef')
        view = RunArtifactStore(root=store.root, store_id=store.store_id, journal=None,
                                bounds=store._bounds, readonly=True)
        assert view.reclamation_binding is None  # A local claim is not needed for safe v2 reads.
        before = consumed(run)
        reader = view.read(ref, max_bytes=6, chunk_bytes=2)
        assert next(reader) == b'ab'
        assert not _exclusive_probe(store._object_path(ref))
        store.close()
        assert not _exclusive_probe(store._object_path(ref))
        reader.close()
        assert _exclusive_probe(store._object_path(ref))
        assert consumed(run) == before
        assert view.open_file_slots == 0


@pytest.mark.parametrize('observed', [False, True])
def test_pin_keeps_same_content_descriptor_until_original_owner_is_registered(tmp_path, monkeypatch, observed):
    with store_fixture(tmp_path) as (run, store, port):
        ref = put(store, b'content must survive the pin transaction')
        original = port.artifact
        pins = []
        def artifact(command):
            if command.kind == 'pin':
                assert not _exclusive_probe(store._object_path(ref))
                pins.append(command.owner)
            return original(command)
        monkeypatch.setattr(port, 'artifact', artifact)
        if observed:
            store.retain_observed(ref, owner='reader', observe=lambda chunks: next(chunks), chunk_bytes=2)
        else:
            store.retain(ref, owner='reader')
        assert pins == ['reader'] and _exclusive_probe(store._object_path(ref))
        assert consumed(run) == ref.size_bytes


def test_conflict_corruption_and_read_into_release_the_original_fd_window(tmp_path):
    with store_fixture(tmp_path) as (run, store, port):
        ref = put(store, b'original')
        path = store._object_path(ref)
        before = store.open_file_slots
        lease = ObjectFileLease(path=path, expected_size=ref.size_bytes, exclusive=True)
        try:
            for read in (lambda: list(store.read(ref, max_bytes=8)), lambda: store.inspect(ref),
                         lambda: store.read_into(ref, bytearray(8))):
                with pytest.raises(DataflowError, match='live physical lease') as error:
                    read()
                assert error.value.code == 'CAPACITY_PENDING'
                assert store.open_file_slots == before
        finally:
            lease.close()
        target = bytearray(8)
        store.read_into(ref, target)
        assert target == b'original' and store.open_file_slots == before
        path.write_bytes(b'altered!')
        with pytest.raises(DataflowError, match='bytes do not match'):
            list(store.read(ref, max_bytes=8))
        assert store.open_file_slots == before and _exclusive_probe(path)


@pytest.mark.parametrize('corrupted', [b'short', b'original!', b'altered!'])
@pytest.mark.parametrize('operation', ['read', 'read_into', 'inspect'])
def test_original_artifact_corruption_is_distinct_from_an_invalid_request(tmp_path, corrupted, operation):
    with store_fixture(tmp_path) as (run, store, port):
        ref = put(store, b'original')
        path = store._object_path(ref)
        original_slots, original_charge = store.open_file_slots, consumed(run)
        path.write_bytes(corrupted)
        with pytest.raises(DataflowError) as failure:
            if operation == 'read':
                list(store.read(ref, max_bytes=8))
            elif operation == 'read_into':
                store.read_into(ref, bytearray(8))
            else:
                store.inspect(ref)
        assert failure.value.code == 'CORRUPT_ARTIFACT'
        assert store.open_file_slots == original_slots
        assert consumed(run) == original_charge
        assert _exclusive_probe(path)
        # A malformed caller bound remains a contract failure even when the
        # referenced physical content also happens to have been corrupted.
        with pytest.raises(DataflowError) as invalid:
            list(store.read(ref, max_bytes=True))
        assert invalid.value.code == 'INVALID_CONTRACT'


def test_object_lease_fences_replacement_and_follows_its_original_renamed_inode(tmp_path):
    path, quarantine = tmp_path / 'object', tmp_path / 'quarantine'
    path.write_bytes(b'one')
    lease = ObjectFileLease(path=path, expected_size=3, exclusive=True)
    try:
        path.rename(quarantine)
        lease.check(path=quarantine)
        assert not _exclusive_probe(quarantine)
        path.write_bytes(b'two')
        with pytest.raises(DataflowError, match='path changed'):
            lease.check()
        quarantine.unlink()
        lease.check(require_visible=False)  # No journal refund is granted by this observation.
    finally:
        lease.close()
        lease.close()
    with pytest.raises(DataflowError, match='closed'):
        lease.check()
    with pytest.raises(DataflowError, match='extent'):
        ObjectFileLease(path=path, expected_size=True)
    link = tmp_path / 'symlink'
    link.symlink_to(path)
    with pytest.raises(DataflowError, match='symlink'):
        ObjectFileLease(path=link, expected_size=3)


def test_binding_is_closed_frozen_and_bound_to_actual_root_without_granting_gc(tmp_path):
    with store_fixture(tmp_path) as (run, store, port):
        binding = _binding(store)
        frozen = validate_reclamation_binding(binding, store_id=store.store_id)
        view = RunArtifactStore(root=store.root, store_id=store.store_id, journal=None,
                                bounds=store._bounds, readonly=True, reclamation_binding=binding)
        binding['root_identity']['host_ids'].append('untrusted')
        assert view.reclamation_binding == frozen
        assert frozen['root_identity']['host_ids'] == ('test-host',)
        with pytest.raises(TypeError):
            frozen['root_identity']['semantics']['coherent_flock'] = False
        for mutate in (lambda b: b.update(unchecked=True),
                       lambda b: b['root_identity']['semantics'].update(coherent_flock=1),
                       lambda b: b['root_identity'].update(host_ids=['b', 'a']),
                       lambda b: b['root_identity'].update(host_ids=['a', 'a']),
                       lambda b: b.update(capability_digest='0' * 64)):
            bad = _binding(store)
            mutate(bad)
            with pytest.raises(DataflowError, match='Invalid artifact reclamation binding'):
                validate_reclamation_binding(bad, store_id=store.store_id)
        wrong = _binding(store)
        wrong['root_identity']['root_v2'][-1] = '0' * 32
        wrong['capability_digest'] = identity([wrong['reclamation_protocol'], wrong['root_identity']])
        before = store.open_file_slots
        with pytest.raises(DataflowError, match='differs from the original root'):
            RunArtifactStore(root=store.root, store_id=store.store_id, journal=port,
                             bounds=store._bounds, reclamation_binding=wrong)
        assert store.open_file_slots == before
        # This component does not turn a provider claim into enabled online GC.
        assert not hasattr(view, 'collect_retired_chunks')


def test_versioned_ex_proof_uses_original_root_inode_and_actual_descriptor(tmp_path):
    from demiflow.execution.storage.lease import (shared_access, held_object_exclusive,
        exclusive_object_here, object_lease_proof)
    with store_fixture(tmp_path) as (run, store, port):
        ref = put(store, b'original physical object')
        path = store._object_path(ref)
        quarantine = path.parent.parent / 'gc' / ('a' * 64)
        quarantine.parent.mkdir()
        binding = _binding(store)
        with shared_access(store.root, store._lease_identity) as root_lease:
            lease = ObjectFileLease(path=path, expected_size=ref.size_bytes,
                content_digest=ref.digest, exclusive=True, root_lease=root_lease)
            version = lease.object_version
            assert not exclusive_object_here(store.root, store.store_id, ref.digest, version)
            try:
                with held_object_exclusive(lease):
                    assert exclusive_object_here(store.root, store.store_id, ref.digest, version)
                    proof = object_lease_proof(lease, binding=binding, creator_host='test-host')
                    assert set(proof) == {'schema', 'capability_digest', 'lock_domain', 'object_version', 'creator_host'}
                    assert proof['object_version'] == identity(['artifact-object-v1', store._lease_identity,
                        store.store_id, ref.digest, lease.inode[1], ref.size_bytes])
                    with pytest.raises(DataflowError, match='actual authenticated host'):
                        object_lease_proof(lease, binding=binding, creator_host='another-host')
                    assert not exclusive_object_here(store.root, store.store_id, ref.digest, '0' * 64)
                    path.rename(quarantine)
                    assert exclusive_object_here(store.root, store.store_id, ref.digest, version, path=quarantine)
                    with pytest.raises(DataflowError, match='link count'):
                        exclusive_object_here(store.root, store.store_id, ref.digest, version, removed=True)
                    quarantine.rename(path)
            finally:
                lease.close()
            assert not exclusive_object_here(store.root, store.store_id, ref.digest, version)
            with pytest.raises(DataflowError, match='version differs'):
                ObjectFileLease(path=path, expected_size=ref.size_bytes, content_digest=ref.digest,
                    expected_object_version='0' * 64, root_lease=root_lease)
            replay = ObjectFileLease(path=path, expected_size=ref.size_bytes, content_digest=ref.digest,
                expected_object_version=version, root_lease=root_lease)
            replay.close()
        assert consumed(run) == ref.size_bytes and _exclusive_probe(path)


def test_gc_checksum_borrows_the_held_content_fd_and_never_reopens_the_path(tmp_path, monkeypatch):
    from demiflow.execution.storage.lease import shared_access, held_object_exclusive
    from demiflow.execution.storage.gc import _verify_file
    import os
    with store_fixture(tmp_path) as (run, store, port):
        ref = put(store, b'same descriptor through checksum and deletion proof')
        path = store._object_path(ref)
        with shared_access(store.root, store._lease_identity) as root_lease:
            lease = ObjectFileLease(path=path, expected_size=ref.size_bytes,
                content_digest=ref.digest, exclusive=True, root_lease=root_lease)
            try:
                original = os.open
                def open_path(location, *args, **kwargs):
                    if str(location) == str(path):
                        raise AssertionError('GC must keep its original object fd')
                    return original(location, *args, **kwargs)
                monkeypatch.setattr(os, 'open', open_path)
                with held_object_exclusive(lease):
                    # dev_t in an old cross-host intent is not a global ID.
                    # The versioned object lease is this actual local witness.
                    _verify_file(path, dict(device=-1, inode=-1, bytes=ref.size_bytes,
                        digest=ref.digest, physical_proof={'object_version': lease.object_version}), object_lease=lease)
                    from demiflow.execution.contracts.errors import UnprovenGC
                    with pytest.raises(UnprovenGC, match='physical version changed'):
                        _verify_file(path, dict(device=-1, inode=-1, bytes=ref.size_bytes,
                            digest=ref.digest, physical_proof={'object_version': '0' * 64}), object_lease=lease)
                    lease.check()
            finally:
                lease.close()



def test_readonly_original_root_waits_for_actual_maintenance_and_releases_fd(tmp_path):
    import threading
    import time
    from demiflow.execution.storage.lease import ObjectLease, NAME
    with store_fixture(tmp_path) as (_, store, _):
        ref = put(store, b'original bytes')
        view = RunArtifactStore(root=store.root, store_id=store.store_id, journal=None,
                                bounds=store._bounds, readonly=True)
        original = store._lease_identity
        store.close()
        exclusive = ObjectLease(view.root, exclusive=True, expected=original)
        timer = threading.Timer(.05, exclusive.close)
        timer.start()
        try:
            lease = view.native_owner_lease(deadline=time.monotonic()+1)
            try:
                assert lease.waited and lease.identity == original
                assert view.open_file_slots == 1
                assert not _exclusive_probe(view.root / NAME)
                assert b''.join(view.read(ref, max_bytes=ref.size_bytes)) == b'original bytes'
            finally:
                lease.close()
            assert view.open_file_slots == 0 and _exclusive_probe(view.root / NAME)
        finally:
            timer.join(2)
            exclusive.close()
            view.close()


def test_readonly_root_timeout_and_invalid_deadline_never_leak_original_fd(tmp_path):
    import time
    from demiflow.execution.storage.lease import ObjectLease, NAME
    with store_fixture(tmp_path) as (_, store, _):
        view = RunArtifactStore(root=store.root, store_id=store.store_id, journal=None,
                                bounds=store._bounds, readonly=True)
        original = store._lease_identity
        store.close()
        exclusive = ObjectLease(view.root, exclusive=True, expected=original)
        try:
            for deadline in (True, float('inf'), float('nan')):
                with pytest.raises(DataflowError) as invalid:
                    view.native_owner_lease(deadline=deadline)
                assert invalid.value.code == 'INVALID_CONTRACT'
                assert view.open_file_slots == 0
            with pytest.raises(DataflowError) as expired:
                view.native_owner_lease(deadline=time.monotonic()-1)
            assert expired.value.code == 'DEADLINE_EXCEEDED' and view.open_file_slots == 0
            with pytest.raises(DataflowError) as pending:
                view.native_owner_lease(deadline=time.monotonic()+.03)
            assert pending.value.code == 'CAPACITY_PENDING' and pending.value.retryable
            assert view.open_file_slots == 0
        finally:
            exclusive.close()
            view.close()
        assert _exclusive_probe(view.root / NAME)
