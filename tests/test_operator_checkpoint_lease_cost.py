"""A held root keeps its original identity without repeated filesystem stats."""
import os

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.storage.lease import (
    ObjectFileLease, ObjectLease, NAME, HEADER, record_protocol, shared_access,
)


@pytest.mark.parametrize('mutation', ('none', 'nonce', 'lock', 'root'))
def test_held_lease_checks_live_objects_without_remote_filesystem_statistics(tmp_path, monkeypatch, mutation):
    root = tmp_path / 'store'
    root.mkdir()
    with_lease = ObjectLease(root, create=True, exclusive=True)
    try:
        record_protocol(root, with_lease.identity)

        def unavailable(*args):
            raise AssertionError('A held descriptor must not request filesystem statistics again')

        monkeypatch.setattr(os, 'statvfs', unavailable)
        monkeypatch.setattr(os, 'fstatvfs', unavailable)
        with_lease.check()
        if mutation == 'none':
            with_lease.check()
            return
        if mutation == 'nonce':
            (root / NAME).write_bytes(b'x' * 32)
        elif mutation == 'lock':
            (root / NAME).unlink()
            (root / NAME).write_bytes(with_lease.identity[4].encode())
        else:
            moved = tmp_path / 'moved'
            root.rename(moved)
            root.mkdir()
            # Keep the very same lock inode at the visible path. The different
            # root must still be rejected, even though the descriptor matches.
            (moved / NAME).rename(root / NAME)
        with pytest.raises(DataflowError, match='FENCED'):
            with_lease.check()
    finally:
        with_lease.close()


def test_nested_root_reuses_live_lease_but_rejects_changed_header(tmp_path, monkeypatch):
    import json
    root = tmp_path / 'store'
    root.mkdir()
    created = ObjectLease(root, create=True, exclusive=True)
    original = created.identity
    record_protocol(root, original)
    created.close()
    with shared_access(root, original, require_protocol=True) as outer:
        def unavailable(*args):
            raise AssertionError('A nested borrow must not rediscover its filesystem')
        monkeypatch.setattr(os, 'fstatvfs', unavailable)
        with shared_access(root, original, require_protocol=True) as inner:
            assert inner is outer
        outer.check()
        assert outer.fd is not None
        changed = [*original[:-1], '0' * 32]
        (root / HEADER).write_text(json.dumps(changed))
        with pytest.raises(DataflowError, match='FENCED'):
            with shared_access(root, original, require_protocol=True):
                pytest.fail('Changed original header was admitted')
    assert outer.fd is None


def test_content_lease_reuses_pinned_filesystem_but_checks_replaced_bytes(tmp_path, monkeypatch):
    import hashlib
    root = tmp_path / 'store'
    root.mkdir()
    root_lease = ObjectLease(root, create=True, exclusive=True)
    record_protocol(root, root_lease.identity)
    content = b'original'
    digest = hashlib.sha256(content).hexdigest()
    path = root / 'local' / 'objects' / digest
    path.parent.mkdir(parents=True)
    path.write_bytes(content)
    lease = ObjectFileLease(path=path, expected_size=len(content), content_digest=digest, root_lease=root_lease)
    try:
        def unavailable(*args):
            raise AssertionError('A held content descriptor must not rediscover its filesystem')
        monkeypatch.setattr(os, 'fstatvfs', unavailable)
        lease.check()
        path.unlink()
        path.write_bytes(content)
        with pytest.raises(DataflowError, match='path changed'):
            lease.check()
    finally:
        lease.close()
        root_lease.close()


@pytest.mark.parametrize('close_first_on_other_thread', [False, True])
def test_overlapping_readers_keep_the_root_until_the_last_actual_exit(tmp_path, close_first_on_other_thread):
    import threading
    from test_runtime_v3_artifact_accounting import store_fixture
    from test_runtime_v3_published_gc import put
    from test_artifact_object_leases import _exclusive_probe
    from demiflow.execution.storage.lease import shared_here
    with store_fixture(tmp_path) as (_, store, _):
        ref = put(store, b'abcdef')
        before = store.open_file_slots
        first = store.read(ref, max_bytes=6, chunk_bytes=2)
        second = store.read(ref, max_bytes=6, chunk_bytes=2)
        try:
            assert next(first) == next(second) == b'ab'
            if close_first_on_other_thread:
                closer = threading.Thread(target=first.close)
                closer.start()
                closer.join(timeout=3)
                assert not closer.is_alive()
            else:
                first.close()
            assert not _exclusive_probe(store.root / NAME)
            assert shared_here(store.root, store._lease_identity)
            # A third synchronous reader must not borrow a closed descriptor.
            assert b''.join(store.read(ref, max_bytes=6)) == b'abcdef'
            assert b''.join(second) == b'cdef'
        finally:
            first.close()
            second.close()
        assert shared_here(store.root, store._lease_identity)
        # The live Run retains its own share; these readers must
        # release their content leases and the slots they actually acquired.
        assert _exclusive_probe(store._object_path(ref))
        assert store.open_file_slots == before


def test_store_scope_reuses_identity_for_reads_and_journal_but_rechecks_bytes(tmp_path, monkeypatch):
    from test_runtime_v3_artifact_accounting import store_fixture
    from test_runtime_v3_published_gc import put
    with store_fixture(tmp_path) as (run, store, port):
        ref = put(store, b'original bytes')
        before = store.open_file_slots
        with store.access_scope():
            assert store.open_file_slots == before + 1
            def unavailable(*args):
                raise AssertionError('One bounded operation must not rediscover its filesystem')
            with monkeypatch.context() as changed:
                changed.setattr(os, 'fstatvfs', unavailable)
                changed.setattr(os, 'statvfs', unavailable)
                assert b''.join(store.read(ref, max_bytes=ref.size_bytes)) == b'original bytes'
                store.retain(ref, owner='scope-reader')
                store.release(ref, owner='scope-reader')
                store._object_path(ref).write_bytes(b'changed! bytes')
                with pytest.raises(DataflowError, match='bytes do not match'):
                    store.inspect(ref)
                store._object_path(ref).write_bytes(b'original bytes')
        assert store.open_file_slots == before


def test_store_scope_holds_actual_io_until_exit_and_releases_on_failure(tmp_path):
    from demiflow.execution.contracts.recovery_contract import identity
    from test_runtime_v3_artifact_accounting import store_fixture
    with store_fixture(tmp_path) as (_, store, _):
        before = store.open_file_slots
        pause = identity('bounded-operation')
        with pytest.raises(RuntimeError, match='injected scope failure'):
            with store.access_scope():
                with pytest.raises(DataflowError, match='I/O has not actually exited'):
                    store.pause_checkpoint_storage(pause)
                raise RuntimeError('injected scope failure')
        assert store.open_file_slots == before
        store.pause_checkpoint_storage(pause)
        store.resume_checkpoint_storage(pause)
        assert store.open_file_slots == before


@pytest.mark.parametrize('operation', ['read', 'inspect'])
def test_content_access_checks_its_path_once_and_still_rejects_symlink_parent(tmp_path, monkeypatch, operation):
    from demiflow.execution.storage import objects
    from test_runtime_v3_artifact_accounting import store_fixture
    from test_runtime_v3_published_gc import put
    with store_fixture(tmp_path) as (_, store, _):
        ref = put(store, b'original bytes under the same content inode')
        path = store._object_path(ref)
        original, calls = objects._no_symlink, []
        def checked(candidate):
            if candidate == path:
                calls.append(candidate)
            return original(candidate)
        monkeypatch.setattr(objects, '_no_symlink', checked)
        def access():
            if operation == 'read':
                return b''.join(store.read(ref, max_bytes=ref.size_bytes))
            return store.inspect(ref)
        assert access() == (b'original bytes under the same content inode' if operation == 'read' else True)
        assert len(calls) == 1
        moved = path.parent.with_name('moved-objects')
        path.parent.rename(moved)
        path.parent.symlink_to(moved, target_is_directory=True)
        try:
            # The target still has the original inode, bytes and digest; path
            # authorization must fail despite those matching content facts.
            with pytest.raises(DataflowError, match='symlink'):
                access()
        finally:
            path.parent.unlink()
            moved.rename(path.parent)


@pytest.mark.parametrize('close_on_other_thread', [False, True])
def test_writer_shares_live_identity_without_closing_an_overlapping_reader(tmp_path, monkeypatch, close_on_other_thread):
    import threading
    from test_runtime_v3_artifact_accounting import store_fixture
    from test_runtime_v3_published_gc import put
    from test_artifact_object_leases import _exclusive_probe
    from demiflow.execution.storage.lease import shared_here
    with store_fixture(tmp_path) as (_, store, _):
        ref = put(store, b'abcdef')
        original = store._writer_lease
        before = store.open_file_slots
        stream = store.read(ref, max_bytes=6, chunk_bytes=2)
        try:
            def unavailable(*args):
                raise AssertionError('A live writer must reuse its authenticated filesystem')
            with monkeypatch.context() as changed:
                changed.setattr(os, 'fstatvfs', unavailable)
                changed.setattr(os, 'statvfs', unavailable)
                assert next(stream) == b'ab'
                store.retain(ref, owner='writer-borrow')
                store.release(ref, owner='writer-borrow')
            if close_on_other_thread:
                closer = threading.Thread(target=store.close)
                closer.start()
                closer.join(timeout=3)
                assert not closer.is_alive()
            else:
                store.close()
            assert original.fd is not None
            assert shared_here(store.root, store._lease_identity)
            assert not _exclusive_probe(store.root / NAME)
            assert b''.join(stream) == b'cdef'
        finally:
            stream.close()
            store.close()
        assert original.fd is None
        assert not shared_here(store.root, store._lease_identity)
        assert _exclusive_probe(store.root / NAME)
        assert store.open_file_slots == before - 1


def test_second_writer_and_pause_keep_independent_physical_ownership(tmp_path):
    from test_runtime_v3_artifact_accounting import store_fixture
    from test_artifact_object_leases import _exclusive_probe
    from demiflow.execution.storage.objects import RunArtifactStore
    from demiflow.execution.contracts.recovery_contract import identity
    with store_fixture(tmp_path) as (_, store, port):
        other = RunArtifactStore(root=store.root, store_id=store.store_id,
                                 journal=port, bounds=store._bounds)
        try:
            original = store._writer_lease
            assert other._writer_lease is original
            store.pause_checkpoint_storage(identity('shared-writer-pause'))
            assert other._writer_lease.fd is not None
            assert not _exclusive_probe(store.root / NAME)
            other.close()
            assert original.fd is None
            assert _exclusive_probe(store.root / NAME)
            store.resume_checkpoint_storage(identity('shared-writer-pause'))
            assert store._writer_lease.fd is not None
            assert not _exclusive_probe(store.root / NAME)
        finally:
            other.close()
            store.close()
