"""Real object/staging leases stay held until actual I/O completes."""
from concurrent.futures import ThreadPoolExecutor
from threading import Event

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.storage.lease import exclusive_access
from demiflow.execution.storage.scratch import ScratchStream
from test_runtime_v3_artifact_accounting import store_fixture, consumed


def test_actual_read_iterator_blocks_pause_and_borrowed_view_cannot_start_io(tmp_path):
    with store_fixture(tmp_path) as (_, store, port):
        ref = store.put(iter((b'abcdef',)), max_bytes=6, media_type='application/octet-stream')
        view = store.with_journal(port)
        stream = view.read(ref, max_bytes=6, chunk_bytes=2)
        assert next(stream) == b'ab'
        with pytest.raises(DataflowError, match='actually exited'):
            store.pause_checkpoint_storage(identity('pause-one'))
        with pytest.raises(DataflowError, match='storage is paused'):
            next(view.read(ref, max_bytes=6))
        stream.close()
        before = store.open_file_slots
        facts = view.pause_checkpoint_storage(identity('pause-one'))
        assert facts == dict(pause_id=identity('pause-one'), store_id=store.store_id, lease_identity=list(store._lease_identity), staging=[])
        assert store.open_file_slots == before - 1
        with exclusive_access(store.root, store._lease_identity):
            with pytest.raises(BlockingIOError):
                store.resume_checkpoint_storage(identity('pause-one'))
        with pytest.raises(DataflowError, match='original pause'):
            store.resume_checkpoint_storage(identity('old-pause'))
        assert store.resume_checkpoint_storage(identity('pause-one')) == facts
        assert store.resume_checkpoint_storage(identity('pause-one')) == facts
        assert b''.join(view.read(ref, max_bytes=6)) == b'abcdef'
        view.close()
        store.close()


def test_pause_preserves_real_scratch_charge_but_blocks_reads_and_writes(tmp_path):
    with store_fixture(tmp_path) as (run, store, _):
        with store.scratch(max_bytes=65536, max_io_bytes=16) as scratch:
            scratch.write_at(0, b'original')
            charged = consumed(run)
            facts = store.pause_checkpoint_storage(identity('scratch-pause'))
            device, inode = scratch.lease.inode
            assert facts['staging'] == [dict(reservation_id=scratch.operation, device=device, inode=inode)]
            assert consumed(run) == charged and scratch.fd is not None
            for operation in (lambda: scratch.write_at(8, b'!'), lambda: scratch.read_at(0, 1)):
                with pytest.raises(DataflowError, match='storage is paused'):
                    operation()
            with exclusive_access(store.root, store._lease_identity):
                pass
            store.resume_checkpoint_storage(identity('scratch-pause'))
            assert scratch.read_at(0, 8) == b'original'
        assert consumed(run) == 0
        store.close()


def test_prefix_pread_and_native_physical_lease_must_really_exit(tmp_path, monkeypatch):
    import os
    with store_fixture(tmp_path) as (_, store, _):
        stream = ScratchStream(store, max_bytes=65536, max_io_bytes=16)
        stream.write(b'fixed')
        prefix = stream.retain_prefix(5)
        entered, released = Event(), Event()
        original = os.pread
        fd = stream._file.fd
        def slow(file, count, offset):
            if file == fd:
                entered.set()
                assert released.wait(5)
            return original(file, count, offset)
        monkeypatch.setattr(os, 'pread', slow)
        with ThreadPoolExecutor(1) as executor:
            reading = executor.submit(prefix.read, 5)
            assert entered.wait(5)
            with pytest.raises(DataflowError, match='actually exited'):
                store.pause_checkpoint_storage(identity('prefix-pause'))
            released.set()
            assert reading.result(5) == b'fixed'
        store.pause_checkpoint_storage(identity('prefix-pause'))
        store.resume_checkpoint_storage(identity('prefix-pause'))
        prefix.close()
        stream.close()
        native = store.native_owner_lease()
        with pytest.raises(DataflowError, match='actually exited'):
            store.pause_checkpoint_storage(identity('native-pause'))
        native.close()
        store.pause_checkpoint_storage(identity('native-pause'))
        store.resume_checkpoint_storage(identity('native-pause'))
        store.close()


def test_actual_put_must_exit_and_another_physical_writer_still_blocks_exclusive(tmp_path):
    from demiflow.execution.storage.objects import RunArtifactStore
    with store_fixture(tmp_path) as (run, store, port):
        entered, finish = Event(), Event()
        def chunks():
            entered.set()
            assert finish.wait(5)
            yield b'actual admitted bytes'
        with ThreadPoolExecutor(1) as executor:
            writing = executor.submit(store.put, chunks(), max_bytes=64, media_type='application/octet-stream')
            assert entered.wait(5)
            with pytest.raises(DataflowError, match='actually exited'):
                store.pause_checkpoint_storage(identity('writer-pause'))
            finish.set()
            ref = writing.result(5)
        charged = consumed(run)
        other = RunArtifactStore(root=store.root, store_id=store.store_id, journal=port, bounds=store._bounds)
        store.pause_checkpoint_storage(identity('writer-pause'))
        with pytest.raises(BlockingIOError):
            with exclusive_access(store.root, store._lease_identity):
                pass
        other.pause_checkpoint_storage(identity('other-writer-pause'))
        with exclusive_access(store.root, store._lease_identity):
            assert consumed(run) == charged == ref.size_bytes
        other.resume_checkpoint_storage(identity('other-writer-pause'))
        store.resume_checkpoint_storage(identity('writer-pause'))
        other.close()
        store.close()


def test_actual_io_exit_wakes_original_weak_notification_without_holding_gate(tmp_path):
    import weakref
    class Pump:
        def __init__(self, store):
            self.store, self.calls = store, []
        def wake(self):
            self.calls.append((self.store._io_gate.active, self.store._io_gate.lock._is_owned()))
    with store_fixture(tmp_path) as (_, store, port):
        pump = Pump(store)
        view = store.with_journal(port)
        view.set_checkpoint_storage_wakeup(pump.wake)
        ref = store.put(iter((b'read still active',)), max_bytes=32, media_type='application/octet-stream')
        stream = store.read(ref, max_bytes=32, chunk_bytes=4)
        next(stream)
        with pytest.raises(DataflowError, match='actually exited'):
            store.pause_checkpoint_storage(identity('wake-read'))
        assert not pump.calls
        stream.close()
        assert pump.calls == [(0, False)]
        store.pause_checkpoint_storage(identity('wake-read'))
        store.resume_checkpoint_storage(identity('wake-read'))
        native = store.native_owner_lease()
        with pytest.raises(DataflowError, match='actually exited'):
            store.pause_checkpoint_storage(identity('wake-native'))
        with ThreadPoolExecutor(1) as executor:
            executor.submit(native.close).result(2)
        assert pump.calls == [(0, False), (0, False)]
        store.pause_checkpoint_storage(identity('wake-native'))
        store.resume_checkpoint_storage(identity('wake-native'))
        held = weakref.ref(pump)
        del pump
        assert held() is None  # Gate does not keep the old runner/control pump.
        view.set_checkpoint_storage_wakeup(None)
        with pytest.raises(DataflowError, match='weak bound'):
            store.set_checkpoint_storage_wakeup(lambda: None)
        view.close()
        store.close()
