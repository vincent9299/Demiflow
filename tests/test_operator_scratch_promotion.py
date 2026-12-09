"""Checkpoint output transfers its original charged inode, including failures."""
import hashlib

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.storage.scratch import ScratchStream
from demiflow.execution.storage.staging import recover_staging
from test_runtime_v3_artifact_accounting import consumed, store_fixture


def test_exclusive_tail_publishes_original_inode_without_second_staging(tmp_path, monkeypatch):
    with store_fixture(tmp_path, ceiling=256) as (run, store, port):
        commands, original = [], port.artifact
        def observe(command):
            commands.append(command.kind)
            return original(command)
        monkeypatch.setattr(port, 'artifact', observe)
        tail = ScratchStream(store, max_bytes=128, max_io_bytes=32)
        before = store.open_file_slots
        payload = b'one original output extent'
        tail.write(payload)
        file = tail._file
        inode = file.path.stat().st_ino
        reference = tail.promote(media_type='application/octet-stream', chunk_bytes=7)
        assert reference.digest == hashlib.sha256(payload).hexdigest()
        assert store._object_path(reference).stat().st_ino == inode
        assert commands == ['begin_staging', 'prepare_staging', 'settle_staging']
        assert consumed(run) == len(payload)
        assert store.open_file_slots == before and not store._io_gate.scratches
        assert b''.join(store.read(reference, max_bytes=len(payload))) == payload
        with pytest.raises(ValueError, match='closed'):
            tail.write(b'x')
        tail.close(reconcile=True)
        assert consumed(run) == len(payload)
        assert not list(file.owner.parent.iterdir())


def test_retained_reader_prevents_transfer_without_closing_original_tail(tmp_path):
    with store_fixture(tmp_path, ceiling=256) as (_, store, _):
        tail = ScratchStream(store, max_bytes=128, max_io_bytes=32)
        tail.write(b'original')
        prefix = tail.retain_prefix(8)
        with pytest.raises(DataflowError, match='exclusive original ownership'):
            tail.promote(media_type='application/octet-stream', chunk_bytes=7)
        assert not tail.closed
        tail.write(b' suffix')
        assert prefix.read(8) == b'original'
        prefix.close()
        reference = tail.promote(media_type='application/octet-stream', chunk_bytes=7)
        assert b''.join(store.read(reference, max_bytes=15)) == b'original suffix'
        tail.close(reconcile=True)


@pytest.mark.parametrize('offset', [0, 3, 8])
def test_suffix_keeps_original_fixed_extent_and_charge_until_last_reader(tmp_path, offset):
    with store_fixture(tmp_path, ceiling=256) as (run, store, _):
        tail = ScratchStream(store, max_bytes=128, max_io_bytes=32)
        before = store.open_file_slots
        tail.write(b'original')
        prefix = tail.retain_prefix(8)
        suffix = prefix.suffix(offset)
        assert suffix.extent_id == prefix.extent_id
        tail.write(b' later')
        prefix.close()
        tail.seek(0)
        with pytest.raises(DataflowError, match='immutable captured prefix'):
            tail.write(b'X')
        tail.close(reconcile=True)
        assert consumed(run) == 128
        fork = suffix.fork()
        assert suffix.read() == b'original'[offset:]
        suffix.close()
        assert fork.read() == b'original'[offset:] and consumed(run) == 128
        assert fork.seek(0) == 0
        with pytest.raises(ValueError, match='fixed extent'):
            fork.suffix(fork.size + 1)
        fork.close()
        assert consumed(run) == 0 and store.open_file_slots == before
        assert not store._io_gate.scratches


def test_hash_failure_keeps_original_charge_until_actual_close(tmp_path, monkeypatch):
    from demiflow.execution.storage import scratch
    with store_fixture(tmp_path, ceiling=256) as (run, store, _):
        tail = ScratchStream(store, max_bytes=128, max_io_bytes=32)
        before = store.open_file_slots
        tail.write(b'original')
        def fail(*a, **kw):
            raise OSError('original read failed')
        monkeypatch.setattr(scratch, '_file_digest', fail)
        with pytest.raises(OSError, match='original read failed'):
            tail.promote(media_type='application/octet-stream', chunk_bytes=7)
        assert tail.closed and consumed(run) == 128
        assert tail._file.fd is not None and tail._file.operation in store._io_gate.scratches
        tail.close(reconcile=True)
        assert consumed(run) == 0 and store.open_file_slots == before
        assert not store._io_gate.scratches


@pytest.mark.parametrize('failure', ['after_prepare', 'before_settle'])
def test_unknown_publication_exits_physical_owner_but_retains_original_charge(tmp_path, monkeypatch, failure):
    with store_fixture(tmp_path, ceiling=256) as (run, store, port):
        tail = ScratchStream(store, max_bytes=128, max_io_bytes=32)
        before = store.open_file_slots
        tail.write(b'original')
        file, original = tail._file, port.artifact
        def lost(command):
            if failure == 'before_settle' and command.kind == 'settle_staging':
                raise OSError('publication outcome unknown')
            reply = original(command)
            if failure == 'after_prepare' and command.kind == 'prepare_staging':
                raise OSError('publication outcome unknown')
            return reply
        with monkeypatch.context() as patch:
            patch.setattr(port, 'artifact', lost)
            with pytest.raises(OSError, match='publication outcome unknown'):
                tail.promote(media_type='application/octet-stream', chunk_bytes=7)
        assert tail.closed and file.fd is None and file.lease is None
        assert store.open_file_slots == before and not store._io_gate.scratches
        assert consumed(run) == 128
        tail.close(reconcile=True)
        assert consumed(run) == 128  # Closing is not evidence of nonpublication.
        result = recover_staging(port._action, bounds=store._bounds)
        assert result['reconciled'] == 1 and result['unknown'] == 0
        assert consumed(run) == (8 if failure == 'before_settle' else 0)
        assert not file.path.exists() and not file.owner.exists()
