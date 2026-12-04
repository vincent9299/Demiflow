"""A known publication result owns its original storage before the effect."""
import hashlib

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.errors import ExecutionBudgetExceeded
from test_runtime_v3_artifact_accounting import consumed, store_fixture


def test_prepared_capacity_is_owned_without_allocating_or_exposing_bytes(tmp_path, monkeypatch):
    with store_fixture(tmp_path, ceiling=180 * 1024) as (run, store, port):
        grows = []
        original = port.artifact
        def observed(command):
            if command.kind == 'grow_staging':
                grows.append(command.size_bytes)
            return original(command)
        monkeypatch.setattr(port, 'artifact', observed)
        with store.scratch(max_bytes=160 * 1024, max_io_bytes=32) as scratch:
            scratch.reserve_capacity(150 * 1024)
            assert consumed(run) == scratch.reserved == 150 * 1024
            assert scratch.size == scratch.path.stat().st_size == 0
            with pytest.raises(DataflowError, match='CORRUPT_ARTIFACT'):
                scratch.read_at(0, 1)
            scratch.reserve_capacity(64 * 1024)
            assert grows == [150 * 1024]  # No refund or second ownership grant.
            payload = b'actual original receipt'
            inode = scratch.path.stat().st_ino
            scratch.append(payload)
            ref = scratch.promote(digest=hashlib.sha256(payload).hexdigest(),
                                  media_type='application/octet-stream')
            assert store._object_path(ref).stat().st_ino == inode
        assert consumed(run) == len(payload)
        assert b''.join(store.read(ref, max_bytes=len(payload))) == payload
        assert not list((store.root / store.store_id / 'staging').iterdir())


def test_unavailable_receipt_capacity_rejects_before_effect_and_preserves_other_owner(tmp_path):
    with store_fixture(tmp_path, ceiling=180 * 1024) as (run, store, _):
        prefix = store.put(iter([b'p' * (70 * 1024)]), max_bytes=70 * 1024,
                           media_type='application/octet-stream')
        effects = []
        with pytest.raises(ExecutionBudgetExceeded):
            with store.scratch(max_bytes=160 * 1024, max_io_bytes=32) as scratch:
                scratch.reserve_capacity(150 * 1024)
                effects.append('published')
        assert effects == []
        assert consumed(run) == prefix.size_bytes
        assert b''.join(store.read(prefix, max_bytes=prefix.size_bytes)) == b'p' * prefix.size_bytes
        assert not list((store.root / store.store_id / 'staging').iterdir())


def test_unknown_admission_keeps_original_charge_until_physical_close(tmp_path, monkeypatch):
    with store_fixture(tmp_path, ceiling=180 * 1024) as (run, store, port):
        original = port.artifact
        attempts = []
        def lost_reply(command):
            result = original(command)
            if command.kind == 'grow_staging':
                attempts.append(command.size_bytes)
                raise DataflowError('UNKNOWN_EFFECT', 'original capacity reply lost')
            return result
        monkeypatch.setattr(port, 'artifact', lost_reply)
        with store.scratch(max_bytes=160 * 1024, max_io_bytes=32) as scratch:
            with pytest.raises(DataflowError, match='UNKNOWN_EFFECT'):
                scratch.reserve_capacity(150 * 1024)
            assert scratch.size == scratch.path.stat().st_size == 0
            assert consumed(run) == 150 * 1024
            assert attempts == [150 * 1024]
        assert consumed(run) == 0  # The original file was really closed/unlinked.


@pytest.mark.parametrize('required', [True, 0, -1, 1.5, 160 * 1024 + 1])
def test_capacity_cannot_escape_the_original_finite_scope(tmp_path, required):
    with store_fixture(tmp_path, ceiling=180 * 1024) as (run, store, _):
        with store.scratch(max_bytes=160 * 1024, max_io_bytes=32) as scratch:
            held = consumed(run)
            with pytest.raises(DataflowError, match='INVALID_CONTRACT|BUDGET_EXCEEDED'):
                scratch.reserve_capacity(required)
            assert consumed(run) == held
            assert scratch.size == scratch.path.stat().st_size == 0
        assert consumed(run) == 0
