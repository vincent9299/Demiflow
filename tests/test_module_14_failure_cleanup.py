"""Original owners exit even when admission or its cleanup fails."""
from asyncio import CancelledError
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow import BlockPartition
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from demiflow.execution.storage.scratch import KernelScratch
from demiflow.execution.storage.segments import RecordBlocks
from demiflow.execution.storage.staging import StagingLease
from test_runtime_v3_artifact_accounting import consumed, store_fixture
from test_runtime_v3_c import make


def staging_budget(run):
    with run.journal._connection() as db:
        return db.execute("SELECT consumed FROM runtime_budgets WHERE name='artifact_staging_bytes'").fetchall()


@pytest.mark.parametrize('failure', ['size', 'fenced', 'workspace', 'prior_flush', 'cancelled_flush'])
def test_append_preflight_always_closes_original_read_lease(tmp_path, monkeypatch, failure):
    with store_fixture(tmp_path) as (_, store, _):
        ref = store.put(iter((b'original input',)), max_bytes=14, media_type='application/octet-stream')
        limits = replace(store._bounds, max_row_bytes=16) if failure == 'workspace' else store._bounds
        blocks = RecordBlocks(store, limits, 'p', check_stop=lambda: None)
        record = make('Record')
        size = 1
        if failure == 'size':
            size = 0
        elif failure == 'fenced':
            blocks._append_failed = True
        elif failure == 'workspace':
            record = replace(record, inline={'wide': 'x' * 1024})
        else:
            blocks._tail_appended = True
            def unresolved():
                if failure == 'cancelled_flush':
                    raise CancelledError('original flush cancelled')
                raise DataflowError('CAPACITY_PENDING', 'original settlement unresolved')
            monkeypatch.setattr(blocks, 'flush', unresolved)
        original = store.open_file_slots
        chunks = store.read(ref, max_bytes=14)
        assert next(chunks) == b'original input'
        assert store.open_file_slots > original
        with pytest.raises(CancelledError if failure == 'cancelled_flush' else DataflowError):
            blocks.append_parts(record, chunks, size=size)
        assert store.open_file_slots == original
        assert blocks._pending_resident == 0 and blocks.rows == 0 and blocks.blocks == {}
        assert next(chunks, None) is None
        blocks.close()
        store.close()


def test_append_cleanup_preserves_primary_failure_and_releases_input(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        ref = store.put(iter((b'input',)), max_bytes=5, media_type='application/octet-stream')
        blocks = RecordBlocks(store, store._bounds, 'p', check_stop=lambda: None)
        original = store.open_file_slots
        source = store.read(ref, max_bytes=5)
        next(source)
        class ClosingInput:
            def close(self):
                source.close()
                raise OSError('producer cleanup failed after closing')
        with pytest.raises(DataflowError, match='positive int63') as error:
            blocks.append_parts(make('Record'), ClosingInput(), size=0)
        assert any('producer cleanup failed' in note for note in error.value.__notes__)
        assert store.open_file_slots == original
        blocks.close()
        store.close()


def test_rejected_scratch_admission_closes_lease_even_when_owner_removal_fails(tmp_path, monkeypatch):
    with store_fixture(tmp_path) as (run, store, port):
        original = store.open_file_slots
        budget = staging_budget(run)
        scratch = KernelScratch(store, max_bytes=128, max_io_bytes=128)
        rejection = RecoveryContractError('original definite rejection')
        def rejected(command):
            raise rejection
        def failed_remove(self):
            raise OSError('owner unlink failed')
        with monkeypatch.context() as patch:
            patch.setattr(port, 'artifact', rejected)
            patch.setattr(StagingLease, 'remove', failed_remove)
            with pytest.raises(RecoveryContractError, match='original definite rejection') as error:
                scratch.__enter__()
        assert error.value is rejection
        assert any('owner unlink failed' in note for note in error.value.__notes__)
        assert scratch.lease.fd is None and scratch.fd is None
        assert store.open_file_slots == original and staging_budget(run) == budget
        # Claim the actual inode EX: no old admission reader/writer survives.
        claimed = StagingLease.claim(scratch.owner, scratch.lease.inode)
        assert claimed is not None
        try:
            claimed.remove()
        finally:
            claimed.close()
        store.close()


def test_unknown_scratch_admission_preserves_original_charge_until_recovery(tmp_path, monkeypatch):
    from demiflow.execution.storage.staging import recover_staging
    with store_fixture(tmp_path) as (run, store, port):
        original = store.open_file_slots
        scratch = KernelScratch(store, max_bytes=128, max_io_bytes=128)
        artifact = port.artifact
        def lost_reply(command):
            artifact(command)
            raise RuntimeError('original begin reply lost')
        with monkeypatch.context() as patch:
            patch.setattr(port, 'artifact', lost_reply)
            with pytest.raises(RuntimeError, match='original begin reply lost'):
                scratch.__enter__()
        assert scratch.owner.exists() and not scratch.path.exists()
        assert scratch.lease.fd is None and store.open_file_slots == original
        assert consumed(run) == 128
        assert recover_staging(port._action, bounds=store._bounds)['reconciled'] == 1
        assert consumed(run) == 0 and not scratch.owner.exists()
        store.close()


@pytest.mark.parametrize('limit', ['rows', 'bytes'])
def test_output_limit_precedes_partition_and_scratch_creation(tmp_path, limit):
    with store_fixture(tmp_path) as (run, store, _):
        blocks = RecordBlocks(store, store._bounds, 'p', check_stop=lambda: None)
        if limit == 'rows':
            blocks.rows = store._bounds.max_output_rows
        else:
            blocks.bytes = store._bounds.max_spill_bytes
        record = replace(make('Record'), block_partition=BlockPartition('a' * 64, 0, 4))
        before = store.open_file_slots
        budget = staging_budget(run)
        with pytest.raises(DataflowError, match='disk/row budget'):
            blocks.append(record, b'x')
        assert blocks.blocks == {} and blocks._layouts == set() and blocks._tail is None
        assert store.open_file_slots == before and staging_budget(run) == budget
        blocks.close()
        store.close()
