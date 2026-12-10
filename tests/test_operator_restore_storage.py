"""Original Driver selection writes remain protected until physical settlement."""
from contextlib import closing
import time

import pytest

from demiflow.execution.contracts.dataflow import ArtifactCommand
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.storage.operator_gc import collect_retired_operator_material
from demiflow.execution.storage.staging import StagingLease, staging_paths
from test_checkpoint_capture_registration import _amounts
from test_operator_checkpoint_storage import online_worker_store


def test_restore_custody_and_deduplicated_selection_protect_original_bytes(tmp_path):
    with online_worker_store(tmp_path) as (execution, ledger, *_):
        original = execution._store
        owner, following = identity('first-dispatch'), identity('following-dispatch')
        before = _amounts(ledger.journal)
        collect = lambda: collect_retired_operator_material(execution._action, bounds=execution._bounds)
        with pytest.raises(DataflowError, match='lost its original selection'):
            original.for_operator_restore(owner)
        ledger.begin_recovery_selection(owner)
        with closing(original.for_operator_restore(owner)) as store:
            raw = b'exact original dispatch bytes'
            ref = store.put(iter((raw,)), max_bytes=len(raw), media_type='application/octet-stream')
            assert _amounts(ledger.journal)[0] == before[0] + len(raw)
            assert collect()['removed'] == 0
            original.retain_closure(ref, owner=owner)
            ledger.end_recovery_selection(owner)
            assert collect()['removed'] == 0
            with pytest.raises(DataflowError, match='lost its original selection'):
                store.put(iter((b'stale writer',)), max_bytes=16, media_type='application/octet-stream')
        ledger.begin_recovery_selection(following)
        with closing(original.for_operator_restore(following)) as store:
            assert store.put(iter((raw,)), max_bytes=len(raw), media_type='application/octet-stream') == ref
            original.release_closure(ref, owner=owner)
            assert collect()['removed'] == 0  # The new writer owns this deduplicated file.
            ledger.end_recovery_selection(following)
        result = collect()
        assert result['blocked'] is None and result['removed'] == 1 and result['bytes'] == len(raw)
        assert _amounts(ledger.journal)[0] == before[0]
        assert not original.inspect(ref)
        compacted = ledger.compact_retired_metadata(deadline=time.monotonic() + 10)
        assert compacted['closures'] == 1 and compacted['staging'] == 2
        with ledger.journal._connection() as db:
            assert not db.execute('SELECT 1 FROM runtime_dataflow_staging WHERE operator_restore_id IS NOT NULL').fetchone()


def test_unsettled_restore_write_keeps_selection_and_original_cleanup_authority(tmp_path):
    with online_worker_store(tmp_path) as (execution, ledger, *_):
        owner, operation = identity('held-dispatch'), identity('held-original-write')
        ledger.begin_recovery_selection(owner)
        with closing(execution._store.for_operator_restore(owner)) as store:
            path, pending = staging_paths(store.root, store.store_id, operation)
            held = StagingLease.create(path)
            try:
                command = ArtifactCommand(operation, 'begin_staging', None, store.store_id, 256)
                assert store.artifact(command).charged_bytes == 256
                with pytest.raises(DataflowError, match='unsettled staging'):
                    ledger.end_recovery_selection(owner)
                with pytest.raises(DataflowError, match='another restore selection'):
                    ledger.begin_recovery_selection(identity('another-dispatch'))
                pending.unlink(missing_ok=True)
                receipt = store.artifact(ArtifactCommand(identity('settle-held-write'), 'release_staging', None, operation, 0))
                assert receipt.charged_bytes == 0
                ledger.end_recovery_selection(owner)
            finally:
                pending.unlink(missing_ok=True)
                held.remove()
                held.close()
