"""A result handle outlives its driver scope; its pin is not a publication fence."""
from demiflow.execution.pipeline.execution_config import ExecutionConfig
import hashlib

import pytest

from demiflow import data
from demiflow.errors import ExecutionConflict
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.storage.objects import _pin_identity
from demiflow.execution.contracts.recovery_contract import RecoveryContractError


def test_materialized_release_after_scope_preserves_other_owner_and_history(tmp_path, monkeypatch):
    from demiflow.execution.outputs.dataflow_handles import StoredMaterializedHandle
    construct = StoredMaterializedHandle.__init__
    def retain_second_owner(self, *args, **kwargs):
        construct(self, *args, **kwargs)
        # Acquire the second real closure while the original writer is open.
        self._store.retain_closure(self._manifest_ref, owner='other-owner')
    monkeypatch.setattr(StoredMaterializedHandle, '__init__', retain_second_owner)
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(worker_mode='thread')) as run:
        materialized = data.from_items([{'v': 1}, {'v': 2}]).materialize()
        handle = materialized._source.handle
        refs = (handle._manifest_ref, *handle._blocks)
        commits = run.journal.execution_commits('action-1')
    assert materialized.take_all(max_rows=1_000_000, max_bytes=1024**3) == [{'v': 1}, {'v': 2}]
    # A regular stale worker/driver mutation remains fenced.
    with pytest.raises(ExecutionConflict):
        handle._store.release(refs[0], owner='other-owner')
    materialized.release()
    materialized.release()
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    run.journal.closure_scope(handle._manifest_ref, owner='other-owner')
    with pytest.raises(DataflowError, match='FENCED'):
        run.journal.closure_scope(handle._manifest_ref, owner=handle._owner)
    for ref in refs:
        assert run.journal.artifact_owners(ref, limit=100)[0]
        assert handle._store.inspect(ref)
    assert run.journal.execution_commits('action-1') == commits
    with pytest.raises(RuntimeError, match='released'):
        materialized.take_all(max_rows=1_000_000, max_bytes=1024**3)


def test_release_requires_original_pin_and_unknown_reply_remains_retryable(tmp_path, monkeypatch):
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(worker_mode='thread')) as run:
        materialized = data.from_items([{'v': 3}]).materialize()
        handle = materialized._source.handle
    ref = handle._manifest_ref
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    with pytest.raises(DataflowError):
        run.journal.release_materialized_closure_owner(ref, owner=handle._owner, retain_operation_id='a' * 64)
    release = handle._store.release_materialized_closure
    failed = []
    def unknown(ref, *, owner):
        if not failed:
            failed.append(True)
            raise OSError('unknown reply')
        return release(ref, owner=owner)
    monkeypatch.setattr(handle._store, 'release_materialized_closure', unknown)
    with pytest.raises(OSError, match='unknown reply'):
        materialized.release()
    assert not handle._released
    materialized.release()
    assert handle._released
