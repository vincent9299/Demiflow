"""Narrow historical capabilities never become publication or refund authority."""
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution.journal.run_reader import _ReadonlyJournal, RunReadError


def _journal(tmp_path):
    from demiflow.execution.storage.lease import ObjectLease
    journal = RunJournal(tmp_path)
    journal.initialize({}, attempts=True)
    root = tmp_path / '.dataflow-store'
    root.mkdir()
    ObjectLease(root, create=True, protocol_version=1).close()
    journal.claim_execution({'run_id': 'run', 'limits': {'max_control_bytes': 64 * 1024**2}}, 'original-fence')
    return journal


def test_materialized_release_needs_the_complete_original_capability(tmp_path):
    journal = _journal(tmp_path)
    ref = ArtifactRef('a' * 64, 4, 'store', 'a' * 64, 'application/octet-stream')
    with journal.execution_guard('original-fence') as db:
        db.execute('INSERT INTO runtime_dataflow_objects(digest,store_id,bytes) VALUES (?,?,?)',
                   (ref.digest, ref.store_id, ref.size_bytes))
    # Pre-typed historical full-membership receipts remain readable/releasable.
    from dataclasses import asdict
    from demiflow.execution.contracts.recovery_contract import document, identity
    with journal.execution_guard('original-fence') as db:
        for owner, op in [('handle', 'retained'), ('other-handle', 'other-retained')]:
            db.execute('INSERT INTO runtime_artifact_closures(operation_id,store_id,digest,key,owner,'
                'root_document,members_digest,member_count,status) VALUES (?,?,?,?,?,?,?,1,\'complete\')',
                (op, ref.store_id, ref.digest, ref.key, owner, document(asdict(ref)).decode(), identity([asdict(ref)])))
            db.execute('INSERT INTO runtime_artifact_closure_members VALUES (?,?,?,?,?)',
                       (op, ref.store_id, ref.digest, ref.key, owner))
            journal._closure_owner(db, ref.store_id, ref.digest, ref.key, owner)
    assert journal.closure_scope(ref, owner='handle') is None
    with pytest.raises(DataflowError):
        journal.closure_scope(ref, owner='missing')
    with pytest.raises(DataflowError):
        journal.closure_scope(replace(ref, media_type='application/json'), owner='handle')
    journal.release_execution('original-fence')
    for attempted, owner, operation in ((ref, 'handle', 'wrong'), (ref, 'other-handle', 'retained'),
                                        (replace(ref, size_bytes=5), 'handle', 'retained')):
        with pytest.raises(DataflowError) as error:
            journal.release_materialized_closure_owner(attempted, owner=owner, retain_operation_id=operation)
        assert error.value.code == 'FENCED'
    assert journal.artifact_owners(ref, limit=8)[0] == ('handle', 'other-handle')
    journal.release_materialized_closure_owner(ref, owner='handle', retain_operation_id='retained')
    journal.release_materialized_closure_owner(ref, owner='handle', retain_operation_id='retained')
    assert journal.artifact_owners(ref, limit=8)[0] == ('other-handle',)
    with pytest.raises(DataflowError):
        journal.closure_scope(ref, owner='handle')
    with journal._connection() as db:
        assert db.execute('SELECT bytes FROM runtime_dataflow_objects').fetchall() == [(4,)]
        assert db.execute('SELECT 1 FROM runtime_dataflow_gc').fetchall() == []
        assert db.execute('SELECT 1 FROM runtime_owner').fetchall() == []


def test_excluding_pending_does_not_claim_prepared_is_confirmed(tmp_path):
    journal = _journal(tmp_path)
    with journal.execution_guard('original-fence') as db:
        db.executemany('INSERT INTO runtime_commits(commit_id,action_id,sequence,status,intent,prepared) '
                       'VALUES (?,\'action\',?,?,\'{}\',NULL)',
                       [('acked', 1, 'acked'), ('prepared', 2, 'prepared'), ('pending', 3, 'pending')])
    for reader in (journal, _ReadonlyJournal(tmp_path)):
        assert reader.latest_execution_commit('action')['status'] == 'pending'
        assert reader.latest_execution_commit('action', include_pending=False)['status'] == 'prepared'
        with pytest.raises((ValueError, RunReadError)):
            reader.latest_execution_commit('action', include_pending=0)
