"""A result release cannot borrow another root's queue or renew its capability."""
from dataclasses import asdict
import time
import pytest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.journal.artifact_closures import retire_owner, drain
from demiflow.execution.journal.materialized_release import issue, validate, MaterializedReleaseAuthority
from test_module_15_typed_closures import stored, put, hold


def test_local_result_release_does_not_advance_unrelated_released_queue(tmp_path):
    with stored(tmp_path) as (journal, store, bounds):
        root = put(store,b'first'); unrelated = put(store,b'unrelated')
        retained = hold(journal,root,bounds,'result'); other = hold(journal,unrelated,bounds,'other')
        with journal.execution_guard('fence') as db:
            retire_owner(db,other,'other-release')
        journal.release_materialized_closure_owner(root,owner='result',retain_operation_id=retained)
        journal.release_materialized_closure_owner(root,owner='result',retain_operation_id=retained)
        with journal._connection() as db:
            assert db.execute('SELECT closure_state FROM runtime_artifact_closures WHERE operation_id=?',
                              (retained,)).fetchone() == ('retired',)
            assert db.execute('SELECT closure_state FROM runtime_artifact_closures WHERE operation_id=?',
                              (other,)).fetchone() == ('retiring',)
        assert journal.artifact_owners(unrelated,limit=10)[0] == ('other',)


def test_capability_rejects_foreign_journal_root_and_expiry_without_losing_queue(tmp_path):
    with stored(tmp_path/'one') as (journal, store, bounds), stored(tmp_path/'two') as (foreign, _, _):
        root = put(store,b'first'); retained = hold(journal,root,bounds,'result')
        release = identity(['materialized-closure-release-v1',retained,'result',asdict(root)])
        with journal.execution_guard('fence') as db:
            retire_owner(db,retained,release)
            authority = issue(journal,db,retained,deadline=time.monotonic()+2)
        with journal._connection() as db:
            validate(journal,db,authority,operation=retained)
            with pytest.raises(DataflowError,match='closure scope'):
                validate(journal,db,authority,operation='unrelated')
            with pytest.raises(DataflowError,match='local journal'):
                validate(foreign,db,authority,operation=retained)
        with journal._transaction() as db:
            expired = issue(journal,db,retained,deadline=time.monotonic()-1)
        with pytest.raises(DataflowError,match='DEADLINE_EXCEEDED'):
            drain(journal,materialized_release=expired)
        journal.release_materialized_closure_owner(root,owner='result',retain_operation_id=retained)
        with journal._connection() as db:
            assert db.execute('SELECT closure_state FROM runtime_artifact_closures WHERE operation_id=?',
                              (retained,)).fetchone() == ('retired',)


def test_interrupted_dependency_retirement_uses_same_durable_scope_on_retry(tmp_path, monkeypatch):
    from demiflow.execution.journal import artifact_closures as module
    with stored(tmp_path) as (journal, store, bounds):
        root = put(store,b'shared'); source = hold(journal,root,bounds,'source')
        target = hold(journal,root,bounds,'target')
        journal.release_materialized_closure_owner(root,owner='source',retain_operation_id=source)
        original = module.retirement_page
        def fail(journal,db,operation):
            if operation == source:
                raise OSError('original descendant retirement interrupted')
            return original(journal,db,operation)
        monkeypatch.setattr(module,'retirement_page',fail)
        with pytest.raises(OSError,match='interrupted'):
            journal.release_materialized_closure_owner(root,owner='target',retain_operation_id=target)
        monkeypatch.setattr(module,'retirement_page',original)
        journal.release_materialized_closure_owner(root,owner='target',retain_operation_id=target)
        with journal._connection() as db:
            assert db.execute("SELECT count(*) FROM runtime_artifact_closures WHERE closure_state!='retired'").fetchone()==(0,)
