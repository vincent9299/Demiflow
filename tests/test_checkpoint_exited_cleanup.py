"""Interrupted capture cleanup uses original real exit, never a synthetic save."""
import json

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution.pipeline.local_kernel import local_execution
from demiflow.execution.pipeline.run_context import RunContext
from test_checkpoint_automatic_capture import LIMITS, pipeline
from test_checkpoint_plan_storage import prepared, root_for


class InterruptedCapture(RuntimeError):
    pass


def test_interrupted_real_capture_requires_exact_physical_exit_and_retires_once(tmp_path, monkeypatch):
    register = RunJournal.register_checkpoint_capture
    cleanup = RunJournal.cleanup_checkpoint_storage
    observed = {}

    def interrupted(journal, fence, *, cut_key, capture_key, binding, bounds):
        register(journal, fence, cut_key=cut_key, capture_key=capture_key, binding=binding, bounds=bounds)
        root = journal.source_binding(cut_key)
        observed.update(root=root, capture=binding, key=cut_key, bounds=bounds)
        journal.close_checkpoint_storage(fence, cut_key=cut_key, bounds=bounds)
        result = cleanup(journal, fence, root['action_id'], physical_digest=root['physical_digest'],
                         closed_cut_ids=(root['cut_id'],))
        assert not result['retired'] and 'physical exit' in result['blocked'][0][1]
        raise InterruptedCapture()

    # Preserve the failed purpose through normal actual shutdown, so each
    # refusal below is tested against the very same original real exit receipt.
    monkeypatch.setattr(RunJournal, 'register_checkpoint_capture', interrupted)
    monkeypatch.setattr(RunJournal, 'cleanup_checkpoint_storage',
                        lambda *a, **kw: {'retired': (), 'blocked': (('deferred-test', 'observer'),)})
    with pytest.raises(RecoveryContractError, match='unconfirmed actions'), RunContext.start(
            tmp_path / 'run', limits=LIMITS) as run, local_execution(
            workers=1, partitions=1, worker_mode='thread'):
        with pytest.raises(InterruptedCapture):
            pipeline().take_all(max_rows=16, max_bytes=65536)
        root, capture, cut_key = observed['root'], observed['capture'], observed['key']
        def attempt(**overrides):
            return cleanup(run.journal, run.fence, root['action_id'],
                physical_digest=root['physical_digest'], closed_cut_ids=(root['cut_id'],), **overrides)
        assert not run.journal.retire_checkpoint_storage(run.fence, cut_key=cut_key,
                                                       bounds=observed['bounds'])
        no_driver = cleanup(run.journal, run.fence, root['action_id'], physical_digest=root['physical_digest'])
        assert 'Driver' in no_driver['blocked'][0][1]
        work, = capture['works']
        allocation = work['allocation_id']
        with run.journal._connection() as db:
            allocation_row = db.execute('SELECT document,cleanup,scope_id FROM resource_allocations WHERE allocation_id=?',
                                        (allocation,)).fetchone()
            scope_row = db.execute('SELECT document,state FROM resource_scopes WHERE scope_id=?',
                                   (allocation_row[2],)).fetchone()
        assert allocation_row[1] == 'CONFIRMED' and scope_row[1] == 'CLOSED'
        original = json.loads(allocation_row[0])
        for change in ({'boot_id': 'another-birth'}, {'evidence_ref': None}, {'evidence_ref': 'never-spawned:test'}):
            with run.journal.execution_guard(run.fence) as db:
                db.execute('UPDATE resource_allocations SET document=? WHERE allocation_id=?',
                           (json.dumps({**original, **change}), allocation))
            try:
                assert not attempt()['retired']
                assert run.journal.source_binding(cut_key) == root
            finally:
                with run.journal.execution_guard(run.fence) as db:
                    db.execute('UPDATE resource_allocations SET document=? WHERE allocation_id=?',
                               (allocation_row[0], allocation))
        with run.journal.execution_guard(run.fence) as db:
            db.execute('UPDATE resource_scopes SET document=? WHERE scope_id=?',
                       (json.dumps({**json.loads(scope_row[0]), 'authority_ref': 'wrong-fence'}), allocation_row[2]))
        try:
            assert not attempt()['retired']
        finally:
            with run.journal.execution_guard(run.fence) as db:
                db.execute('UPDATE resource_scopes SET document=? WHERE scope_id=?', (scope_row[0], allocation_row[2]))
        before = run.journal.storage_usage()
        assert attempt() == {'retired': (root['cut_id'],), 'blocked': ()}
        assert run.journal.source_binding(cut_key) is None
        assert run.journal.storage_usage() == before
        assert attempt() == {'retired': (), 'blocked': ()}


@pytest.mark.parametrize('blocker', ['commit', 'staging', 'closure', 'owner', 'gc'])
def test_exited_cleanup_preserves_original_unconfirmed_material(tmp_path, blocker):
    with prepared(tmp_path, data.range(3)) as (execution, services):
        run, physical = execution._action.context, execution._physical
        root = root_for(execution, blocker)
        cut = run.journal.register_checkpoint_storage(run.fence, binding=root, bounds=physical.bounds)
        run.journal.close_checkpoint_storage(run.fence, cut_key=cut, bounds=physical.bounds)
        # Corrupt/unknown durable facts must be conservative even without any
        # capture thread. Roll back the injected row after the guarded read.
        if blocker == 'commit':
            sql = "INSERT INTO runtime_commits(commit_id,action_id,sequence,status,intent) VALUES ('unknown',?,1,'prepared','{}')"
            args = (root['action_id'],)
            delete = "DELETE FROM runtime_commits WHERE commit_id='unknown'"
        elif blocker in ('staging', 'gc'):
            sql = 'INSERT INTO runtime_dataflow_staging(reservation_id,store_id,device,inode,initial_bytes,checkpoint_cut_key) VALUES (\'unknown\',\'local\',1,1,1,?)'
            args, delete = (cut,), "DELETE FROM runtime_dataflow_staging WHERE reservation_id='unknown'"
        elif blocker == 'owner':
            sql = "INSERT INTO artifact_owner(store_id,digest,key,owner,operation_id) VALUES ('local','unknown','unknown',?,'unknown')"
            args, delete = (root['cut_id'],), "DELETE FROM artifact_owner WHERE digest='unknown'"
        else:
            # Use the actual 14 closure interface below, avoiding forged refs.
            ref = execution._store.put(iter((b'held candidate',)), max_bytes=32, media_type='application/octet-stream')
            execution._store.retain_closure(ref, owner=root['cut_id'])
            sql, args, delete = None, (), None
        if sql:
            with run.journal.execution_guard(run.fence) as db:
                db.execute(sql, args)
                if blocker == 'gc':
                    db.execute("INSERT INTO runtime_dataflow_settlements VALUES ('unknown','local','digest',1,1)")
                    db.execute("INSERT INTO runtime_dataflow_gc(gc_id,store_id,digest,bytes,charge_id,device,inode,status,mode) "
                               "VALUES ('unknown','local','digest',1,'unknown',1,1,'prepared','chunk_object')")
        before = run.journal.storage_usage()
        try:
            result = run.journal.cleanup_checkpoint_storage(run.fence, root['action_id'],
                physical_digest=physical.plan_id, closed_cut_ids=(root['cut_id'],))
            assert not result['retired'] and result['blocked']
            assert run.journal.source_binding(cut) == root
            assert run.journal.storage_usage() == before
        finally:
            if delete:
                with run.journal.execution_guard(run.fence) as db:
                    db.execute(delete)
                    if blocker == 'gc':
                        db.execute("DELETE FROM runtime_dataflow_settlements WHERE reservation_id='unknown'")
                        db.execute("DELETE FROM runtime_dataflow_gc WHERE gc_id='unknown'")
            else:
                execution._store.release_closure(ref, owner=root['cut_id'])
        assert run.journal.cleanup_checkpoint_storage(run.fence, root['action_id'],
            physical_digest=physical.plan_id, closed_cut_ids=(root['cut_id'],))['retired'] == (root['cut_id'],)
