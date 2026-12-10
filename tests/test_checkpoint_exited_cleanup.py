"""Interrupted capture cleanup uses original real exit, never a synthetic save."""
import json

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.seal.sealed_plans import load_execution_plan
from test_checkpoint_automatic_capture import LIMITS, pipeline
from test_checkpoint_plan_storage import prepared, root_for


class InterruptedCapture(RuntimeError):
    pass


@pytest.fixture(autouse=True)
def original_cut_protocol(monkeypatch):
    from _checkpoint_protocol_fixtures import select_legacy_checkpoint
    select_legacy_checkpoint(monkeypatch)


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
    # Retiring an interrupted storage purpose does not ACK the original source
    # admission window. Its outstanding grants must still prevent run retirement.
    with pytest.raises(DataflowError, match='Execution shares still have original live holders') as failure, RunContext.start(
            tmp_path / 'run', limits=LIMITS,
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread')) as run:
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
    assert failure.value.code == 'CAPACITY_PENDING'


@pytest.mark.parametrize('blocker', ['commit', 'staging', 'closure', 'owner', 'gc', 'handoff'])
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
            if blocker == 'handoff':
                execution._store.release_closure(ref, owner=root['cut_id'])
                with run.journal.execution_guard(run.fence) as db:
                    db.execute("UPDATE runtime_artifact_closures SET pending_commit_id='missing-commit' WHERE owner=?",
                               (root['cut_id'],))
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
                if blocker == 'handoff':
                    with run.journal.execution_guard(run.fence) as db:
                        db.execute('UPDATE runtime_artifact_closures SET pending_commit_id=NULL WHERE owner=?',
                                   (root['cut_id'],))
        assert run.journal.cleanup_checkpoint_storage(run.fence, root['action_id'],
            physical_digest=physical.plan_id, closed_cut_ids=(root['cut_id'],))['retired'] == (root['cut_id'],)


@pytest.mark.parametrize('closed', [False, True])
def test_fresh_attempt_retires_actual_interrupted_capture_without_old_save_receipt(tmp_path, monkeypatch, closed):
    register, cleanup, close = (RunJournal.register_checkpoint_capture,
        RunJournal.cleanup_checkpoint_storage, RunJournal.close_checkpoint_storage)
    failed, recovered = {}, []

    def interrupt_second_capture(journal, fence, **kwargs):
        register(journal, fence, **kwargs)
        root = journal.source_binding(kwargs['cut_key'])
        if root['attempt'] == 1 and any(f['status'] == 'acked' for f in journal.execution_commits(root['action_id'])):
            failed.update(root=root, key=kwargs['cut_key'])
            raise InterruptedCapture('after real first ACK, before second capture dispatch')

    def hold_original_close(journal, fence, **kwargs):
        if not closed and failed.get('key') == kwargs['cut_key']:
            return  # Actual crash window before original close marker.
        return close(journal, fence, **kwargs)

    def observe_cleanup(journal, fence, action_id, **kwargs):
        if kwargs.get('closed_cut_ids'):
            return {'retired': (), 'blocked': (('original-interruption', 'injected crash'),)}
        before = journal.storage_usage()
        result = cleanup(journal, fence, action_id, **kwargs)
        if result['retired']:
            assert result['retired'] == (failed['root']['cut_id'],)
            # Unused P transfers to the original plan; no actual bytes vanish.
            assert journal.storage_usage() == before
            recovered.append(result)
        return result

    monkeypatch.setattr(RunJournal, 'register_checkpoint_capture', interrupt_second_capture)
    monkeypatch.setattr(RunJournal, 'close_checkpoint_storage', hold_original_close)
    monkeypatch.setattr(RunJournal, 'cleanup_checkpoint_storage', observe_cleanup)
    with pytest.raises(InterruptedCapture), RunContext.start(tmp_path / 'run', limits=LIMITS,
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread')) as run:
        reference = run.ref
        pipeline().take_all(max_rows=16, max_bytes=65536)
    original = run.journal.source_binding(failed['key'])
    assert original == failed['root']
    # A new attempt must not reopen this old purpose for any execution write.
    with RunContext.resume(reference) as resumed:
        with pytest.raises(DataflowError, match='run owner'):
            close(resumed.journal, resumed.fence, cut_key=failed['key'],
                  bounds=load_execution_plan(resumed.directory, 'action-1')['physical'].bounds)
        assert pipeline().take_all(max_rows=16, max_bytes=65536) == [{'id': i} for i in range(16)]
        assert resumed.journal.source_binding(failed['key']) is None
    assert len(recovered) == 1
