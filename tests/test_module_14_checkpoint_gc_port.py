"""The public retired-object gate retains actual P, leases and physical retry."""
from contextlib import contextmanager, closing
import json
import threading
import time

import pytest

from demiflow.errors import ExecutionConflict

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity, RecoveryContractError
from demiflow.execution.journal import checkpoint_gc
from demiflow.execution.storage import gc
from demiflow.execution.storage.lease import exclusive_here
from test_module_14_contract_followthrough import original_store, register_cut, put
from test_module_15_public_owner_ports import generation


@contextmanager
def retired(tmp_path):
    with original_store(tmp_path) as (journal, store, bounds):
        key = register_cut(journal, bounds)
        with closing(store.for_checkpoint(key)) as view:
            ref = put(view, b'original checkpoint P bytes')
        journal.close_checkpoint_storage('fence', cut_key=key, bounds=bounds)
        assert journal.retire_checkpoint_storage('fence', cut_key=key, bounds=bounds, contributions={})
        generation(journal, store, bounds)
        pause = identity('original storage pause')
        # Persist an already ACKed historical generation, as the journal owner
        # fixture does. Bytes, P allocation, inode observations and every GC
        # transaction below are real; no authorization predicate is replaced.
        purpose = dict(schema='demiflow.checkpoint_storage_pause.v1', action_id='action', pause_id=pause,
            fence='fence', attempt=1, expected_revision=1, confirmed_commit_id='c' * 64,
            bindings=[], store_id=store.store_id, driver=None, resumed={}, closed=False)
        with journal.execution_guard('fence') as db:
            checkpoint_gc.migrate(db)
            db.execute('UPDATE runtime_commits SET prepared=? WHERE commit_id=?',
                (json.dumps(dict(state={}, sinks={})), 'c' * 64))
            charge = db.execute('SELECT charge_id FROM runtime_dataflow_objects WHERE digest=?', (ref.digest,)).fetchone()[0]
            db.execute("UPDATE runtime_dataflow_objects SET checkpoint_retired_action='action',checkpoint_retired_revision=1,"
                'checkpoint_retired_commit=? WHERE digest=?', ('c' * 64, ref.digest))
            db.execute('INSERT INTO runtime_sources(action_id,document,checkpoint_pause_action) VALUES (?,?,?)',
                (checkpoint_gc.pause_key('action', pause), json.dumps(purpose), 'action'))
        facts = store.pause_checkpoint_storage(pause)
        journal.record_checkpoint_storage_pause('fence', 'action', pause_id=pause, binding=None, facts=facts, bounds=bounds)
        args = dict(action_id='action', pause_id=pause, bounds=bounds, store_id=store.store_id,
                    digest=ref.digest, charge_id=charge)
        try:
            yield journal, store, bounds, ref, args
        finally:
            store.resume_checkpoint_storage(pause)
            journal.end_checkpoint_storage_pause('fence', 'action', pause_id=pause, binding=None, facts=facts, bounds=bounds)


def collect(store, bounds, args):
    return gc.collect_retired_checkpoint_material(store._journal._action,
        pause_id=args['pause_id'], bounds=bounds)


@pytest.mark.parametrize('point', ['after_prepare', 'after_rename', 'after_quarantine', 'after_unlink'])
def test_same_pause_intent_retries_public_gate_and_refunds_only_physical_completion(tmp_path, monkeypatch, point):
    with retired(tmp_path) as (journal, store, bounds, ref, args):
        charged = journal.storage_usage()
        actual_gate, calls = journal.validate_checkpoint_retired_object, []
        def validate(fence, **kwargs):
            assert exclusive_here(store.root)
            calls.append(kwargs)
            return actual_gate(fence, **kwargs)
        monkeypatch.setattr(journal, 'validate_checkpoint_retired_object', validate)
        with monkeypatch.context() as patch:
            def fault(where):
                if where == point:
                    raise OSError('original physical interruption')
            patch.setattr(gc, '_fault', fault)
            first = collect(store, bounds, args)
        assert first['blocked'] and 'original physical interruption' in first['blocked']
        assert journal.storage_usage() == charged and journal.pending_dataflow_gc()
        result = collect(store, bounds, args)
        assert result == dict(removed=1, bytes=ref.size_bytes, blocked=None)
        assert calls == [args]
        assert not journal.pending_dataflow_gc()
        assert journal.storage_usage() == charged - ref.size_bytes
        assert not (store._objects / ref.key).exists()
        assert collect(store, bounds, args) == dict(removed=0, bytes=0, blocked=None)


@pytest.mark.parametrize('change', ['pause', 'charge', 'retirement', 'owner', 'generation'])
def test_original_public_gate_rechecks_current_facts_without_deletion(tmp_path, change):
    with retired(tmp_path) as (journal, store, bounds, ref, args):
        with gc._exclusive(journal, 'fence', checkpoint=('action', args['pause_id'], bounds)):
            assert journal.validate_checkpoint_retired_object('fence', **args) is None
        changed = dict(args)
        if change == 'pause': changed['pause_id'] = identity('foreign pause')
        elif change == 'charge': changed['charge_id'] = 'foreign'
        elif change == 'owner': journal.bind_artifact_owner('fence', ref, owner='regained', operation_id=identity('regained'))
        else:
            with journal.execution_guard('fence') as db:
                if change == 'retirement':
                    db.execute('UPDATE runtime_dataflow_objects SET checkpoint_retired_revision=2 WHERE digest=?', (ref.digest,))
                else:
                    db.execute("UPDATE runtime_actions SET recovery_revision=2 WHERE action_id='action'")
        before = journal.storage_usage()
        with pytest.raises((DataflowError, RecoveryContractError)):
            journal.validate_checkpoint_retired_object('fence', **changed)
        assert journal.storage_usage() == before and (store._objects / ref.key).is_file()
        if change == 'owner': journal.release_artifact_owner('fence', ref, owner='regained', operation_id=identity('release-regained'))


def test_concurrent_root_cannot_reacquire_a_prepared_physical_intent(tmp_path, monkeypatch):
    with retired(tmp_path) as (journal, store, bounds, ref, args):
        with monkeypatch.context() as patch:
            patch.setattr(gc, '_fault', lambda point: (_ for _ in ()).throw(OSError('interrupt')) if point == 'after_prepare' else None)
            assert collect(store, bounds, args)['blocked']
        before = journal.storage_usage()
        actual = journal.validate_checkpoint_retired_object
        errors = []
        def changed_after_check(fence, **kwargs):
            actual(fence, **kwargs)
            # Another thread attempts a real root acquisition after the short
            # query. The original persisted intent must fence that producer.
            def change():
                try:
                    journal.bind_artifact_owner('fence', ref, owner='racing-root', operation_id=identity('racing-root'))
                except BaseException as exc:
                    errors.append(exc)
            writer = threading.Thread(target=change)
            writer.start(); writer.join(2)
            assert not writer.is_alive()
            assert len(errors) == 1 and isinstance(errors[0], (RecoveryContractError, ExecutionConflict))
        monkeypatch.setattr(journal, 'validate_checkpoint_retired_object', changed_after_check)
        result = collect(store, bounds, args)
        assert result == dict(removed=1, bytes=ref.size_bytes, blocked=None)
        assert journal.storage_usage() == before - ref.size_bytes
        assert not journal.pending_dataflow_gc()
        assert journal.artifact_owners(ref, limit=8)[0] == ()


@pytest.mark.parametrize('field,value', [('checkpoint_retired_action', 'foreign'), ('checkpoint_retired_revision', 2)])
def test_old_intent_without_current_pause_retirement_cannot_reconcile(tmp_path, monkeypatch, field, value):
    with retired(tmp_path) as (journal, store, bounds, ref, args):
        with monkeypatch.context() as patch:
            def interrupt(point):
                if point == 'after_prepare':
                    raise OSError('prepared original intent')
            patch.setattr(gc, '_fault', interrupt)
            assert 'prepared original intent' in collect(store, bounds, args)['blocked']
        before = journal.storage_usage()
        checkpoint = ('action', args['pause_id'], bounds)
        with gc._exclusive(journal, 'fence', checkpoint=checkpoint):
            with journal.execution_guard('fence') as db:
                db.execute('UPDATE runtime_dataflow_objects SET ' + field + '=? WHERE digest=?', (value, ref.digest))
        result = collect(store, bounds, args)
        assert 'successful original checkpoint retirement' in result['blocked']
        assert result['removed'] == result['bytes'] == 0
        assert journal.pending_dataflow_gc() and journal.storage_usage() == before
        assert (store._objects / ref.key).is_file()
        with gc._exclusive(journal, 'fence', checkpoint=checkpoint):
            with journal.execution_guard('fence') as db:
                db.execute('UPDATE runtime_dataflow_objects SET ' + field + '=? WHERE digest=?',
                    ('action' if field.endswith('action') else 1, ref.digest))
        assert collect(store, bounds, args) == dict(removed=1, bytes=ref.size_bytes, blocked=None)
