"""Batched bookkeeping preserves exact retry authority and original custody."""
import time

import pytest

from demiflow import data
from demiflow.execution.contracts.operator_checkpoint import operator_stream_id
from test_checkpoint_plan_storage import pure
from _operator_ledger_fixture import prepared
from test_module_15_typed_closures import stored, put, record_leaf, hold
from test_operator_checkpoint_recovery import confirmed_pair


def test_finish_rollback_keeps_both_head_owners_and_original_candidate(tmp_path, monkeypatch):
    from copy import deepcopy
    from dataclasses import asdict
    from test_operator_checkpoint_journal import participants, persist, saved_value
    with prepared(tmp_path, data.range(2).map(pure, concurrency=1, node_concurrency=1)) as (execution, _):
        ledger, members = participants(execution)
        candidate, work = members['transform']
        first, _, old = persist(execution, ledger, saved_value(candidate))
        assert ledger.confirm(first)
        ledger.finish(first)
        candidate = deepcopy(candidate); candidate.update(version=2, expected_version=1)
        ledger.register(candidate, work=work)
        state = execution._store.put(iter((b'new state',)), max_bytes=9, media_type='application/octet-stream')
        second, _, new = persist(execution, ledger, saved_value(candidate, states={'state': asdict(state)}))
        assert ledger.confirm(second)
        original = ledger._charge
        with monkeypatch.context() as patch:
            def fail(db, **kwargs):
                original(db, **kwargs)
                if kwargs.get('size', 0) < 0:
                    raise RuntimeError('finish commit failed')
            patch.setattr(ledger, '_charge', fail)
            with pytest.raises(RuntimeError, match='finish commit failed'):
                ledger.finish(second)
        with ledger.journal._connection() as db:
            assert db.execute('SELECT status FROM runtime_operator_checkpoints WHERE candidate_id=?',
                              (second,)).fetchone() == ('confirmed',)
            for closure in (*old.values(), *new.values()):
                assert db.execute('SELECT status FROM runtime_artifact_closures WHERE operation_id=?',
                                  (closure,)).fetchone() == ('complete',)
            assert db.execute('SELECT 1 FROM artifact_owner WHERE digest=?', (state.digest,)).fetchone()
        ledger.finish(second)


def test_retirement_transfer_rollback_and_lost_drain_preserve_retryable_custody(tmp_path, monkeypatch):
    from demiflow.execution.journal import artifact_closures
    with prepared(tmp_path, data.range(100).map(pure, concurrency=1, node_concurrency=1)) as (execution, _):
        ledger, _, emitted = confirmed_pair(execution, pending=False, complete=True)
        stream_id = operator_stream_id(emitted['stream'])
        with ledger.journal._connection() as db:
            segment, closure = db.execute('SELECT segment_id,closure_id FROM runtime_operator_segments '
                                         'WHERE stream_id=?', (stream_id,)).fetchone()
        assert ledger.retire_output(stream_id, segment)
        original = ledger.journal._release_artifact_closure
        with monkeypatch.context() as patch:
            def fail(*args, **kwargs):
                original(*args, **kwargs)
                raise RuntimeError('retirement transfer failed')
            patch.setattr(ledger.journal, '_release_artifact_closure', fail)
            with pytest.raises(RuntimeError, match='retirement transfer failed'):
                ledger.drain_retirements()
        with ledger.journal._connection() as db:
            assert db.execute('SELECT operation_id FROM runtime_operator_retirements').fetchone() == (closure,)
            assert db.execute('SELECT status FROM runtime_artifact_closures WHERE operation_id=?',
                              (closure,)).fetchone() == ('complete',)
        with monkeypatch.context() as patch:
            def fail(*args, **kwargs):
                raise RuntimeError('drain not started')
            patch.setattr(artifact_closures, 'drain', fail)
            with pytest.raises(RuntimeError, match='drain not started'):
                ledger.drain_retirements()
        with ledger.journal._connection() as db:
            assert db.execute('SELECT count(*) FROM runtime_operator_retirements').fetchone() == (0,)
            assert db.execute('SELECT status,closure_state FROM runtime_artifact_closures WHERE operation_id=?',
                              (closure,)).fetchone() == ('released', 'retiring')
            assert db.execute('SELECT 1 FROM runtime_artifact_closure_members WHERE operation_id=?',
                              (closure,)).fetchone()
        ledger.drain_retirements()
        with ledger.journal._connection() as db:
            assert db.execute('SELECT closure_state FROM runtime_artifact_closures WHERE operation_id=?',
                              (closure,)).fetchone() == ('retired',)


def test_small_closure_completion_failure_rolls_back_intent_and_members(tmp_path, monkeypatch):
    from demiflow.execution.journal import artifact_closures as closures
    with stored(tmp_path) as (journal, store, bounds):
        leaf = put(store, b'original material')
        root = record_leaf(store, 'result', materials=(leaf,))
        complete, attempted = closures.complete, []
        with monkeypatch.context() as patch:
            def fail(db, operation):
                row = db.execute('SELECT status,closure_state FROM runtime_artifact_closures '
                                 'WHERE operation_id=?', (operation,)).fetchone()
                if row == ('registering', 'live'):
                    attempted.append(operation)
                    raise RuntimeError('lost final completion')
                return complete(db, operation)
            patch.setattr(closures, 'complete', fail)
            with pytest.raises(RuntimeError, match='lost final completion'):
                hold(journal, root, bounds, 'receiver')
        with journal._connection() as db:
            operation, = attempted
            assert not db.execute('SELECT 1 FROM runtime_artifact_closures '
                                  "WHERE owner='receiver'").fetchone()
            assert db.execute('SELECT count(*) FROM runtime_artifact_closure_members '
                              'WHERE operation_id=?', (operation,)).fetchone() == (0,)
            assert not db.execute("SELECT 1 FROM artifact_owner WHERE owner='receiver'").fetchone()
        assert hold(journal, root, bounds, 'receiver') == operation
        with journal._connection() as db:
            assert closures.complete(db, operation)
            assert db.execute('SELECT count(*) FROM runtime_artifact_closure_members '
                              'WHERE operation_id=?', (operation,)).fetchone() == (2,)


def test_small_closure_lost_commit_reply_retries_from_cold_journal(tmp_path, monkeypatch):
    from contextlib import contextmanager
    from dataclasses import asdict
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.journal.run_journal import RunJournal
    from demiflow.execution.journal import artifact_closures as closures
    with stored(tmp_path) as (journal, store, bounds):
        leaf = put(store, b'original material')
        root = record_leaf(store, 'result', materials=(leaf,))
        operation = identity(['test-hold', 'receiver', asdict(root)])
        guard = journal.execution_guard
        with monkeypatch.context() as patch:
            @contextmanager
            def lost_reply(fence):
                with guard(fence) as db:
                    yield db
                    completed = db.execute('SELECT status FROM runtime_artifact_closures '
                        'WHERE operation_id=?', (operation,)).fetchone() == ('complete',)
                if completed:
                    raise RuntimeError('lost committed closure reply')
            patch.setattr(journal, 'execution_guard', lost_reply)
            with pytest.raises(RuntimeError, match='lost committed closure reply'):
                hold(journal, root, bounds, 'receiver')
        cold = RunJournal(tmp_path)
        assert hold(cold, root, bounds, 'receiver') == operation
        with cold._connection() as db:
            assert closures.complete(db, operation)
            assert db.execute('SELECT count(*) FROM runtime_artifact_closure_members '
                              'WHERE operation_id=?', (operation,)).fetchone() == (2,)
            assert db.execute('SELECT count(*) FROM runtime_artifact_closures '
                              "WHERE owner='receiver'").fetchone() == (1,)
        assert cold.artifact_owners(leaf, limit=8)[0] == ('receiver',)


def test_retirement_page_failure_rolls_back_coverage_custody_and_scan_cursor(tmp_path, monkeypatch):
    with prepared(tmp_path, data.range(100).map(pure, concurrency=1, node_concurrency=1)) as (execution, _):
        ledger, _, emitted = confirmed_pair(execution, pending=False, complete=True)
        stream_id = operator_stream_id(emitted['stream'])
        charge = ledger._charge
        with monkeypatch.context() as patch:
            def fail(db, **kwargs):
                charge(db, **kwargs)
                if kwargs.get('segments') == -1:
                    raise RuntimeError('lost retirement page commit')
            patch.setattr(ledger, '_charge', fail)
            with pytest.raises(RuntimeError, match='lost retirement page commit'):
                ledger.retire_consumed_outputs(deadline=time.monotonic() + 20)
        assert getattr(ledger, '_retirement_cursor', ('', '')) == ('', '')
        with ledger.journal._connection() as db:
            assert db.execute('SELECT count(*) FROM runtime_operator_segments WHERE stream_id=?',
                              (stream_id,)).fetchone() == (1,)
            assert db.execute('SELECT count(*) FROM runtime_operator_retirements').fetchone() == (0,)
        assert ledger.retire_consumed_outputs(deadline=time.monotonic() + 20)
        with ledger.journal._connection() as db:
            assert db.execute('SELECT count(*) FROM runtime_operator_segments WHERE stream_id=?',
                              (stream_id,)).fetchone() == (0,)


@pytest.mark.parametrize('after_commit', [False, True])
def test_save_cleanup_and_output_page_retry_as_one_original_transaction(tmp_path, monkeypatch, after_commit):
    from demiflow.execution.journal import artifact_closures
    from test_operator_checkpoint_journal import participants, persist, saved_value, output, cursor
    with prepared(tmp_path, data.range(2).map(pure, concurrency=1, node_concurrency=1)) as (execution, _):
        ledger, members = participants(execution)
        producer, _ = members['source']
        consumer, _ = members['transform']
        emitted, port, _, _ = output(execution, producer, range(2))
        first, _, _ = persist(execution, ledger, saved_value(producer, outputs=[emitted], cursor=cursor(producer, 2)))
        assert ledger.confirm(first)
        ledger.finish(first)
        incoming = dict(stream=emitted['stream'], input_port=port, represented=[[0, 2]], completed=[[0, 2]], pending=[])
        second, _, _ = persist(execution, ledger, saved_value(consumer, inputs=[incoming]))
        assert ledger.confirm(second)
        stream_id = operator_stream_id(emitted['stream'])
        material = emitted['segments'][0]['material']
        charge = ledger._charge
        with monkeypatch.context() as patch:
            if after_commit:
                def fail(*args, **kwargs):
                    raise RuntimeError('lost combined cleanup')
                patch.setattr(artifact_closures, 'drain', fail)
            else:
                def fail(db, **kwargs):
                    charge(db, **kwargs)
                    if kwargs.get('segments') == -1:
                        raise RuntimeError('lost combined cleanup')
                patch.setattr(ledger, '_charge', fail)
            with pytest.raises(RuntimeError, match='lost combined cleanup'):
                ledger.finish(second, retirement_deadline=time.monotonic() + 20)
        assert getattr(ledger, '_retirement_cursor', ('', '')) == ('', '')
        with ledger.journal._connection() as db:
            assert db.execute('SELECT count(*) FROM runtime_operator_checkpoints WHERE candidate_id=?',
                (second,)).fetchone() == (0 if after_commit else 1,)
            assert db.execute('SELECT count(*) FROM runtime_operator_segments WHERE stream_id=?',
                (stream_id,)).fetchone() == (0 if after_commit else 1,)
            assert db.execute('SELECT bytes FROM runtime_dataflow_objects WHERE store_id=? AND digest=?',
                (material['store_id'], material['digest'])).fetchone() == (material['size_bytes'],)
        ledger.finish(second, retirement_deadline=time.monotonic() + 20)
        with ledger.journal._connection() as db:
            assert db.execute('SELECT count(*) FROM runtime_operator_checkpoints WHERE candidate_id=?',
                (second,)).fetchone() == (0,)
            assert db.execute('SELECT count(*) FROM runtime_operator_segments WHERE stream_id=?',
                (stream_id,)).fetchone() == (0,)
            assert db.execute('SELECT count(*) FROM runtime_operator_retirements').fetchone() == (0,)


@pytest.mark.parametrize('phase', ['saved', 'confirm'])
@pytest.mark.parametrize('failure_point', ['charge', 'metadata', 'after_commit'])
def test_confirmation_and_finish_preserve_original_custody_on_failure_and_cold_retry(
        tmp_path, monkeypatch, phase, failure_point):
    from copy import deepcopy
    from dataclasses import asdict
    from demiflow.execution.journal import artifact_closures
    from demiflow.execution.journal.operator_checkpoints import OperatorCheckpointJournal
    from demiflow.execution.contracts.operator_checkpoint import operator_unit_id
    from test_operator_checkpoint_journal import participants, persist, saved_value
    after_commit = failure_point == 'after_commit'
    with prepared(tmp_path, data.range(2).map(pure, concurrency=1, node_concurrency=1)) as (execution, _):
        ledger, members = participants(execution)
        candidate, work = members['transform']
        first, _, old = persist(execution, ledger, saved_value(candidate))
        assert ledger.confirm(first)
        ledger.finish(first)
        candidate = deepcopy(candidate)
        candidate.update(version=2, expected_version=1)
        ledger.register(candidate, work=work)
        state = execution._store.put(iter((b'new state',)), max_bytes=9, media_type='application/octet-stream')
        arguments = []
        saved = ledger.saved
        with monkeypatch.context() as patch:
            def capture(value, **kwargs):
                arguments.append((value, kwargs))
                if phase == 'confirm':
                    return saved(value, **kwargs)
            patch.setattr(ledger, 'saved', capture)
            second, _, new = persist(execution, ledger, saved_value(candidate, states={'state': asdict(state)}))
        value, kwargs = arguments[0]
        def retry(owner):
            deadline = time.monotonic() + 20
            return (owner.saved(value, **kwargs, confirm=True, retirement_deadline=deadline)
                    if phase == 'saved' else owner.confirm(second, retirement_deadline=deadline))
        with monkeypatch.context() as patch:
            if after_commit:
                def fail(*args, **kwargs):
                    raise RuntimeError('lost confirmation finish')
                patch.setattr(artifact_closures, 'drain', fail)
            elif failure_point == 'metadata':
                prefix = artifact_closures._retire_metadata_prefix
                def fail(journal, db, **kwargs):
                    prefix(journal, db, **kwargs)
                    for operation in old.values():
                        assert db.execute('SELECT closure_state FROM runtime_artifact_closures '
                            'WHERE operation_id=?', (operation,)).fetchone() == ('retired',)
                    raise RuntimeError('lost confirmation finish')
                patch.setattr(artifact_closures, '_retire_metadata_prefix', fail)
            else:
                charge = ledger._charge
                def fail(db, **kwargs):
                    charge(db, **kwargs)
                    if kwargs.get('size', 0) < 0:
                        raise RuntimeError('lost confirmation finish')
                patch.setattr(ledger, '_charge', fail)
            with pytest.raises(RuntimeError, match='lost confirmation finish'):
                retry(ledger)
        uid = operator_unit_id(candidate['unit'], bounds=ledger.bounds)
        with ledger.journal._connection() as db:
            assert db.execute('SELECT head_version,status,candidate_id FROM runtime_operator_checkpoints '
                'WHERE unit_id=?', (uid,)).fetchone() == (
                    (2, 'idle', None) if after_commit else
                    (1, 'capturing' if phase == 'saved' else 'saved', second))
            for operation in old.values():
                assert db.execute('SELECT status FROM runtime_artifact_closures WHERE operation_id=?',
                    (operation,)).fetchone() == ('released' if after_commit else 'complete',)
            for operation in new.values():
                assert db.execute('SELECT status FROM runtime_artifact_closures WHERE operation_id=?',
                    (operation,)).fetchone() == ('complete',)
            assert db.execute('SELECT 1 FROM artifact_owner WHERE digest=?', (state.digest,)).fetchone()
        cold = OperatorCheckpointJournal(ledger.journal, ledger.fence, ledger.action_id)
        assert retry(cold)
        assert cold.head(uid)['candidate'] == candidate
        assert retry(cold)  # Lost replies must not add versions or recreate old custody.
        with cold.journal._connection() as db:
            assert db.execute('SELECT head_version,status,candidate_id FROM runtime_operator_checkpoints '
                'WHERE unit_id=?', (uid,)).fetchone() == (2, 'idle', None)
            for operation in old.values():
                assert db.execute('SELECT closure_state FROM runtime_artifact_closures WHERE operation_id=?',
                    (operation,)).fetchone() == ('retired',)
            assert db.execute('SELECT 1 FROM artifact_owner WHERE digest=?', (state.digest,)).fetchone()
