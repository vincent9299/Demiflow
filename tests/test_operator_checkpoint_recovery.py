"""Independent head selection reads original files through a fresh journal."""
import time

import pytest

from demiflow import data
from demiflow.execution.checkpoint.operator_recovery import OperatorRecoverySelection
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.operator_checkpoint import operator_stream_id, operator_unit_id
from demiflow.execution.exchange.operator_replay import OperatorReplay
from demiflow.execution.journal.operator_checkpoints import OperatorCheckpointJournal
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution.storage.objects import readonly_run_store
from test_checkpoint_plan_storage import pure
from _operator_ledger_fixture import prepared
from test_operator_checkpoint_journal import participants, output, persist, saved_value, cursor


def confirmed_pair(execution, *, pending=True, complete=False):
    ledger, members = participants(execution)
    a, _ = members['source']; b, _ = members['transform']
    emitted, port, _, _ = output(execution, a, range(100))
    aid, _, _ = persist(execution, ledger, saved_value(a, outputs=[emitted], cursor=cursor(a, 100)))
    assert ledger.confirm(aid)
    ledger.finish(aid)
    end = 100 if complete else 80 + int(pending)
    incoming = dict(stream=emitted['stream'], input_port=port, represented=[[0, end]],
        completed=[[0, 100]] if complete else [[0, 80]], pending=[[80, 81]] if pending else [])
    bid, _, _ = persist(execution, ledger, saved_value(b, inputs=[incoming]))
    assert ledger.confirm(bid)
    ledger.finish(bid)
    return ledger, b, emitted


def test_confirmed_custody_reader_respects_remaining_memory_and_rechecks_the_seal(tmp_path):
    from dataclasses import replace
    from demiflow.execution.journal.run_reader import RunReadError
    from demiflow.execution.journal.operator_checkpoints import confirmed_closure_authority, confirmed_closures
    with prepared(tmp_path, data.range(100).map(pure, concurrency=1, node_concurrency=1)) as (execution, _):
        ledger, _, _ = confirmed_pair(execution)
        arguments = dict(fence=ledger.fence, deadline=time.monotonic() + 20)
        with pytest.raises(RunReadError, match='BUDGET_EXCEEDED') as limited:
            confirmed_closure_authority(ledger.journal, ledger.action_id,
                bounds=replace(execution._bounds, max_resident_bytes=4096), **arguments)
        assert limited.value.code == 'resource_limit'
        authority = confirmed_closure_authority(ledger.journal, ledger.action_id,
            bounds=execution._bounds, **arguments)
        assert set(authority) == {'seal', 'plan'}
        pages = confirmed_closures(ledger.journal, ledger.action_id, bounds=execution._bounds,
                                   authority=authority, **arguments)
        assert next(pages)['reference']['size_bytes'] > 0
        with ledger.journal.execution_guard(ledger.fence) as db:
            db.execute('UPDATE runtime_operator_checkpoint_plans SET document=? WHERE action_id=?',
                       ('{}', ledger.action_id))
        try:
            with pytest.raises(DataflowError, match='authenticated original seal or protocol'):
                next(pages)
        finally:
            with ledger.journal.execution_guard(ledger.fence) as db:
                db.execute('UPDATE runtime_operator_checkpoint_plans SET document=? WHERE action_id=?',
                           (authority['plan'], ledger.action_id))


@pytest.mark.parametrize('pending', [False, True])
def test_fresh_journal_selects_local_heads_and_replays_only_unsaved_input(tmp_path, pending):
    with prepared(tmp_path, data.range(100).map(pure, concurrency=1, node_concurrency=1)) as (execution, _):
        ledger, consumer, emitted = confirmed_pair(execution, pending=pending)
        journal = RunJournal(ledger.journal.directory)
        fresh = OperatorCheckpointJournal(journal, ledger.fence, ledger.action_id)
        reader = readonly_run_store(journal.directory, store_id=execution._store.store_id, bounds=execution._bounds)
        try:
            with OperatorRecoverySelection(fresh, store=reader, owner='restore-original', deadline=time.monotonic()+20) as view:
                head = view.head(operator_unit_id(consumer['unit'], bounds=execution._bounds))
                assert head['inputs'][0]['completed'] == ((0, 80),)
                assert head['inputs'][0]['pending'] == (((80, 81),) if pending else ())
                plan = view.replay(operator_stream_id(emitted['stream']), represented=head['inputs'][0]['represented'])
                start = 81 if pending else 80
                assert len(plan) == 1 and plan[0]['missing'] == ((start, 100),)
                replay = OperatorReplay(plan[0]['descriptor'], stream=plan[0]['stream'],
                    represented=head['inputs'][0]['represented'], selected=plan[0]['missing'], store=reader, bounds=execution._bounds)
                rows = list(replay)
                assert [ordinal for _, ordinal in rows] == list(range(start, 100))
                assert [record.inline['original'] for record, _ in rows] == list(range(start, 100))
                with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
                    ledger.begin_recovery_selection('different-selection')
            with journal._connection() as db:
                assert not db.execute("SELECT 1 FROM artifact_owner WHERE owner='restore-original'").fetchone()
                assert db.execute('SELECT recovery_owner FROM runtime_operator_checkpoint_plans WHERE action_id=?',
                                  (ledger.action_id,)).fetchone() == (None,)
        finally:
            reader.close()


def test_retired_originals_cannot_be_replaced_by_upstream_reexecution(tmp_path):
    with prepared(tmp_path, data.range(100).map(pure, concurrency=1, node_concurrency=1)) as (execution, _):
        ledger, _, emitted = confirmed_pair(execution, pending=False, complete=True)
        stream_id = operator_stream_id(emitted['stream'])
        assert ledger.retire_output(stream_id, emitted['segments'][0]['segment_id'])
        ledger.drain_retirements()
        with OperatorRecoverySelection(ledger, store=execution._store, owner='original-view', deadline=time.monotonic()+20) as view:
            assert view.replay(stream_id, represented=[[0, 100]]) == ()
            with pytest.raises(DataflowError, match='positively retired original output'):
                view.replay(stream_id, represented=[[0, 80]])


def test_final_output_retirement_revisits_rows_passed_while_recovery_held_them(tmp_path):
    with prepared(tmp_path, data.range(100).map(pure, concurrency=1, node_concurrency=1)) as (execution, _):
        ledger, _, emitted = confirmed_pair(execution, pending=False, complete=True)
        stream_id = operator_stream_id(emitted['stream'])
        with OperatorRecoverySelection(ledger, store=execution._store, owner='held-during-page',
                deadline=time.monotonic() + 20):
            assert not ledger.retire_consumed_outputs(deadline=time.monotonic() + 20, limit=1)
        # The fair live cursor has passed this still-owned row. Final cleanup
        # must explicitly revisit it even if its next page is already empty.
        assert ledger.retire_consumed_outputs(deadline=time.monotonic() + 20, restart=True)
        with ledger.journal._connection() as db:
            assert db.execute('SELECT count(*) FROM runtime_operator_segments WHERE stream_id=?',
                (stream_id,)).fetchone() == (0,)


def test_unknown_pin_reply_retries_original_owner_before_exposing_state(tmp_path, monkeypatch):
    with prepared(tmp_path, data.range(100).map(pure, concurrency=1, node_concurrency=1)) as (execution, _):
        ledger, consumer, _ = confirmed_pair(execution)
        retain, attempts = ledger.journal.retain_artifact_closure, []
        def lost(*args, **kwargs):
            result = retain(*args, **kwargs)
            attempts.append(kwargs['operation_id'])
            if len(attempts) == 1:
                raise ConnectionError('pin response lost')
            return result
        with OperatorRecoverySelection(ledger, store=execution._store, owner='pin-retry', deadline=time.monotonic()+20) as view:
            with monkeypatch.context() as patch:
                patch.setattr(ledger.journal, 'retain_artifact_closure', lost)
                unit_id = operator_unit_id(consumer['unit'], bounds=execution._bounds)
                with pytest.raises(ConnectionError):
                    view.head(unit_id)
                assert view.head(unit_id)['candidate']['version'] == 1
                assert attempts[0] == attempts[1]


def test_failed_atomic_pin_registration_rolls_back_without_fabricating_completion(tmp_path, monkeypatch):
    from demiflow.execution.journal import artifact_closures
    with prepared(tmp_path, data.range(100).map(pure, concurrency=1, node_concurrency=1)) as (execution, _):
        ledger, consumer, _ = confirmed_pair(execution)
        registering, seen = artifact_closures._registering, []
        def fail_page(db, operation):
            registering(db, operation)
            if db.execute('SELECT owner FROM runtime_artifact_closures WHERE operation_id=?',
                          (operation,)).fetchone() == ('partial-pin',):
                seen.append(operation)
                raise ConnectionError('pin membership page lost')
        monkeypatch.setattr(artifact_closures, '_registering', fail_page)
        with pytest.raises(DataflowError, match='Cannot verify the original typed closure') as failure:
            with OperatorRecoverySelection(ledger, store=execution._store, owner='partial-pin',
                    deadline=time.monotonic() + 20) as view:
                view.head(operator_unit_id(consumer['unit'], bounds=execution._bounds))
        assert isinstance(failure.value.__cause__, ConnectionError)
        assert seen and not view.active
        with ledger.journal._connection() as db:
            # This reused one-object closure now registers atomically. A
            # failure before commit leaves no partial registration to retire.
            assert db.execute('SELECT status FROM runtime_artifact_closures WHERE operation_id=?',
                              (seen[0],)).fetchone() is None
            assert not db.execute("SELECT 1 FROM artifact_owner WHERE owner='partial-pin'").fetchone()
            assert db.execute('SELECT recovery_owner FROM runtime_operator_checkpoint_plans WHERE action_id=?',
                              (ledger.action_id,)).fetchone() == (None,)


def test_restore_carrier_rejects_overlapping_original_replay_selections(tmp_path):
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.execution.contracts.operator_restore import SCHEMA, decode_operator_restore
    with prepared(tmp_path, data.range(100).map(pure, concurrency=1, node_concurrency=1)) as (execution, _):
        ledger, _, emitted = confirmed_pair(execution, pending=False)
        producer = emitted['stream']['producer_unit_id']
        with OperatorRecoverySelection(ledger, store=execution._store, owner='overlap-check',
                deadline=time.monotonic() + 20) as view:
            selected = ledger.selected_head(producer, owner=view.owner)
            carrier = dict(schema=SCHEMA, run_id=selected['unit']['run_id'], action_id=ledger.action_id,
                attempt=1, fence=ledger.fence, plan_id=ledger.physical.plan_id,
                plan_revision=ledger.physical.plan_revision, work_id='a'*64, work_digest='b'*64,
                units={producer:selected}, replay=[dict(stream=emitted['stream'],
                    descriptor=emitted['segments'][0], missing=[[80,90]])])
            assert decode_operator_restore(carrier, bounds=ledger.bounds)
            carrier['replay'].append(dict(thaw_json(carrier['replay'][0]), missing=[[85,100]]))
            with pytest.raises(DataflowError, match='repeats its selected original range'):
                decode_operator_restore(carrier, bounds=ledger.bounds)


def test_consumed_output_pages_preserve_live_recovery_selection_and_physical_charge(tmp_path):
    with prepared(tmp_path, data.range(100).map(pure, concurrency=1, node_concurrency=1)) as (execution, _):
        ledger, _, emitted = confirmed_pair(execution, pending=False, complete=True)
        stream_id = operator_stream_id(emitted['stream'])
        reference = emitted['segments'][0]['material']
        with OperatorRecoverySelection(ledger, store=execution._store, owner='page-pin',
                deadline=time.monotonic() + 20):
            assert not ledger.retire_consumed_outputs(deadline=time.monotonic() + 20, limit=1)
            with ledger.journal._connection() as db:
                assert db.execute('SELECT count(*) FROM runtime_operator_segments WHERE stream_id=?',
                                  (stream_id,)).fetchone() == (1,)
        assert ledger.retire_consumed_outputs(deadline=time.monotonic() + 20, limit=1)
        assert not ledger.retire_consumed_outputs(deadline=time.monotonic() + 20, limit=1)
        with ledger.journal._connection() as db:
            assert db.execute('SELECT count(*) FROM runtime_operator_segments WHERE stream_id=?',
                              (stream_id,)).fetchone() == (0,)
            assert db.execute('SELECT bytes FROM runtime_dataflow_objects WHERE store_id=? AND digest=?',
                              (reference['store_id'], reference['digest'])).fetchone() == (reference['size_bytes'],)
        with OperatorRecoverySelection(ledger, store=execution._store, owner='after-page',
                deadline=time.monotonic() + 20) as view:
            assert view.replay(stream_id, represented=[[0, 100]]) == ()
            with pytest.raises(DataflowError, match='positively retired'):
                view.replay(stream_id, represented=[[0, 80]])


@pytest.mark.parametrize('retired', [False, True])
def test_selected_head_skips_only_positively_retired_material(tmp_path, retired):
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.execution.checkpoint.operator_validation import (
        validate_selected_operator_manifest, validate_saved_operator_manifest,
    )
    with prepared(tmp_path, data.range(100).map(pure, concurrency=1, node_concurrency=1)) as (execution, _):
        ledger, _, emitted = confirmed_pair(execution, pending=False, complete=True)
        stream_id = operator_stream_id(emitted['stream'])
        if retired:
            assert ledger.retire_output(stream_id, emitted['segments'][0]['segment_id'])
            ledger.drain_retirements()
        class MissingOriginal:
            def read(self, ref, **kwargs):
                if ref.digest == emitted['segments'][0]['material']['digest']:
                    raise DataflowError('CORRUPT_ARTIFACT', 'original segment is absent')
                return execution._store.read(ref, **kwargs)
        store = MissingOriginal()
        with OperatorRecoverySelection(ledger, store=store, owner='verify-retired',
                deadline=time.monotonic() + 20) as view:
            member = ledger.selected_head(emitted['stream']['producer_unit_id'], owner=view.owner)
            reference = ArtifactRef(**member['reference'])
            # New candidate acceptance must always verify every new output.
            with pytest.raises(DataflowError, match='original segment is absent'):
                validate_saved_operator_manifest(reference, store=store, bounds=ledger.bounds)
            if retired:
                assert validate_selected_operator_manifest(reference, selection=view)['candidate']['version'] == 1
            else:
                with pytest.raises(DataflowError, match='original segment is absent'):
                    validate_selected_operator_manifest(reference, selection=view)
