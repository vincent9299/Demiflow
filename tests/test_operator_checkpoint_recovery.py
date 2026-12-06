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
from test_checkpoint_plan_storage import prepared, pure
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
