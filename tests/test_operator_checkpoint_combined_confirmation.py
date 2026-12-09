"""A saved request may confirm atomically without weakening waiting or retries."""
import pytest

from demiflow import data
from demiflow.execution.contracts.operator_checkpoint import operator_unit_id
from test_checkpoint_plan_storage import pure
from _operator_ledger_fixture import prepared
from test_operator_checkpoint_journal import participants, output, persist, saved_value, cursor


@pytest.mark.parametrize('retire', [False, True])
def test_combined_save_keeps_unsatisfied_input_pending_and_confirms_only_ready_heads(tmp_path, monkeypatch, retire):
    with prepared(tmp_path, data.range(8).map(pure, concurrency=1, node_concurrency=1)) as (execution, _):
        ledger, members = participants(execution)
        source, _ = members['source']; consumer, _ = members['transform']
        emitted, port, _, _ = output(execution, source, [0, 1])
        incoming = dict(stream=emitted['stream'], input_port=port, represented=[[0, 2]],
                        completed=[[0, 1]], pending=[[1, 2]])
        saved, results = ledger.saved, []
        def combined(value, **kwargs):
            import time
            results.append(saved(value, **kwargs, confirm=True,
                retirement_deadline=time.monotonic() + 20 if retire else None))
        monkeypatch.setattr(ledger, 'saved', combined)
        cid, _, _ = persist(execution, ledger, saved_value(consumer, inputs=[incoming]))
        assert results == [False]
        assert_exact_metadata_charge(ledger)
        assert ledger.head(operator_unit_id(consumer['unit'], bounds=ledger.bounds)) is None
        sid, _, _ = persist(execution, ledger, saved_value(source, outputs=[emitted], cursor=cursor(source, 2)))
        assert results == [False, True]
        assert_exact_metadata_charge(ledger)
        assert ledger.head(operator_unit_id(source['unit'], bounds=ledger.bounds)) is not None
        import time
        assert ledger.confirm(cid, retirement_deadline=time.monotonic() + 20 if retire else None)
        assert ledger.head(operator_unit_id(consumer['unit'], bounds=ledger.bounds))['inputs'][0]['pending'] == ((1, 2),)
        ledger.finish(sid); ledger.finish(cid)
        assert_exact_metadata_charge(ledger)


def test_lost_combined_commit_leaves_previous_head_and_retries_original_material(tmp_path, monkeypatch):
    with prepared(tmp_path, data.range(8).map(pure, concurrency=1, node_concurrency=1)) as (execution, _):
        ledger, members = participants(execution)
        source, _ = members['source']
        emitted, _, _, _ = output(execution, source, [0, 1])
        saved, confirm, attempts = ledger.saved, ledger._confirm_one, []
        with monkeypatch.context() as patch:
            def combined(value, **kwargs):
                attempts.append((value, kwargs))
                return saved(value, **kwargs, confirm=True)
            def lost(*args, **kwargs):
                assert confirm(*args, **kwargs)
                raise RuntimeError('lost combined transaction')
            patch.setattr(ledger, 'saved', combined)
            patch.setattr(ledger, '_confirm_one', lost)
            with pytest.raises(RuntimeError, match='lost combined transaction'):
                persist(execution, ledger, saved_value(source, outputs=[emitted], cursor=cursor(source, 2)))
        uid = operator_unit_id(source['unit'], bounds=ledger.bounds)
        assert ledger.head(uid) is None
        with ledger.journal._connection() as db:
            assert db.execute('SELECT status,saved,saved_ref FROM runtime_operator_checkpoints '
                              'WHERE unit_id=?', (uid,)).fetchone() == ('capturing', None, None)
            assert db.execute('SELECT count(*) FROM runtime_operator_outputs').fetchone() == (0,)
        value, kwargs = attempts[0]
        assert saved(value, **kwargs, confirm=True)
        assert ledger.head(uid)['candidate'] == source


def assert_exact_metadata_charge(ledger):
    # Capturing, waiting, confirmed and idle representations must charge only
    # their actual durable bytes. A direct head must neither retain a phantom
    # saved charge nor subtract it again when its original candidate finishes.
    with ledger.journal._connection() as db:
        rows = db.execute('SELECT unit,stage_id,candidate,saved,saved_ref,closures,head,head_ref,metadata_bytes '
                          'FROM runtime_operator_checkpoints WHERE action_id=?', (ledger.action_id,)).fetchall()
        assert rows
        for row in rows:
            assert row[-1] == sum(len(value.encode()) for value in row[:-1] if value is not None)
        total = sum(row[-1] for row in rows)
        for table in ('runtime_operator_outputs', 'runtime_operator_segments'):
            total += db.execute('SELECT coalesce(sum(metadata_bytes),0) FROM ' + table + ' WHERE action_id=?',
                                (ledger.action_id,)).fetchone()[0]
        assert db.execute('SELECT metadata_bytes FROM runtime_operator_checkpoint_plans WHERE action_id=?',
                          (ledger.action_id,)).fetchone() == (total,)
