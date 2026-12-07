"""Batched bookkeeping preserves exact retry authority and original custody."""
import time

import pytest

from demiflow import data
from demiflow.execution.contracts.operator_checkpoint import operator_stream_id
from test_checkpoint_plan_storage import prepared, pure
from test_module_15_typed_closures import stored, put, record_leaf, hold
from test_operator_checkpoint_recovery import confirmed_pair


def test_small_closure_completion_failure_keeps_retry_identity_without_partial_members(tmp_path, monkeypatch):
    from demiflow.execution.journal import artifact_closures as closures
    with stored(tmp_path) as (journal, store, bounds):
        leaf = put(store, b'original material')
        root = record_leaf(store, 'result', materials=(leaf,))
        complete = closures.complete
        with monkeypatch.context() as patch:
            def fail(db, operation):
                row = db.execute('SELECT status,closure_state FROM runtime_artifact_closures '
                                 'WHERE operation_id=?', (operation,)).fetchone()
                if row == ('registering', 'live'):
                    raise RuntimeError('lost final completion')
                return complete(db, operation)
            patch.setattr(closures, 'complete', fail)
            with pytest.raises(RuntimeError, match='lost final completion'):
                hold(journal, root, bounds, 'receiver')
        with journal._connection() as db:
            operation, status, state = db.execute('SELECT operation_id,status,closure_state '
                "FROM runtime_artifact_closures WHERE owner='receiver'").fetchone()
            assert (status, state) == ('registering', 'registering')
            assert db.execute('SELECT count(*) FROM runtime_artifact_closure_members '
                              'WHERE operation_id=?', (operation,)).fetchone() == (0,)
            assert not db.execute("SELECT 1 FROM artifact_owner WHERE owner='receiver'").fetchone()
        assert hold(journal, root, bounds, 'receiver') == operation
        with journal._connection() as db:
            assert closures.complete(db, operation)
            assert db.execute('SELECT count(*) FROM runtime_artifact_closure_members '
                              'WHERE operation_id=?', (operation,)).fetchone() == (2,)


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
