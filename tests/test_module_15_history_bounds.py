"""Hostile original history stays bounded and within its caller's snapshot."""
import json
import sqlite3
import time

import pytest

from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from demiflow.execution.journal.run_reader import RunReader, _ReadonlyJournal


@pytest.fixture
def history():
    db = sqlite3.connect(':memory:')
    db.execute('CREATE TABLE node_observations(attempt, action_id, node_id, occurrence, sequence, terminal, document)')
    db.execute('CREATE TABLE action_events(attempt, sequence, action_id, kind, document)')
    yield db
    db.close()


def _bounded_fetches(db, maximum):
    fetched = []
    def row_factory(cursor, row):
        for value in row:
            if type(value) in (bytes, str):
                assert len(value) <= maximum, 'Unbounded value crossed the SQLite/Python boundary'
        fetched.append(row)
        return row
    db.row_factory = row_factory
    return fetched


@pytest.mark.parametrize('method', ['observation_scope', 'observation_summaries'])
def test_projection_refuses_wide_json_before_it_leaves_sqlite(history, method):
    value = dict(state='running', plan_id='x' * 2000000, dag_id='a' * 64,
                 plan_revision=1, occurrence_id='b' * 64)
    history.execute('INSERT INTO node_observations VALUES (1, "action", "node", 0, 0, 0, ?)', (json.dumps(value),))
    fetched = _bounded_fetches(history, 8193)
    with pytest.raises(RecoveryContractError):
        getattr(RunReader(history), method)(1)
    assert fetched


@pytest.mark.parametrize('method', ['observation_revision', 'observation_rows', 'observation_summaries', '_events'])
def test_projection_refuses_wide_identity_before_fetch(history, method):
    wide = 'x' * 2000000
    history.execute('INSERT INTO node_observations VALUES (1, ?, "node", 0, 0, 0, ?)',
                    (wide, json.dumps(dict(sequence=0, state='running'))))
    history.execute('INSERT INTO action_events VALUES (1, 1, ?, "intent", "{}")', (wide,))
    fetched = _bounded_fetches(history, 8193)
    reader = RunReader(history)
    with pytest.raises((RecoveryContractError, ValueError)):
        if method == 'observation_rows':
            list(reader.observation_rows(1, limit=1))
        elif method == '_events':
            reader._events(attempt=1)
        else:
            getattr(reader, method)(1)
    assert fetched


def test_output_facts_does_not_fetch_wide_reference(history):
    history.execute('INSERT INTO action_events VALUES (1, 1, "action", "result", ?)',
                    (json.dumps(dict(ref='x' * 2000000)),))
    _bounded_fetches(history, 1048577)
    with pytest.raises(RecoveryContractError):
        RunReader(history).output_facts(1, 'action')


def test_projection_preserves_missing_values_scope_and_selected_attempt(history):
    scope = dict(plan_id='a' * 64, dag_id='b' * 64, plan_revision=1, occurrence_id='c' * 64)
    value = dict(sequence=1, state='succeeded', rows_output=0, **scope)
    history.execute('INSERT INTO node_observations VALUES (1, "action", "node", 0, 1, 1, ?)', (json.dumps(value),))
    history.execute('INSERT INTO action_events VALUES (1, 1, "action", "result", ?)', (json.dumps(dict(ref='old')),))
    history.execute('INSERT INTO action_events VALUES (2, 1, "action", "result", ?)', (json.dumps(dict(ref='new')),))
    reader = RunReader(history)
    summary, = reader.observation_summaries(1)
    assert summary['rows_output'] == 0 and summary['rows_input'] is None
    assert reader.observation_scope(1) == {key: scope[key] for key in ('plan_id', 'dag_id', 'plan_revision')}
    assert reader.output_facts(1, 'action') == {1: {'result': (None, 'old')}}
    assert list(reader.observation_rows(1, limit=1))[0]['sequence'] == 1


@pytest.mark.parametrize('raw', ['{"attempt":1,"attempt":2}', '{"attempt":NaN}', '[' * 65 + '0' + ']' * 65])
def test_control_state_refuses_ambiguous_or_structurally_unbounded_json(history, raw):
    history.execute('CREATE TABLE execution_state(document)')
    history.execute('INSERT INTO execution_state VALUES (?)', (raw,))
    with pytest.raises(RecoveryContractError):
        RunReader(history).state()


def test_native_reader_uses_borrowed_snapshot_for_status_and_recovery(tmp_path, history):
    history.execute('CREATE TABLE execution_state(document)')
    history.execute('INSERT INTO execution_state VALUES (?)', (json.dumps(dict(attempt=1, status='failed')),))
    history.execute('CREATE TABLE runtime_commits(commit_id, action_id, status, prepared)')
    history.commit()
    history.execute('BEGIN')
    reader = _ReadonlyJournal(tmp_path / 'does-not-exist', attempt=1, connection=history)
    assert reader.execution_status() == dict(attempt=1, status='failed')
    assert reader.recovery_state_refs('action', 'commit') is None  # Original legacy schema.
    assert history.in_transaction
    reader.deadline = time.monotonic() - 1
    with pytest.raises(RecoveryContractError, match='deadline'):
        reader.recovery_identity()


@pytest.mark.parametrize('raw', [None, sqlite3.Binary(b'{}')])
def test_native_identity_corruption_is_not_absence(history, tmp_path, raw):
    history.execute('CREATE TABLE runtime_identity(document)')
    history.execute('INSERT INTO runtime_identity VALUES (?)', (raw,))
    reader = _ReadonlyJournal(tmp_path, connection=history)
    with pytest.raises((RecoveryContractError, ValueError)):
        reader.recovery_identity()

@pytest.mark.parametrize('status', ['pending', 'prepared', 'data_committed', 'checkpoint_committed', 'acked'])
def test_history_preserves_every_original_commit_phase(history, status):
    history.execute('CREATE TABLE runtime_commits(commit_id, action_id, sequence, status, intent, prepared)')
    history.execute('CREATE TABLE runtime_receipts(commit_id, sink_id, document)')
    history.execute('INSERT INTO runtime_commits VALUES ("commit", "action", 1, ?, "{}", "{}")', (status,))
    assert _ReadonlyJournal._commit(history, 'commit')['status'] == status


def test_writer_view_isolates_damaged_optional_history(tmp_path):
    from demiflow.execution.journal.run_journal import RunJournal
    journal = RunJournal(tmp_path)
    journal.initialize({}, attempts=True)
    journal.action_event('action', 'result', {'original': True})
    with journal._transaction() as db:
        db.execute('INSERT INTO node_observations VALUES (1,"action","node",0,1,1,"broken")')
    view = journal.execution_view()
    assert view['events'][0]['value'] == {'original': True}
    assert view['observations'] == []
    assert view['observation_diagnostics']['reason'] == 'invalid_history'


@pytest.mark.parametrize('size', [False, True, 0.0, -1, 2**63])
def test_artifact_allocation_requires_exact_finite_bytes(tmp_path, size):
    from test_module_15_typed_closures import stored
    with stored(tmp_path) as (journal, _, _):
        with pytest.raises(RecoveryContractError):
            journal.allocate_artifact('fence', 'scratch/file', size=size)
        with journal._connection() as db:
            assert not db.execute('SELECT 1 FROM runtime_artifacts WHERE path="scratch/file"').fetchone()


def test_writer_action_read_is_bounded_before_fetch(tmp_path, monkeypatch):
    from test_module_15_typed_closures import stored
    with stored(tmp_path) as (journal, _, _):
        with journal.execution_guard('fence') as db:
            db.execute('UPDATE runtime_actions SET declaration=? WHERE action_id="action"',
                       (json.dumps({'wide': 'x' * 2000000}),))
        original = journal._open_reader
        def open_reader():
            db = original()
            _bounded_fetches(db, 1048577)
            return db
        monkeypatch.setattr(journal, '_open_reader', open_reader)
        with pytest.raises(RecoveryContractError):
            journal.execution_action('action')
