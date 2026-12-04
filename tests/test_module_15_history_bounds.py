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


def test_sealed_history_default_never_uses_writer_rollback_recovery(tmp_path, monkeypatch):
    from demiflow.execution.journal.run_journal import RunJournal
    from demiflow.execution.journal import sealed_plan_facts
    journal = RunJournal(tmp_path)
    journal.initialize({}, attempts=True)
    before = journal.path.read_bytes()
    def forbidden(*args, **kwargs):
        pytest.fail('Historical read borrowed a writer with rollback-recovery authority')
    monkeypatch.setattr(RunJournal, '_open_reader', forbidden)
    assert sealed_plan_facts.recovery_restriction(tmp_path, 'action') is None
    assert sealed_plan_facts.sealed_plan_view(tmp_path, 'action') is None
    assert sealed_plan_facts.sealed_plan_binding(tmp_path, 'action') is None
    assert sealed_plan_facts.identity_bridge(tmp_path, 'action', max_bytes=65536) is None
    from demiflow.execution.journal.dataflow_history import load_execution_version
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    with pytest.raises(DataflowError, match='no sealed plan facts'):
        load_execution_version(tmp_path, 'action', max_bytes=65536)
    assert journal.path.read_bytes() == before


@pytest.mark.parametrize('method', ['latest_execution_commit', 'execution_commits'])
def test_native_commit_selection_bounds_original_identity_before_fetch(history, tmp_path, method):
    history.execute('CREATE TABLE runtime_commits(commit_id, action_id, sequence, status, intent, prepared)')
    history.execute('INSERT INTO runtime_commits VALUES (?,"action",1,"pending","{}",NULL)', ('x' * 2000000,))
    _bounded_fetches(history, 8193)
    with pytest.raises(RecoveryContractError):
        getattr(_ReadonlyJournal(tmp_path, connection=history), method)('action')


@pytest.mark.parametrize('method', ['native_stage_commit', 'stream_scope', 'stream_scopes', 'iter_graph_write_facts', 'latest_stream_scope'])
def test_write_scope_selection_bounds_original_identity_before_fetch(history, tmp_path, method):
    from types import SimpleNamespace
    from demiflow.execution.journal import dataflow_stage_facts as facts
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    history.execute('CREATE TABLE runtime_commit_scopes(scope_id,parent_action_id,declaration)')
    history.execute('CREATE TABLE runtime_commits(commit_id,action_id,sequence,status)')
    wide = 'x' * 2000000
    parent = wide if method in ('native_stage_commit', 'stream_scope') else 'action'
    key = 'scope' if parent == wide else wide
    declaration = dict(schema='demiflow.write.v1',node_id='node',request=dict(scope='whole',ordinal=0))
    if method == 'latest_stream_scope':
        declaration['schema'] = 'demiflow.stream_lance.v3'
    history.execute('INSERT INTO runtime_commit_scopes VALUES (?,?,?)', (key,parent,json.dumps(declaration)))
    reader = _ReadonlyJournal(tmp_path, connection=history)
    _bounded_fetches(history, 8193)
    with pytest.raises((RecoveryContractError, DataflowError)):
        if method == 'native_stage_commit':
            facts.native_stage_commit(reader, tmp_path, scope_id=key, commit_id='commit', report_digest='report')
        elif method == 'stream_scope':
            facts.stream_scope(reader, 'action', key)
        elif method == 'stream_scopes':
            list(facts.stream_scopes(reader, None, 'action', 'node', max_commits=64, max_control_bytes=8192, readonly=True))
        elif method == 'latest_stream_scope':
            from demiflow.execution.journal.run_reader import _latest_stream_lance_scope
            _latest_stream_lance_scope(reader, 'action', 'node')
        else:
            list(facts.iter_graph_write_facts(reader, 'action', {'node': 'whole'},
                                            bounds=SimpleNamespace(max_nodes=64,max_control_bytes=8192)))
