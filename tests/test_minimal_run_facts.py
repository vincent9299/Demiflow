"""New runs need real actions and effects, never reliable diagnostic rows."""
import sqlite3
import json
import pytest

from demiflow.execution.journal.run_journal import RunJournal
from demiflow.forge.runs import manager as runs
from test_workbench_native_submission import root, native_flow, execute
from test_forge_runtime_review_fixes import control_fixture


def test_native_host_prepares_and_runs_without_node_report_reservations(root):
    prepared = native_flow(root)
    target = runs.directory(root, prepared['run_id'])
    with sqlite3.connect(target / 'run.sqlite') as db:
        assert db.execute('SELECT count(*) FROM node_observations').fetchone()[0] == 0
        assert db.execute('SELECT count(*) FROM forge_action_reservations').fetchone()[0] > 0
    result = execute(root, prepared)
    assert result['state']['status'] == 'succeeded'
    with sqlite3.connect(target / 'run.sqlite') as db:
        assert db.execute('SELECT count(*) FROM node_observations').fetchone()[0] == 0
        assert db.execute("SELECT count(*) FROM runtime_commits WHERE status='acked'").fetchone()[0] > 0
    assert not hasattr(RunJournal, 'reserve_nodes')
    assert not hasattr(RunJournal, 'observe_nodes')


def test_new_attempt_preserves_original_historical_node_rows(tmp_path):
    _, target, journal = control_fixture(tmp_path)
    # An old row is an immutable historical read fixture, never a new writer API.
    raw = '{"sequence":1,"state":"succeeded"}'
    with journal._transaction() as db:
        db.execute('INSERT INTO node_observations VALUES (1,?,?,?,?,?,?)',
                   ('old-action', 'old-node', 0, 1, 1, raw))
    journal.transition({'prepared'}, 'failed', execution_stopped=True, cleanup='complete')
    state = journal.execution_status()
    journal.begin_attempt(expected_attempt=1, expected_revision=state['revision'], actions=['new-action'])
    with sqlite3.connect(target / 'run.sqlite') as db:
        assert db.execute('SELECT attempt,document FROM node_observations').fetchall() == [(1, raw)]
        assert db.execute('SELECT attempt,action_id FROM forge_action_reservations').fetchall() == [(2, 'new-action')]


def test_resume_reserves_current_facts_beside_immutable_history(tmp_path):
    from demiflow.errors import ExecutionConflict
    _, target, old = control_fixture(tmp_path)
    keys = ['effect-' + str(i) for i in range(7)]
    old.reserve_actions(keys)
    old.action_event(keys[0], 'result', {'original': 'confirmed'})
    old.transition({'prepared'}, 'interrupted', execution_stopped=True, cleanup='complete')
    state = old.execution_status()
    control = RunJournal(target)
    # Eight full current reservations plus the retained historical result
    # exceed the same 16 MiB budget; refusal must also roll back the attempt.
    with pytest.raises(ValueError, match='reservation exceeds budget'):
        control.begin_attempt(expected_attempt=1, expected_revision=state['revision'], actions=keys + ['extra'])
    assert control.execution_status()['attempt'] == 1
    control.begin_attempt(expected_attempt=1, expected_revision=state['revision'], actions=keys)
    with pytest.raises(ExecutionConflict, match='Stale execution attempt'):
        old.action_event(keys[1], 'result', {'late': True})
    with sqlite3.connect(target / 'run.sqlite') as db:
        facts = db.execute('SELECT attempt,action_id,kind,document FROM action_events').fetchall()
        assert [(a, key, kind, json.loads(raw)) for a, key, kind, raw in facts] == [
            (1, keys[0], 'result', {'original': 'confirmed'})]
        assert db.execute('SELECT count(*) FROM forge_action_reservations WHERE attempt=2').fetchone()[0] == 7
