"""Graph write history is one original ACK view, even before host registration."""
import json

import lance
import pyarrow as pa

from demiflow.execution.journal.run_journal import RunJournal
from demiflow.forge.runs import manager as runs
from test_workbench_native_submission import root, native_flow, execute


def test_unregistered_native_result_projects_readonly_and_keeps_original_version(root, monkeypatch):
    prepared = native_flow(root)
    completed = execute(root, prepared)
    identity = prepared['run_id']
    journal = RunJournal(runs.directory(root, identity), attempt=1)
    # Host registration is a projection of existing ACKs. Recreate its valid
    # pre-registration boundary while retaining every original native fact.
    with journal._transaction() as db:
        original = db.execute("SELECT action_id,document FROM action_events WHERE attempt=1 AND kind='result'").fetchall()
        assert len(original) == 2
        assert db.execute("DELETE FROM action_events WHERE attempt=1 AND kind='result'").rowcount == 2
    def facts():
        with journal._connection() as db:
            return (db.execute('SELECT * FROM action_events ORDER BY sequence').fetchall(),
                    db.execute('SELECT * FROM runtime_commits ORDER BY commit_id').fetchall(),
                    db.execute('SELECT * FROM runtime_commit_scopes ORDER BY scope_id').fetchall())
    before = facts()
    for output in completed['outputs']:
        lance.write_dataset(pa.Table.from_pylist([{'x': 99}], schema=pa.schema([('x', pa.int64())])),
                            output['uri'], mode='append')
    def forbidden(*args, **kwargs):
        raise AssertionError('A history read attempted to persist an action event')
    with monkeypatch.context() as patch:
        patch.setattr(RunJournal, 'action_event', forbidden)
        observed = runs.show(root, identity, attempt=1)
        assert observed == completed
        for output in observed['outputs']:
            assert observed['actions'][output['action_id']]['result'] == output['result']
            assert output['result']['ref']['lance_version'] < lance.dataset(output['uri']).version
    assert facts() == before
    assert runs.register_results(root, identity, attempt=1) == []
    assert runs.show(root, identity, attempt=1) == observed
    with journal._connection() as db:
        registered = db.execute("SELECT action_id,document FROM action_events WHERE attempt=1 AND kind='result'").fetchall()
    assert {key: json.loads(raw) for key, raw in registered} == {key: json.loads(raw) for key, raw in original}
