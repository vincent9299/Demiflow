"""Current control counts and bounded, immutable historical node observations."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import json
import sqlite3

import pytest

from demiflow.execution.journal.run_journal import RunJournal, OBSERVATION_COUNT, OBSERVATION_BYTES
from demiflow.execution.journal.run_reader import read_run, RunReadError


def historical(journal, rows):
    """Seed original stored records; this is not a replacement production writer."""
    with sqlite3.connect(journal.path) as db:
        db.executemany('INSERT OR REPLACE INTO node_observations VALUES (?,?,?,?,?,?,?)',
            [(1, action, node, occurrence, value['sequence'],
              int(value['state'] in {'succeeded', 'failed', 'incomplete', 'reused'}),
              json.dumps(value)) for action, node, occurrence, value in rows])


def read_history(journal):
    with read_run(journal.directory) as reader:
        reader.observation_revision(1)  # Validates the complete bounded identity set.
        return list(reader.observation_rows(1, limit=OBSERVATION_COUNT + 1))


def test_reservation_precedes_execution_and_terminal_wins(tmp_path):
    journal = RunJournal(tmp_path)
    journal.initialize({'format': 'test'}, attempts=True)
    # The historical terminal winner remains readable. New execution cannot
    # reserve or overwrite these old report rows at any later sequence.
    historical(journal, [('action', 'node', 0,
        dict(sequence=3, state='succeeded', rows_output=5))])
    before = journal.path.read_bytes()
    row, = read_history(journal)
    assert (row['state'], row['rows_output'], row['sequence']) == ('succeeded', 5, 3)
    row.update(sequence=10, state='running', rows_output=99)
    assert read_history(journal)[0]['rows_output'] == 5
    assert not hasattr(journal, 'reserve_nodes') and not hasattr(journal, 'observe_nodes')
    assert journal.path.read_bytes() == before


def test_invalid_identity_rolls_back_entire_batch(tmp_path):
    journal = RunJournal(tmp_path)
    journal.initialize({}, attempts=True)
    historical(journal, [('action', 'node', 0, dict(sequence=1, state='running', rows_output=3))])
    # Read-only history validates original identities and fields; no partial
    # result is returned and no corrupt row is rewritten during inspection.
    invalid = [('', dict(sequence=1, state='running'))]
    invalid += [('unknown', dict(sequence=1, state='running', **details)) for details in
                ({'rows_output': -1}, {'elapsed_s': float('nan')},
                 {'detail': 'x' * 1025}, {'raw_row': {}})]
    for node, document in invalid:
        historical(journal, [('action', node, 0, document)])
        before = journal.path.read_bytes()
        with pytest.raises(ValueError):
            read_history(journal)
        assert journal.path.read_bytes() == before
        with sqlite3.connect(journal.path) as db:
            db.execute('DELETE FROM node_observations WHERE node_id=?', (node,))
    assert read_history(journal)[0]['rows_output'] == 3


def test_reservation_uses_count_and_total_byte_intersection(tmp_path):
    journal = RunJournal(tmp_path)
    journal.initialize({}, attempts=True)
    historical(journal, [('action', str(i), 0, dict(sequence=0, state='pending'))
                         for i in range(OBSERVATION_COUNT)])
    before = journal.path.read_bytes()
    assert len(read_history(journal)) == OBSERVATION_COUNT
    assert journal.path.read_bytes() == before
    historical(journal, [('action', 'extra', 0, dict(sequence=0, state='pending'))])
    before = journal.path.read_bytes()
    with pytest.raises(RunReadError, match='count.*budget'):
        read_history(journal)
    with pytest.raises(ValueError, match='budget'):
        journal.execution_view()
    assert journal.path.read_bytes() == before
    with sqlite3.connect(journal.path) as db:
        db.execute("DELETE FROM node_observations WHERE node_id='extra'")
        db.execute('UPDATE node_observations SET document=?',
                   (json.dumps(dict(sequence=0, state='pending', detail='x' * OBSERVATION_BYTES)),))
    before = journal.path.read_bytes()
    with pytest.raises(RunReadError, match='record budget'):
        read_history(journal)
    with pytest.raises(ValueError, match='budget'):
        journal.execution_view()
    assert journal.path.read_bytes() == before


def test_historical_read_does_not_create_observation_table(tmp_path):
    journal = RunJournal(tmp_path)
    journal.initialize({})
    with sqlite3.connect(journal.path) as db:
        db.execute('DROP TABLE node_observations')
    before = journal.path.read_bytes()
    assert journal.execution_view()['observations'] == []
    assert journal.path.read_bytes() == before


def test_worker_metrics_match_real_expansion_and_filter(tmp_path, monkeypatch):
    from demiflow import data
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.action_driver.dataflow import DataflowExecution

    finished = []
    accept = DataflowExecution._handle_event

    def observe(execution, event):
        result = accept(execution, event)
        if event.kind == 'progress':
            occurrence = event.payload['occurrence_id']
            metrics = event.payload['metrics']
            node = next(node for node in execution._graph.nodes if node.occurrence_id == occurrence)
            finished.append((node.kernel.kind, metrics['rows_input'], metrics['rows_output']))
        return result

    monkeypatch.setattr(DataflowExecution, '_handle_event', observe)
    with RunContext.start(tmp_path/'run'), _local_execution(workers=1, partitions=1):
        flow = (data.range(4).map(lambda row: {'x': row['id'] + 1})
                .filter(lambda row: row['x'] % 2 == 0)
                .flat_map(lambda row: [row, {'x': row['x'] + 10}]))
        result = flow.take_all(max_rows=1_000_000, max_bytes=1024**3)
        assert finished and all(value[1] is None for value in finished)
        finished.clear()
        drained = []
        receipt = flow.run(on_drain=drained.append)
        assert receipt.committed_output_rows == 4 and len(drained) == 1
    assert result == [{'x': 2}, {'x': 12}, {'x': 4}, {'x': 14}]
    assert ('MapOp', 4, 4) in finished
    assert ('FilterOp', 4, 2) in finished
    assert ('FlatMapOp', 2, 4) in finished
