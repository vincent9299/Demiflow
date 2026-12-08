"""Retirement lookup excludes live history without changing original receipts."""
import sqlite3

import pytest

from demiflow.execution.journal.operator_storage import migrate
from demiflow.execution.journal.run_journal import RunJournal


PAGE = (
    'SELECT reservation_id FROM runtime_dataflow_staging '
    'WHERE operator_action_id=? AND operator_writer_retired=1 '
    'AND (operator_candidate_id IS NOT NULL OR operator_delivery_id IS NOT NULL '
    'OR operator_restore_id IS NOT NULL) AND reservation_id>? '
    'ORDER BY reservation_id LIMIT ?'
)


def _history(db, live=8192):
    # SQL-only schema/load fixtures; these rows confer no execution or GC
    # authority. Real custody, deletion and recovery use the storage tests.
    rows = [(f'{i:064x}', 'store', 1, i + 1, 4096,
             'action' if i % 2 else 'other', 'candidate', None, None, 0)
            for i in range(live)]
    rows.extend((f'{live+i:064x}', 'store', 1, live+i+1, 4096, 'action',
                 'candidate' if i % 3 == 0 else None,
                 'delivery' if i % 3 == 1 else None,
                 'restore' if i % 3 == 2 else None, 1) for i in range(129))
    db.executemany('INSERT INTO runtime_dataflow_staging '
        '(reservation_id,store_id,device,inode,initial_bytes,operator_action_id,'
        'operator_candidate_id,operator_delivery_id,operator_restore_id,operator_writer_retired) '
        'VALUES (?,?,?,?,?,?,?,?,?,?)', rows)


def _old_indexes(db):
    db.execute('DROP INDEX operator_retired_writer')
    for name, purpose in [('operator_transport_retired', 'operator_delivery_id'),
                          ('operator_retired_staging', 'operator_candidate_id')]:
        db.execute('CREATE INDEX ' + name + ' ON runtime_dataflow_staging '
            '(operator_action_id,operator_writer_retired,reservation_id) WHERE ' + purpose + ' IS NOT NULL')


@pytest.mark.parametrize('limit', [1, 32, 64])
def test_retired_page_does_not_scan_live_history_and_includes_every_purpose(limit):
    with sqlite3.connect(':memory:') as db:
        RunJournal._initialize_connection(db)
        _history(db)
        expected = db.execute(PAGE.replace('staging WHERE', 'staging NOT INDEXED WHERE'),
                              ('action', '', 129)).fetchall()
        actual, after = [], ''
        while True:
            steps = []
            db.set_progress_handler(lambda: steps.append(1), 100)
            try:
                page = db.execute(PAGE, ('action', after, limit)).fetchall()
            finally:
                db.set_progress_handler(None, 0)
            assert len(steps) < 12  # Also bounds the final empty scan.
            actual.extend(page)
            if not page:
                break
            after = page[-1][0]
        assert actual == expected and len(actual) == 129
        assert db.execute('SELECT count(*) FROM runtime_dataflow_staging '
                          'WHERE operator_writer_retired=0').fetchone() == (8192,)


def test_old_index_reopen_preserves_rows_and_repeated_initialization(tmp_path):
    path = tmp_path / 'run.sqlite'
    with sqlite3.connect(path) as db:
        RunJournal._initialize_connection(db)
        _history(db, live=64)
        _old_indexes(db)
        before = db.execute('SELECT * FROM runtime_dataflow_staging ORDER BY reservation_id').fetchall()
    for _ in range(2):
        with sqlite3.connect(path) as db:
            RunJournal._initialize_connection(db)
            assert db.execute('SELECT * FROM runtime_dataflow_staging ORDER BY reservation_id').fetchall() == before
            assert not db.execute("SELECT 1 FROM sqlite_master WHERE name IN "
                "('operator_transport_retired','operator_retired_staging')").fetchone()
            plan = db.execute('EXPLAIN QUERY PLAN ' + PAGE, ('action', '', 32)).fetchall()
            assert any('operator_retired_writer' in row[3] for row in plan)
            assert db.execute('PRAGMA integrity_check').fetchone() == ('ok',)


def test_failed_migration_rolls_back_indexes_and_keeps_every_receipt(tmp_path):
    with sqlite3.connect(tmp_path / 'run.sqlite') as db:
        RunJournal._initialize_connection(db)
        _history(db, live=64)
        _old_indexes(db)
        db.commit()
        before = db.execute('SELECT * FROM runtime_dataflow_staging ORDER BY reservation_id').fetchall()
        db.execute('BEGIN IMMEDIATE')
        migrate(db)
        db.rollback()  # Failure of the original enclosing schema transaction.
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='operator_retired_writer'").fetchone()
        assert db.execute("SELECT count(*) FROM sqlite_master WHERE name IN "
            "('operator_transport_retired','operator_retired_staging')").fetchone() == (2,)
        assert db.execute('SELECT * FROM runtime_dataflow_staging ORDER BY reservation_id').fetchall() == before
