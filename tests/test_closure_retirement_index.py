"""The shared ordered retirement index preserves original custody and receipts."""
import sqlite3

from demiflow.execution.journal.run_journal import RunJournal
from test_module_15_typed_closures import stored, record_leaf, hold, release


def test_reopening_old_prefix_index_preserves_every_original_closure_row(tmp_path):
    with stored(tmp_path) as (journal, store, bounds):
        root = record_leaf(store, 'original result')
        hold(journal, root, bounds, 'producer')
        hold(journal, root, bounds, 'consumer')
        release(journal, root, 'producer')
        with journal.execution_guard('fence') as db:
            # Exact previous physical schema. No closure/state/owner changes.
            db.execute('CREATE INDEX artifact_closure_retirement '
                       'ON runtime_artifact_closures(status,closure_state)')
            db.execute('DROP INDEX operator_closed_closure_page')
            before = {table: db.execute('SELECT * FROM ' + table + ' ORDER BY 1').fetchall()
                for table in ('runtime_artifact_closures', 'runtime_artifact_closure_members',
                              'runtime_artifact_closure_dependencies', 'artifact_owner')}
        with sqlite3.connect(journal.path) as db:
            RunJournal._initialize_connection(db)
            for table, rows in before.items():
                assert db.execute('SELECT * FROM ' + table + ' ORDER BY 1').fetchall() == rows
            assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='artifact_closure_retirement'").fetchone()
            assert [row[2] for row in db.execute('PRAGMA index_info(operator_closed_closure_page)')] == [
                'status', 'closure_state', 'operation_id']
            plan = db.execute("EXPLAIN QUERY PLAN SELECT operation_id FROM runtime_artifact_closures "
                "WHERE status='released' AND closure_state='retired' AND operation_id>? "
                "ORDER BY operation_id LIMIT 32", ('',)).fetchall()
            assert any('COVERING INDEX operator_closed_closure_page' in row[3] for row in plan)
            assert db.execute('PRAGMA integrity_check').fetchone() == ('ok',)
        assert journal.artifact_owners(root, limit=8)[0]
        release(journal, root, 'consumer')
        assert journal.artifact_owners(root, limit=8)[0] == ()


def test_failed_index_migration_keeps_the_old_schema_and_custody(tmp_path):
    from demiflow.execution.journal.artifact_closures import migrate
    with stored(tmp_path) as (journal, store, bounds):
        root = record_leaf(store, 'retained result')
        hold(journal, root, bounds, 'reader')
        with journal.execution_guard('fence') as db:
            db.execute('CREATE INDEX artifact_closure_retirement '
                       'ON runtime_artifact_closures(status,closure_state)')
            db.execute('DROP INDEX operator_closed_closure_page')
        with sqlite3.connect(journal.path) as db:
            db.execute('BEGIN IMMEDIATE')
            migrate(db)
            db.rollback()  # A failed enclosing initialization must roll back DDL.
            assert db.execute("SELECT 1 FROM sqlite_master WHERE name='artifact_closure_retirement'").fetchone()
            assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='operator_closed_closure_page'").fetchone()
        assert journal.artifact_owners(root, limit=8)[0]
        release(journal, root, 'reader')
        assert journal.artifact_owners(root, limit=8)[0] == ()


def test_draining_empty_queue_does_not_scan_retired_history(tmp_path):
    from demiflow.execution.journal.artifact_closures import drain
    with stored(tmp_path) as (journal, store, bounds), journal.connection_scope():
        root = record_leaf(store, 'retired result')
        hold(journal, root, bounds, 'reader')
        release(journal, root, 'reader')
        with journal.execution_guard('fence') as db:
            # Old fully retired descriptors are a valid empty-queue workload.
            # Extend only that already retired shape; no live owner is invented.
            names = [row[1] for row in db.execute('PRAGMA table_info(runtime_artifact_closures)')]
            columns = ','.join(names)
            selection = ','.join('?' if name in ('operation_id', 'owner', 'release_operation_id') else name for name in names)
            db.executemany('INSERT INTO runtime_artifact_closures(' + columns + ') SELECT '
                + selection + ' FROM runtime_artifact_closures WHERE owner=? LIMIT 1',
                [(f'{index:064x}', 'retired-' + str(index), f'{index + 65536:064x}', 'reader')
                 for index in range(4096)])
        with journal._connection(write=True) as db:
            steps = []
            def budget():
                steps.append(1)
                return len(steps) >= 20  # 2,000 VM steps, independent of wall time.
            db.set_progress_handler(budget, 100)
            try:
                drain(journal, fence='fence')
            finally:
                db.set_progress_handler(None, 0)
            assert len(steps) < 20
            assert db.execute('SELECT count(*) FROM runtime_artifact_closures').fetchone() == (4097,)
