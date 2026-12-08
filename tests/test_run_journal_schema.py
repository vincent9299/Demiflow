"""One durable schema transaction preserves old facts and failed migrations."""
from concurrent.futures import ThreadPoolExecutor
import sqlite3
from threading import Barrier

import pytest

from demiflow.errors import ExecutionConflict
from demiflow.execution.journal.run_journal import RunJournal


@pytest.mark.parametrize('historical', [False, True])
def test_failed_initialization_rolls_back_schema_and_original_history(tmp_path, historical):
    class Interrupted(sqlite3.Connection):
        fail = True
        def execute(self, sql, *args):
            if self.fail and sql.lstrip().startswith('CREATE TRIGGER IF NOT EXISTS runtime_artifact_added'):
                raise OSError('late schema interruption')
            return super().execute(sql, *args)
    with sqlite3.connect(tmp_path / 'run.sqlite', factory=Interrupted) as db:
        if historical:
            db.executescript('''
                CREATE TABLE runtime_artifacts(path TEXT PRIMARY KEY, commit_id TEXT, protected INTEGER, bytes INTEGER);
                INSERT INTO runtime_artifacts VALUES('original', 'receipt', 1, 53);
            ''')
        schema = db.execute('SELECT type,name,tbl_name,sql FROM sqlite_master ORDER BY name').fetchall()
        with pytest.raises(OSError, match='late schema interruption'):
            RunJournal._initialize_connection(db)
        assert not db.in_transaction
        assert db.execute('SELECT type,name,tbl_name,sql FROM sqlite_master ORDER BY name').fetchall() == schema
        if historical:
            assert db.execute('SELECT * FROM runtime_artifacts').fetchall() == [('original', 'receipt', 1, 53)]
        db.fail = False
        transactions, unprotected = [], []
        def trace(sql):
            verb = sql.lstrip().split()[0]
            if verb in ('BEGIN', 'COMMIT', 'ROLLBACK'):
                transactions.append(verb)
            if verb in ('CREATE', 'ALTER', 'DROP') and not db.in_transaction:
                unprotected.append(sql)
        db.set_trace_callback(trace)
        RunJournal._initialize_connection(db)
        db.set_trace_callback(None)
        assert transactions == ['BEGIN', 'COMMIT'] and not unprotected
        assert db.execute('PRAGMA synchronous').fetchone() == (2,)
        assert db.execute('PRAGMA integrity_check').fetchone() == ('ok',)
        assert bool(db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_worker_bindings'").fetchone()) != historical
        assert db.execute('SELECT items,bytes FROM runtime_storage').fetchone() == ((1, 53) if historical else (0, 0))
        if historical:
            assert db.execute('SELECT path,commit_id,protected,bytes,reference_commit_id FROM runtime_artifacts').fetchall() == [
                ('original', 'receipt', 1, 53, None)]
    db.close()


def test_initialization_cannot_commit_its_callers_unfinished_transaction(tmp_path):
    db = sqlite3.connect(tmp_path / 'run.sqlite')
    db.execute('BEGIN IMMEDIATE')
    db.execute('CREATE TABLE original_uncommitted(value TEXT)')
    with pytest.raises(ExecutionConflict, match='another transaction'):
        RunJournal._initialize_connection(db)
    assert db.in_transaction
    db.rollback()
    assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='original_uncommitted'").fetchone()
    db.close()


def test_concurrent_initializers_observe_only_one_original_birth(tmp_path):
    ready = Barrier(2)
    def initialize():
        db = sqlite3.connect(tmp_path / 'run.sqlite', timeout=5)
        try:
            ready.wait(3)
            RunJournal._initialize_connection(db)
            return db.execute('PRAGMA integrity_check').fetchone()
        finally:
            db.close()
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(initialize) for _ in range(2)]
        assert [future.result(5) for future in futures] == [('ok',), ('ok',)]
