"""Original producer history survives a native, atomic schema migration."""
import sqlite3
import pytest

from demiflow.execution.journal.chunk_scopes import migrate


@pytest.mark.parametrize('interrupt', [False, True])
def test_original_producer_migration_preserves_receipts_and_rollback(interrupt):
    db = sqlite3.connect(':memory:')
    db.executescript('''
        CREATE TABLE runtime_artifact_closures(operation_id TEXT PRIMARY KEY);
        CREATE TABLE runtime_dataflow_staging(reservation_id TEXT PRIMARY KEY);
        CREATE TABLE runtime_dataflow_gc(status TEXT);
        CREATE TABLE runtime_artifact_scope_producers(
            scope_id TEXT,stage_id TEXT,worker_origin TEXT,owner TEXT,status TEXT,transfer_operation_id TEXT,
            PRIMARY KEY(scope_id,stage_id));
        INSERT INTO runtime_artifact_scope_producers VALUES('scope','source','original-birth','owner','retired','receipt');
        INSERT INTO runtime_artifact_scope_producers VALUES('scope','future',NULL,NULL,'unassigned',NULL);
    ''')
    previous = db.execute('SELECT * FROM runtime_artifact_scope_producers ORDER BY stage_id').fetchall()
    class Interrupted:
        @property
        def in_transaction(self):
            return db.in_transaction
        def execute(self, sql, *args):
            if sql.startswith('DROP TABLE runtime_artifact_scope_producers'):
                raise RuntimeError('transaction interrupted after copy')
            return db.execute(sql, *args)
        def executescript(self, sql):
            return db.executescript(sql)
    if interrupt:
        with pytest.raises(RuntimeError, match='interrupted'):
            migrate(Interrupted())
        assert db.execute('SELECT * FROM runtime_artifact_scope_producers ORDER BY stage_id').fetchall() == previous
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='artifact_scope_producers_migration'").fetchone()
    migrate(db)
    assert db.execute('SELECT scope_id,stage_id,worker_origin,owner,status,transfer_operation_id '
                      'FROM runtime_artifact_scope_producers ORDER BY stage_id').fetchall() == previous
    assert db.execute('SELECT birth_index,resume_commit_id,resume_revision '
                      'FROM runtime_artifact_scope_producers').fetchall() == [(0, None, None), (0, None, None)]
    db.execute("INSERT INTO runtime_artifact_scope_producers VALUES ('scope','source','new-birth','new-owner','live',NULL,1,'ACK',2)")
    with pytest.raises(sqlite3.IntegrityError):
        db.execute("INSERT INTO runtime_artifact_scope_producers VALUES ('scope','source','parallel','other','live',NULL,2,'ACK',2)")
    assert db.execute("SELECT worker_origin,transfer_operation_id FROM runtime_artifact_scope_producers "
                      "WHERE stage_id='source' AND birth_index=0").fetchone() == ('original-birth', 'receipt')
    db.close()
