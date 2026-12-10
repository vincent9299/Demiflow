"""Bounded optional documents in the original run's auxiliary material index.

This primitive knows opaque namespaces and exact bytes, never model types,
request budgets, retries or checkpoint semantics. It creates no connection owner
or executor: every operation uses its existing RunJournal fence and original file owner.
"""
import sqlite3
import errno

from demiflow.execution.contracts.errors import ExecutionBudgetExceeded
from demiflow.execution.contracts.dataflow_errors import DataflowError


def _ordinary_storage_failure(error):
    if isinstance(error, ExecutionBudgetExceeded):
        return True
    if isinstance(error, DataflowError):
        return error.code == 'BUDGET_EXCEEDED'
    if isinstance(error, PermissionError):
        return False
    if isinstance(error, OSError):
        return error.errno in (errno.ENOENT, errno.ENOSPC, errno.EDQUOT, errno.EIO, errno.EBUSY, errno.EAGAIN)
    code = getattr(error, 'sqlite_errorcode', None)
    return isinstance(error, sqlite3.OperationalError) and code is not None and code & 255 in (
        sqlite3.SQLITE_FULL, sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED, sqlite3.SQLITE_IOERR)


def read_record(connection, declaration, key, *, memory=None):
    """Read only a complete original bounded document; absence is a miss."""
    try:
        with connection(write=False) as db:
            if db is None or not db.execute("SELECT 1 FROM sqlite_master WHERE name='materials'").fetchone():
                return None
            slot = declaration.declaration_id + ':' + key
            row = db.execute('SELECT length(CAST(input_json AS BLOB)),length(CAST(value_json AS BLOB)),complete, '
                             'typeof(input_json),typeof(value_json) '
                             'FROM materials WHERE material_key=?', (slot,)).fetchone()
            if row is None:
                return None
            if row[3:] != ('text', 'text') or type(row[2]) is not int or row[2] not in (0, 1):
                raise DataflowError('INVALID_CONTRACT', 'Optional record has invalid original storage fields')
            if not row[2]:
                return None
            if row[0] + row[1] > declaration.max_record_bytes:
                return None
            if memory is not None:
                memory.reserve_raw(row[0] + row[1])
            return db.execute('SELECT input_json,value_json FROM materials WHERE material_key=?', (slot,)).fetchone()
    except (sqlite3.OperationalError, OSError, ExecutionBudgetExceeded, DataflowError) as error:
        if _ordinary_storage_failure(error):
            return None
        raise


def store_record(connection, declaration, key, request, value, *, failed):
    """Offer one immutable record in a short original-owner transaction.

    Existing historical records are never overwritten. Both the total record
    count and UTF-8 payload bytes are checked using a bounded primary-key range;
    a full store or ordinary SQLite availability failure drops this offer.
    """
    if type(request) is not str or type(value) is not str or type(failed) is not bool:
        raise ValueError('Stored documents require exact text and a boolean kind')
    if len(request) + len(value) > declaration.max_record_bytes:
        return False
    size = len(request.encode('utf-8')) + len(value.encode('utf-8'))
    if size > declaration.max_record_bytes:
        return False
    try:
        with connection(write=True) as db:
            db.execute('CREATE TABLE IF NOT EXISTS materials (material_key TEXT PRIMARY KEY,input_json TEXT NOT NULL,'
                       'value_json TEXT NOT NULL,complete INTEGER NOT NULL)')
            prefix = declaration.declaration_id
            slot = prefix + ':' + key
            existing = db.execute('SELECT input_json=? AND value_json=? AND complete=? '
                                  'FROM materials WHERE material_key=?',
                                  (request, value, int(not failed), slot)).fetchone()
            if existing is not None:
                return existing[0] == 1
            count, retained = 0, 0
            for row in db.execute('SELECT length(CAST(input_json AS BLOB)) + '
                    'length(CAST(value_json AS BLOB)) '
                    'FROM materials WHERE material_key>=? AND material_key<? ORDER BY material_key LIMIT ?',
                    (prefix + ':', prefix + ';', declaration.max_records + 1)):
                count += 1
                retained += row[0]
                if count >= declaration.max_records or retained + size > declaration.storage_bytes:
                    return False
            if retained + size > declaration.storage_bytes:
                return False
            db.execute('INSERT INTO materials(material_key,input_json,value_json,complete) VALUES(?,?,?,?)',
                       (slot, request, value, int(not failed)))
            return True
    except (sqlite3.OperationalError, OSError, ExecutionBudgetExceeded, DataflowError) as error:
        if _ordinary_storage_failure(error):
            return False
        raise
