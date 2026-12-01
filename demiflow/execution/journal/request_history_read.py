"""Bounded read-only access to one original request-history component.

The caller supplies a fixed file/key/attempt position and a closed component
name. SQLite connections and archive selection remain owned by module 15.
Returned text is the original stored value, never rewritten or restored here.
"""
from pathlib import Path
import sqlite3
import time

from .request_history import HistoryPosition


_FIELDS = {'request': 'request_json', 'response': 'response_json', 'error': 'error_json'}


def read_attempt_component(db, position, field, *, max_bytes, memory_admission=None):
    """Read within an existing owner transaction; never expose its connection."""
    if type(position) is not HistoryPosition or field not in _FIELDS:
        raise ValueError('History evidence requires an exact position and component')
    if type(position.attempt) is not int or position.attempt < 1:
        raise ValueError('A call reference attempt must be positive')
    if max_bytes is not None and (type(max_bytes) is not int or not 1 <= max_bytes <= 16 * 1024**2):
        raise ValueError('Invalid call evidence byte budget')
    column = _FIELDS[field]
    archives = db.execute("SELECT 1 FROM sqlite_master WHERE name='recovery_events'").fetchone()
    archived = (db.execute('SELECT 1 FROM recovery_events WHERE request_key=? AND attempt=?',
                          (position.key, position.attempt)).fetchone() if archives else None)
    if archived is not None:
        columns = {r[1] for r in db.execute('PRAGMA table_info(recovery_events)')}
        selected = 'NULL' if field == 'response' and column not in columns else column
        query, parameters = ' FROM recovery_events WHERE request_key=? AND attempt=?', (position.key, position.attempt)
    else:
        current = (db.execute('SELECT COALESCE(MAX(attempt),0)+1 FROM recovery_events '
            'WHERE request_key=?', (position.key,)).fetchone()[0] if archives else 1)
        if current != position.attempt:
            raise KeyError(position.key + '/' + field)
        selected, query, parameters = column, ' FROM calls WHERE request_key=?', (position.key,)
    if max_bytes is not None or memory_admission is not None:
        size = db.execute('SELECT length(CAST(' + selected + ' AS BLOB))' + query, parameters).fetchone()
        if size and size[0] is not None:
            if max_bytes is not None and size[0] > max_bytes:
                raise ValueError('Call evidence exceeds byte budget')
            if memory_admission is not None:
                memory_admission.reserve_raw(size[0])
    row = db.execute('SELECT ' + selected + query, parameters).fetchone()
    if row is None or row[0] is None:
        raise KeyError(position.key + '/' + field)
    return row[0]


def read_history_component(position, field, *, max_bytes=None, resolve_locations=True):
    """Open the original file read-only and return one exact stored component."""
    if type(position) is not HistoryPosition:
        raise ValueError('History evidence requires an exact position')
    from demiflow.execution.storage.artifacts import resolve_local_artifact
    path = Path(position.path)
    path = resolve_local_artifact(path) if resolve_locations else path.absolute()
    db = sqlite3.connect(path.as_uri() + '?mode=ro', uri=True, timeout=5)
    try:
        if max_bytes is not None:
            deadline = time.monotonic() + 5
            db.set_progress_handler(lambda: int(time.monotonic() > deadline), 10000)
            db.execute('PRAGMA cache_size=-2048')
            db.execute('PRAGMA mmap_size=0')
            db.execute('PRAGMA trusted_schema=OFF')
        db.execute('BEGIN')
        return read_attempt_component(db, position, field, max_bytes=max_bytes)
    finally:
        db.close()
