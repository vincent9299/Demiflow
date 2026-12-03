"""One bounded auxiliary material index under the original run file owner.

The original RunJournal owns its fixed path/reservation. This is neither a paid
request ledger nor a scheduler. Actual connections and file leases are borrowed
only for an original authenticated operation and closed before returning.
"""
from contextlib import contextmanager
import fcntl
import os
import sqlite3
import stat

from demiflow.execution.contracts.dataflow_errors import DataflowError

INDEX_NAME = 'state/optional-materials.sqlite'


@contextmanager
def optional_index(journal, fence, store, *, capacity, write, memory=None):
    """Borrow existing run FD/storage admission; never hold control SQL over I/O."""
    from .objects import _no_symlink
    from .private_journals import inspect_private_journal
    path = journal.directory / INDEX_NAME
    _no_symlink(path)
    if not write and not path.exists():
        with journal._execution_read(fence):
            pass
        yield None
        return
    if memory is not None:
        # One 64 KiB SQLite cache, bounded page/cursor/connection shells and the
        # pre-existing native lease; its bodies are admitted separately below.
        memory.reserve_raw(32768)
    if write:
        capacity = journal.bind_optional_material_index(fence, capacity)
    else:
        with journal._execution_read(fence) as original:
            row = original.execute('SELECT bytes FROM runtime_artifacts WHERE path=? AND protected=1',
                                   (INDEX_NAME,)).fetchone()
            if row is None:
                raise DataflowError('FENCED', 'Optional material index has no original file owner')
            capacity = row[0]
    lease = store.native_owner_lease()
    try:
        # Main fd, SQLite connection, rollback descriptor and metadata probe.
        # The native root lease already reserves its own additional descriptor.
        with store.file_slots(4):
            path.parent.mkdir(parents=True, exist_ok=True)
            descriptor = os.open(path, (os.O_RDWR | os.O_CREAT if write else os.O_RDONLY)
                                 | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC, 0o600)
            try:
                fcntl.flock(descriptor, (fcntl.LOCK_EX if write else fcntl.LOCK_SH) | fcntl.LOCK_NB)
                held = os.fstat(descriptor)
                if not stat.S_ISREG(held.st_mode) or held.st_nlink != 1:
                    raise DataflowError('FENCED', 'Optional material index is not its original regular file')
                inspect_private_journal(path, capacity)
                uri = path.as_uri() + ('?mode=rw' if write else '?mode=ro')
                db = sqlite3.connect(uri, uri=True, timeout=.1, cached_statements=8)
                try:
                    db.execute('PRAGMA cache_size=-64')
                    db.execute('PRAGMA temp_store=MEMORY')
                    if write:
                        db.execute('PRAGMA synchronous=FULL')
                        page_size = db.execute('PRAGMA page_size').fetchone()[0]
                        db.execute('PRAGMA max_page_count=' + str((capacity - 65536) // (4 * page_size)))
                        db.execute('BEGIN IMMEDIATE')
                    else:
                        db.execute('BEGIN')
                    visible = path.lstat()
                    if (visible.st_dev, visible.st_ino) != (held.st_dev, held.st_ino):
                        raise DataflowError('FENCED', 'Optional material index inode changed')
                    with journal._execution_read(fence):
                        pass
                    yield db
                    # No necessary SQL transaction or publication EX is held
                    # during optional disk work. It cannot delay the real ACK.
                    with journal._execution_read(fence):
                        pass
                    if write:
                        db.commit()
                finally:
                    db.close()
            finally:
                os.close(descriptor)
    finally:
        lease.close()
