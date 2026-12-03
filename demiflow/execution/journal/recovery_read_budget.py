"""Preflight original SQL JSON without bringing unadmitted TEXT into Python."""
from contextlib import contextmanager
import math
import sqlite3
import time

from demiflow.execution.contracts.dataflow import Bounds
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import admit_workspace


def check_deadline(deadline):
    if deadline is not None:
        if type(deadline) not in (int, float) or not math.isfinite(deadline):
            raise DataflowError('INVALID_CONTRACT', 'Recovery read needs an absolute finite deadline')
        if time.monotonic() >= deadline:
            raise DataflowError('BUDGET_EXCEEDED', 'Original recovery read deadline exhausted')


@contextmanager
def deadline_scope(db, deadline):
    check_deadline(deadline)
    if deadline is not None:
        db.set_progress_handler(lambda: time.monotonic() >= deadline, 1000)
    try:
        yield
        check_deadline(deadline)
    except sqlite3.OperationalError:
        check_deadline(deadline)
        raise
    finally:
        if deadline is not None:
            db.set_progress_handler(None, 0)


def preflight(db, selections, *, bounds, maximum, max_documents=65):
    """Selections are module-owned SQL returning one nullable JSON column.

    First inspect types/lengths, then count SQL JSON nodes. Only bounded scalar
    aggregates cross into Python. Include raw strings, decoded trees and the
    original digest encoder's simultaneous workspace before fetching any body.
    """
    if type(bounds) is not Bounds:
        raise DataflowError('INVALID_CONTRACT', 'Recovery read requires original Bounds')
    maximum = min(maximum, bounds.max_control_bytes, bounds.max_state_bytes)
    size = count = 0
    for sql, args in selections:
        row = db.execute('SELECT count(*),coalesce(sum(length(CAST(value AS BLOB))),0),'
            "coalesce(sum(typeof(value) NOT IN ('text','null')),0) FROM (" + sql + ')', args).fetchone()
        count += row[0]; size += row[1]
        if row[2]:
            raise DataflowError('CORRUPT_ARTIFACT', 'Original recovery document is not TEXT')
        if count > max_documents or size > maximum:
            raise DataflowError('BUDGET_EXCEEDED', 'Original recovery documents exceed remaining bounds')
    admit_workspace(4096 + size * 8 + count * 512, bounds)
    nodes = 0
    # The bound limits the SQL iterator too; no full tree enters Python.
    node_limit = min(262144, bounds.max_resident_bytes // 512)
    for sql, args in selections:
        valid = db.execute('SELECT coalesce(sum(value IS NOT NULL AND NOT json_valid(value)),0) '
                           'FROM (' + sql + ')', args).fetchone()[0]
        if valid:
            raise DataflowError('CORRUPT_ARTIFACT', 'Original recovery document is invalid JSON')
        nodes += db.execute('SELECT count(*) FROM (SELECT 1 FROM (' + sql + ') AS documents, '
            'json_tree(documents.value) LIMIT ?)', (*args, node_limit + 1)).fetchone()[0]
        if nodes > node_limit:
            raise DataflowError('BUDGET_EXCEEDED', 'Original recovery JSON exceeds remaining node budget')
    admit_workspace(4096 + size * 8 + (count + nodes) * 512, bounds)
    return size
