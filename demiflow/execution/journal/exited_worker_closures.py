"""Retire whole-work producer holds using their original physical exit proof."""
import math
import time

from demiflow.execution.contracts.dataflow import Bounds
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identifier


def cleanup(journal, fence, action_id, *, bounds, deadline, holder=None):
    """Drop only exited producers' holds; ACK and receiver custody survive.

    Chunk scopes retain their separate settlement protocol. Incomplete whole
    closures use the same bounded retirement as incomplete chunk producers;
    neither their partial registration nor physical exit becomes a completion
    or save receipt. Objects remain charged until their real storage owner GC.
    """
    from .chunk_custody import _cleanup, _release_exited_closures
    from .artifact_closures import drain
    identifier(action_id)
    if holder is not None:
        if type(holder) is not tuple or len(holder) != 2:
            raise DataflowError('INVALID_CONTRACT', 'Worker cleanup requires one original physical birth')
        for value in holder:
            identifier(value)
    if (type(bounds) is not Bounds or type(deadline) not in (int, float)
            or not math.isfinite(deadline)):
        raise DataflowError('INVALID_CONTRACT', 'Worker closure cleanup requires original bounds and deadline')
    maximum = min(16384, journal.recovery_identity()['limits']['max_artifacts'])
    for _ in range(maximum + 1):
        if time.monotonic() >= deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'Worker closure cleanup exceeded its original deadline')
        with journal.execution_guard(fence) as db:
            where = ("c.allocation_scope_id IS NULL AND c.worker_origin IS NOT NULL "
                     "AND c.status!='released' AND json_extract(b.document,'$.action_id')=?")
            parameters = (action_id,)
            if holder is not None:
                where += " AND json_extract(c.worker_origin,'$[0]')=? AND json_extract(c.worker_origin,'$[1]')=?"
                parameters += holder
            joined = (' FROM runtime_artifact_closures c JOIN runtime_worker_bindings b '
                      "ON b.allocation_id=json_extract(c.worker_origin,'$[0]') WHERE " + where)
            size = db.execute('SELECT length(CAST(c.worker_origin AS BLOB))' + joined
                              + ' ORDER BY c.operation_id LIMIT 1', parameters).fetchone()
            if size is None:
                break
            if size[0] > bounds.max_control_bytes:
                raise DataflowError('BUDGET_EXCEEDED', 'Original worker closure identity exceeds its control bound')
            origin, pending, role = db.execute('SELECT c.worker_origin,c.pending_commit_id,c.recovery_role'
                + joined + ' ORDER BY c.operation_id LIMIT 1', parameters).fetchone()
            if pending is not None or role is not None:
                raise DataflowError('FENCED', 'Worker producer cannot own driver recovery roles')
            if db.execute('SELECT 1 FROM runtime_artifact_closures WHERE worker_origin=? '
                    'AND allocation_scope_id IS NULL AND (pending_commit_id IS NOT NULL '
                    'OR recovery_role IS NOT NULL) LIMIT 1', (origin,)).fetchone():
                raise DataflowError('FENCED', 'Worker producer cannot own driver recovery roles')
            if not _cleanup(journal, db, origin, require_closed_scope=holder is None):
                raise DataflowError('CAPACITY_PENDING', 'Worker closure still lacks its original physical exit')
            if db.execute('SELECT 1 FROM runtime_dataflow_staging s WHERE s.worker_origin=? '
                    'AND NOT EXISTS (SELECT 1 FROM runtime_dataflow_settlements d '
                    'WHERE d.reservation_id=s.reservation_id) LIMIT 1', (origin,)).fetchone():
                raise DataflowError('CAPACITY_PENDING', 'Exited worker still owns unsettled staging')
        _release_exited_closures(journal, fence, None, origin, deadline=deadline,
                                require_closed_scope=holder is None)
    else:
        raise DataflowError('BUDGET_EXCEEDED', 'Worker closure cleanup exceeds original artifact count')
    drain(journal, fence=fence, deadline=deadline)
