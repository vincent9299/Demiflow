"""Retire obsolete local-save receipts in the original run database.

Deletion requires positive writer retirement, released closures and settled
physical charges. Current heads/outputs and unresolved physical intents stay
authoritative. This does not prune original action publications or old cuts.
"""
import math
import time

from ..contracts.dataflow_errors import DataflowError


def compact(ledger, *, deadline, limit=32):
    """Remove one bounded page of provably obsolete receipts, without refunds.

    The per-unit issued counter fences retired candidates. At least one
    original staging attribution remains while any closure for its candidate
    still exists, including a released descriptor borrowed by another root.
    A deduplicated kernel attribution remains until the actual body is gone.
    """
    if (type(limit) is not int or not 1 <= limit <= 64
            or type(deadline) not in (float, int) or not math.isfinite(deadline)):
        raise DataflowError('INVALID_CONTRACT', 'Operator compaction needs its finite original page')
    result = dict(closures=0, staging=0, gc=0)
    if time.monotonic() >= deadline:
        return result
    with ledger.journal.execution_guard(ledger.fence) as db:
        ledger._check(db)
        if db.execute('SELECT recovery_owner FROM runtime_operator_checkpoint_plans WHERE action_id=?',
                      (ledger.action_id,)).fetchone()[0] is not None:
            return result
        page = db.execute("SELECT operation_id FROM runtime_artifact_closures "
            "WHERE status='released' AND closure_state='retired' AND operation_id>? "
            "ORDER BY operation_id LIMIT ?", (getattr(ledger, '_compact_closure_after', ''), limit)).fetchall()
        ledger._compact_closure_after = page[-1][0] if len(page) == limit else ''
        for operation, in page:
            if time.monotonic() >= deadline:
                return result
            eligible = db.execute(
                "SELECT 1 FROM runtime_artifact_closures c "
                "WHERE c.operation_id=? AND c.status='released' AND c.closure_state='retired' "
                "AND c.pending_commit_id IS NULL AND c.recovery_role IS NULL "
                "AND c.allocation_scope_id IS NULL AND c.worker_origin IS NULL "
                "AND EXISTS (SELECT 1 FROM runtime_dataflow_staging s "
                "WHERE s.operator_action_id=? AND (s.operator_candidate_id=c.owner OR s.operator_restore_id=c.owner) "
                "AND s.operator_writer_retired=1) "
                "AND NOT EXISTS (SELECT 1 FROM runtime_artifact_closure_members m WHERE m.operation_id=c.operation_id) "
                "AND NOT EXISTS (SELECT 1 FROM runtime_artifact_closure_dependencies d "
                "WHERE d.operation_id=c.operation_id OR d.dependency_id=c.operation_id) "
                "AND NOT EXISTS (SELECT 1 FROM runtime_operator_checkpoints u "
                "WHERE u.head_closure=c.operation_id OR u.retired_head_closure=c.operation_id OR u.candidate_id=c.owner) "
                "AND NOT EXISTS (SELECT 1 FROM runtime_operator_segments s WHERE s.closure_id=c.operation_id) "
                "AND NOT EXISTS (SELECT 1 FROM runtime_operator_retirements r WHERE r.operation_id=c.operation_id)",
                (operation, ledger.action_id)).fetchone()
            if eligible is None:
                continue
            db.execute('DELETE FROM runtime_artifact_closures WHERE operation_id=?', (operation,))
            result['closures'] += 1
        page = db.execute("SELECT reservation_id FROM runtime_dataflow_staging "
            "WHERE operator_action_id=? AND operator_writer_retired=1 "
            "AND (operator_candidate_id IS NOT NULL OR operator_delivery_id IS NOT NULL OR operator_restore_id IS NOT NULL) AND reservation_id>? "
            "ORDER BY reservation_id LIMIT ?", (ledger.action_id,
                getattr(ledger, '_compact_staging_after', ''), limit)).fetchall()
        ledger._compact_staging_after = page[-1][0] if len(page) == limit else ''
        for reservation, in page:
            if time.monotonic() >= deadline:
                return result
            eligible = db.execute(
                "SELECT 1 FROM runtime_dataflow_staging s "
                "JOIN runtime_dataflow_settlements d USING(reservation_id) "
                "JOIN runtime_reservations r ON r.reservation_id=s.reservation_id AND r.name='artifact_staging_bytes' "
                "WHERE s.reservation_id=? AND s.operator_action_id=? AND s.operator_writer_retired=1 "
                "AND (s.operator_candidate_id IS NOT NULL OR s.operator_delivery_id IS NOT NULL OR s.operator_restore_id IS NOT NULL) "
                "AND s.allocation_scope_id IS NULL AND s.checkpoint_cut_key IS NULL AND r.amount=0 AND r.request_binding IS NULL "
                "AND NOT EXISTS (SELECT 1 FROM runtime_operator_checkpoints u WHERE u.candidate_id=s.operator_candidate_id) "
                "AND NOT EXISTS (SELECT 1 FROM runtime_artifact_closures c "
                "WHERE c.owner=s.operator_candidate_id OR c.owner=s.operator_restore_id) "
                "AND NOT EXISTS (SELECT 1 FROM runtime_dataflow_objects o "
                "WHERE o.charge_id=s.reservation_id OR (o.store_id=d.store_id AND o.digest=d.digest)) "
                "AND NOT EXISTS (SELECT 1 FROM runtime_dataflow_gc g WHERE g.charge_id=s.reservation_id AND g.status!='done') "
                "AND (d.charged=0 OR EXISTS (SELECT 1 FROM runtime_dataflow_gc g WHERE g.charge_id=s.reservation_id "
                "AND g.store_id=d.store_id AND g.digest=d.digest AND g.bytes=d.charged AND g.status='done'))",
                (reservation, ledger.action_id)).fetchone()
            if eligible is None:
                continue
            result['gc'] += db.execute("DELETE FROM runtime_dataflow_gc WHERE charge_id=? AND status='done'",
                                       (reservation,)).rowcount
            db.execute('DELETE FROM runtime_dataflow_settlements WHERE reservation_id=?', (reservation,))
            db.execute("DELETE FROM runtime_reservations WHERE reservation_id=? AND name='artifact_staging_bytes'",
                       (reservation,))
            db.execute('DELETE FROM runtime_dataflow_staging WHERE reservation_id=?', (reservation,))
            result['staging'] += 1
    return result
