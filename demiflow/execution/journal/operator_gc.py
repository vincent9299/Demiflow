"""Operator material eligibility in the original object/staging/owner ledger.

This supplies a purpose for the existing per-object physical collector. There
is no new GC ledger, global checkpoint revision or inferred chunk scope.
"""
from ..contracts.dataflow_errors import DataflowError
from ..contracts.recovery_contract import identifier


def action(db, charge_id):
    """Read the original positive writer-retirement fact for this allocation."""
    row = db.execute('SELECT operator_action_id,COALESCE(operator_candidate_id,operator_delivery_id,operator_restore_id),operator_writer_retired,allocation_scope_id '
        'FROM runtime_dataflow_staging WHERE reservation_id=?', (charge_id,)).fetchone()
    if row is None or row[0] is None or row[1] is None or row[2:] != (1, None):
        raise DataflowError('FENCED', 'Object lacks its original retired independent writer')
    identifier(row[0])
    return row[0]


def require_candidate(db, *, charge_id, store_id, digest, action_id=None):
    """Recheck exact settled custody and every current owner in the GC CAS."""
    original = action(db, charge_id)
    if action_id is not None and action_id != original:
        raise DataflowError('FENCED', 'Operator object belongs to another original action')
    row = db.execute('SELECT o.bytes,d.bytes,d.charged FROM runtime_dataflow_objects o '
        'JOIN runtime_dataflow_settlements d ON d.reservation_id=o.charge_id '
        'WHERE o.charge_id=? AND o.store_id=? AND o.digest=? AND d.store_id=o.store_id AND d.digest=o.digest',
        (charge_id, store_id, digest)).fetchone()
    if row is None or row[0] != row[1] or row[0] != row[2]:
        raise DataflowError('FENCED', 'Operator object lost its unique original settled charge')
    # A native write or another ordinary consumer may have deduplicated the
    # same bytes. Its semantic roots are checked by original run GC, not by
    # this local operator-owner index. Keep that material for the full proof.
    if db.execute('SELECT 1 FROM runtime_dataflow_settlements d '
            'LEFT JOIN runtime_dataflow_staging s USING(reservation_id) '
            'WHERE d.store_id=? AND d.digest=? AND s.operator_action_id IS NULL LIMIT 1',
            (store_id, digest)).fetchone():
        raise DataflowError('FENCED', 'Operator material has an original ordinary publication alias')
    from .chunk_gc import require_unowned
    require_unowned(db, store_id, digest)
    return original


def candidates(db, *, action_id, after, limit=64, exclude_store=None):
    """Read one bounded page; neither a row nor its absence grants deletion."""
    identifier(action_id)
    if exclude_store is not None:
        identifier(exclude_store)
    if type(limit) is not int or not 1 <= limit <= 64:
        raise ValueError("Operator object page exceeds budget")
    return db.execute("SELECT o.store_id,o.digest,o.bytes,o.charge_id,'operator_object',NULL,NULL "
        'FROM runtime_dataflow_objects o JOIN runtime_dataflow_staging s ON s.reservation_id=o.charge_id '
        'WHERE s.operator_action_id=? AND s.operator_writer_retired=1 AND s.allocation_scope_id IS NULL '
        'AND o.store_id IS NOT ? AND (o.store_id,o.digest)>(?,?) '
        'AND NOT EXISTS (SELECT 1 FROM artifact_owner a WHERE a.store_id=o.store_id AND a.digest=o.digest) '
        'AND NOT EXISTS (SELECT 1 FROM runtime_dataflow_settlements d '
        'LEFT JOIN runtime_dataflow_staging w USING(reservation_id) '
        'WHERE d.store_id=o.store_id AND d.digest=o.digest AND w.operator_action_id IS NULL) '
        'AND NOT EXISTS (SELECT 1 FROM runtime_dataflow_settlements d '
        'JOIN runtime_dataflow_staging w USING(reservation_id) '
        'LEFT JOIN runtime_operator_checkpoints u ON u.candidate_id=w.operator_candidate_id '
        'WHERE d.store_id=o.store_id AND d.digest=o.digest AND (u.candidate_id IS NOT NULL '
        'OR ((w.operator_delivery_id IS NOT NULL OR w.operator_restore_id IS NOT NULL) '
        'AND w.operator_writer_retired=0))) '
        'AND NOT EXISTS (SELECT 1 FROM runtime_dataflow_staging w '
        'WHERE w.store_id=o.store_id AND json_extract(w.publication,\'$.digest\')=o.digest '
        'AND NOT EXISTS (SELECT 1 FROM runtime_dataflow_settlements d WHERE d.reservation_id=w.reservation_id)) '
        "AND NOT EXISTS (SELECT 1 FROM runtime_dataflow_gc g WHERE g.store_id=o.store_id AND g.digest=o.digest AND g.status!='done') "
        'ORDER BY o.store_id,o.digest LIMIT ?', (action_id, exclude_store, *after, limit)).fetchall()
