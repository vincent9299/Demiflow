"""Local save and transport purposes on the original staging reservations.

No cut row or per-unit action is created. Each staging operation retains its
exact candidate or delivery and original Worker birth. Physical deletion or settlement,
never logical confirmation, can return unused bytes to the existing plan P.
"""
import json

from ..contracts.dataflow_errors import DataflowError
from ..contracts.operator_checkpoint import decode_operator_candidate
from ..contracts.dataflow import thaw_json
from ..contracts.recovery_contract import identity


def migrate(db):
    """Add local writer attribution without reinterpreting historical cut rows."""
    columns = {row[1] for row in db.execute('PRAGMA table_info(runtime_dataflow_staging)')}
    for name in ('operator_candidate_id', 'operator_plan_key', 'operator_action_id',
                 'operator_delivery_id', 'operator_delivery_fence', 'operator_restore_id', 'operator_output_stream'):
        if name not in columns:
            db.execute('ALTER TABLE runtime_dataflow_staging ADD COLUMN ' + name + ' TEXT')
    if 'operator_writer_retired' not in columns:
        db.execute('ALTER TABLE runtime_dataflow_staging ADD COLUMN operator_writer_retired INTEGER NOT NULL DEFAULT 0')
    if 'operator_output_through' not in columns:
        db.execute('ALTER TABLE runtime_dataflow_staging ADD COLUMN operator_output_through INTEGER')
    db.execute('CREATE INDEX IF NOT EXISTS operator_staging_candidate ON runtime_dataflow_staging '
               '(operator_candidate_id) WHERE operator_candidate_id IS NOT NULL')
    db.execute('CREATE INDEX IF NOT EXISTS operator_staging_delivery ON runtime_dataflow_staging '
               '(operator_action_id,operator_delivery_id) WHERE operator_delivery_id IS NOT NULL')
    db.execute('CREATE INDEX IF NOT EXISTS operator_transport_retired ON runtime_dataflow_staging '
               '(operator_action_id,operator_writer_retired,reservation_id) WHERE operator_delivery_id IS NOT NULL')
    db.execute('CREATE INDEX IF NOT EXISTS operator_transport_output ON runtime_dataflow_staging '
               '(operator_action_id,operator_output_stream,operator_output_through) '
               'WHERE operator_writer_retired=0 AND operator_output_stream IS NOT NULL')
    db.execute('CREATE INDEX IF NOT EXISTS operator_restore_staging ON runtime_dataflow_staging '
               '(operator_action_id,operator_restore_id,operator_writer_retired) WHERE operator_restore_id IS NOT NULL')
    db.execute('CREATE INDEX IF NOT EXISTS settled_dataflow_object ON runtime_dataflow_settlements '
               '(store_id,digest,reservation_id)')
    db.execute('CREATE INDEX IF NOT EXISTS operator_retired_staging ON runtime_dataflow_staging '
               '(operator_action_id,operator_writer_retired,reservation_id) WHERE operator_candidate_id IS NOT NULL')
    db.execute('CREATE INDEX IF NOT EXISTS artifact_closure_original_owner ON runtime_artifact_closures(owner,operation_id)')
    db.execute('CREATE INDEX IF NOT EXISTS dataflow_gc_original_charge ON runtime_dataflow_gc(charge_id,status)')
    db.execute('CREATE INDEX IF NOT EXISTS dataflow_object_original_charge ON runtime_dataflow_objects(charge_id)')
    db.execute('CREATE INDEX IF NOT EXISTS operator_closed_closure_page '
               'ON runtime_artifact_closures(status,closure_state,operation_id)')


def retire_writer(db, *, action_id, candidate_id):
    """Record actual save retirement while 15 still owns the candidate fact.

    Call only after confirmed head/output custody handoff, or original exited
    Worker proof and abandoned-candidate cleanup. This never retires a live
    material owner or refunds bytes. Old unattributed rows gain no authority.
    """
    if db.execute('SELECT 1 FROM runtime_dataflow_staging s LEFT JOIN runtime_dataflow_settlements d '
            'USING(reservation_id) WHERE s.operator_candidate_id=? AND d.reservation_id IS NULL LIMIT 1',
            (candidate_id,)).fetchone():
        raise DataflowError('CAPACITY_PENDING', 'Original operator writer still owns unsettled staging')
    db.execute('UPDATE runtime_dataflow_staging SET operator_writer_retired=1 '
        'WHERE operator_action_id=? AND operator_candidate_id=?', (action_id, candidate_id))


def restore_authority(db, fence, binding, purpose):
    """Bind Driver restore writes to the currently held original selection.

    The trusted Driver port fixes this purpose; it is never Worker-supplied.
    Selection closure requires all physical writes to have settled first.
    """
    from ..contracts.recovery_contract import identifier
    if binding is not None or set(purpose) != {'action_id', 'operator_restore_id', 'bounds'}:
        raise DataflowError('FENCED', 'Restore material requires its original Driver selection')
    identifier(purpose['operator_restore_id'])
    if not db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_operator_checkpoint_plans'").fetchone():
        raise DataflowError('FENCED', 'Independent restore protocol is not active')
    row = db.execute('SELECT recovery_owner,recovery_fence FROM runtime_operator_checkpoint_plans '
        'WHERE action_id=?', (purpose['action_id'],)).fetchone()
    if row != (purpose['operator_restore_id'], fence):
        raise DataflowError('FENCED', 'Restore writer lost its original selection')


def retire_restore_writer(db, *, action_id, owner):
    """End a synchronous selection writer only after original physical settlement.

    Call before releasing the selection, or after old Driver isolation and
    original staging recovery. Retained dispatch closures still protect all
    required material. No bytes are deleted or refunded by this operation.
    """
    if db.execute('SELECT 1 FROM runtime_dataflow_staging s LEFT JOIN runtime_dataflow_settlements d '
            'USING(reservation_id) WHERE s.operator_action_id=? AND s.operator_restore_id=? '
            'AND d.reservation_id IS NULL LIMIT 1', (action_id, owner)).fetchone():
        raise DataflowError('CAPACITY_PENDING', 'Original restore writer still owns unsettled staging')
    db.execute('UPDATE runtime_dataflow_staging SET operator_writer_retired=1 '
        'WHERE operator_action_id=? AND operator_restore_id=?', (action_id, owner))


def authority(journal, db, fence, binding, checkpoint, *, cleanup=False):
    """Authenticate the one registered candidate inside the original mutation."""
    if (binding is None or binding[2] is None or set(checkpoint) != {
            'action_id', 'operator_candidate_id', 'bounds'}):
        raise DataflowError('FENCED', 'Operator saving requires its original Worker work')
    # Business may have ended while its original saver is still writing.
    # This only validates birth/work/revision; the candidate gates every write.
    origin = journal._artifact_worker_origin(db, binding, cleanup=True)
    if not db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_operator_checkpoints'").fetchone():
        raise DataflowError('FENCED', 'Operator save protocol is not active')
    row = db.execute('SELECT candidate,status,action_id FROM runtime_operator_checkpoints WHERE candidate_id=?',
                     (checkpoint['operator_candidate_id'],)).fetchone()
    if row is None:
        if cleanup:
            # Only an already existing exact staging row can settle below.
            # No begin/grow or new reservation follows this cleanup branch.
            return origin
        raise DataflowError('FENCED', 'Operator save has no original admitted candidate')
    candidate = decode_operator_candidate(row[0].encode(), bounds=checkpoint['bounds'])
    original = candidate['origin']
    attempt, current_fence = db.execute('SELECT attempt,fence FROM runtime_owner').fetchone()
    if (row[2] != checkpoint['action_id'] or row[1] != 'capturing' and not cleanup
            or (original['attempt'], original['fence']) != (attempt, fence) or fence != current_fence
            or tuple(original[key] for key in ('allocation_id', 'boot_id', 'work_id', 'assignment_epoch')) != binding[:4]
            or identity(thaw_json(candidate)) != checkpoint['operator_candidate_id']):
        raise DataflowError('FENCED', 'Operator save changed its original candidate or execution owner')
    return origin


def plan_key(db, checkpoint):
    """Locate the already admitted original P; a view never creates capacity."""
    if checkpoint is None or checkpoint.get('operator_candidate_id') is None:
        return None
    row = db.execute('SELECT document FROM runtime_operator_checkpoint_plans WHERE action_id=?',
                     (checkpoint['action_id'],)).fetchone()
    if row is None:
        raise DataflowError('FENCED', 'Operator save lost its original sealed plan')
    plan = json.loads(row[0])
    key = identity(['checkpoint-plan-reservation-v1', plan['run_id'], plan['action_id'], plan['plan_id']])
    row = db.execute('SELECT document FROM runtime_sources WHERE action_id=? AND checkpoint_plan_key=?',
                     (key, key)).fetchone()
    if row is None:
        # A historical ordinary-capacity plan has no P. It uses the existing
        # actual byte admission, never an inferred reservation or a fake cut.
        return None
    value = json.loads(row[0])
    if value['action_id'] != plan['action_id'] or value['physical_digest'] != plan['plan_id']:
        raise DataflowError('FENCED', 'Operator save differs from its original admitted plan storage')
    return key


def check_purpose(db, reservation_id, checkpoint, *, reconcile=False):
    """Keep exact candidate attribution through retries and physical cleanup."""
    row = db.execute('SELECT operator_candidate_id FROM runtime_dataflow_staging WHERE reservation_id=?',
                     (reservation_id,)).fetchone()
    expected = None if checkpoint is None else checkpoint.get('operator_candidate_id')
    if row is not None and row[0] != expected and not reconcile:
        raise DataflowError('FENCED', 'Staging reservation belongs to another original operator candidate')
    row = db.execute('SELECT operator_delivery_id FROM runtime_dataflow_staging WHERE reservation_id=?',
                     (reservation_id,)).fetchone()
    expected = None if checkpoint is None else checkpoint.get('operator_delivery_id')
    if row is not None and row[0] != expected and not reconcile:
        raise DataflowError('FENCED', 'Staging reservation belongs to another original operator delivery')
    row = db.execute('SELECT operator_restore_id FROM runtime_dataflow_staging WHERE reservation_id=?',
                     (reservation_id,)).fetchone()
    expected = None if checkpoint is None else checkpoint.get('operator_restore_id')
    if row is not None and row[0] != expected and not reconcile:
        raise DataflowError('FENCED', 'Staging reservation belongs to another original restore selection')


def active_material(db, store_id, digest):
    """A settled file remains owned by every live original save or delivery."""
    if not db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_operator_checkpoints'").fetchone():
        return False
    return db.execute('SELECT 1 FROM runtime_dataflow_settlements d '
        'JOIN runtime_dataflow_staging s USING(reservation_id) '
        'LEFT JOIN runtime_operator_checkpoints c ON c.candidate_id=s.operator_candidate_id '
        'WHERE d.store_id=? AND d.digest=? AND (c.candidate_id IS NOT NULL OR '
        '((s.operator_delivery_id IS NOT NULL OR s.operator_restore_id IS NOT NULL) '
        'AND s.operator_writer_retired=0)) LIMIT 1',
        (store_id, digest)).fetchone() is not None


def material_roots(journal, *, max_document_bytes):
    """Page settled roots until save custody transfers or transport releases."""
    after = ''
    while True:
        with journal._connection() as db:
            if not db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_operator_checkpoints'").fetchone():
                return
            row = db.execute('SELECT s.reservation_id,length(CAST(s.publication AS BLOB)),'
                'CASE WHEN length(CAST(s.publication AS BLOB))<=? THEN s.publication END '
                'FROM runtime_dataflow_staging s LEFT JOIN runtime_operator_checkpoints c '
                'ON c.candidate_id=s.operator_candidate_id '
                'JOIN runtime_dataflow_settlements d USING(reservation_id) '
                'WHERE s.reservation_id>? AND d.digest IS NOT NULL AND (c.candidate_id IS NOT NULL '
                'OR ((s.operator_delivery_id IS NOT NULL OR s.operator_restore_id IS NOT NULL) '
                'AND s.operator_writer_retired=0)) '
                'ORDER BY s.reservation_id LIMIT 1',
                (max_document_bytes, after)).fetchone()
        if row is None:
            return
        after, size, raw = row
        if raw is None or size is None or size > max_document_bytes:
            raise DataflowError('CORRUPT_ARTIFACT', 'Operator candidate lost its original material root')
        yield dict(role='material', reference=json.loads(raw))


def refund(db, reservation_id, amount):
    """Return actual freed bytes to live P, leaving all durable bytes charged.

    The caller already proved physical settlement/deletion. The return value
    is the portion transferred, so it stays in the original global byte charge.
    Replenishment is capped by the sealed P, including after a cold attempt.
    """
    row = db.execute('SELECT s.operator_plan_key,p.document,r.amount '
        'FROM runtime_dataflow_staging s JOIN runtime_sources p ON p.action_id=s.operator_plan_key '
        'JOIN runtime_reservations r ON r.reservation_id=p.action_id AND r.name=\'artifact_staging_bytes\' '
        'WHERE s.reservation_id=? AND p.checkpoint_plan_key=p.action_id '
        'AND EXISTS (SELECT 1 FROM runtime_actions a WHERE a.action_id=json_extract(p.document,\'$.action_id\') '
        'AND a.result IS NULL)',
        (reservation_id,)).fetchone()
    if row is None:
        return 0
    plan = json.loads(row[1])
    columns = {item[1] for item in db.execute('PRAGMA table_info(runtime_operator_checkpoint_plans)')}
    if 'publication_ready' in columns and db.execute('SELECT 1 FROM runtime_operator_checkpoint_plans '
            'WHERE action_id=? AND publication_ready=1', (plan['action_id'],)).fetchone():
        return 0
    maximum = plan['reserved_bytes']
    if type(amount) is not int or not 0 <= amount < 2**63 or not 0 <= row[2] <= maximum:
        raise DataflowError('CORRUPT_ARTIFACT', 'Operator storage refund differs from its original byte proof')
    returned = min(amount, maximum - row[2])
    db.execute('UPDATE runtime_reservations SET amount=amount+? WHERE name=\'artifact_staging_bytes\' '
               'AND reservation_id=?', (returned, row[0]))
    return returned


def refill_window(db, *, action_id, plan_key, available, needed):
    """Refill a sealed v2 append window from actual free storage, atomically.

    Called only inside an authenticated candidate writer's begin/grow, when
    its original P is insufficient. Old plans/cuts retain their fixed bound.
    Settled output remains charged, no reader is paused, and no logical head
    advances. Lack of real free space fails the original write transaction.
    """
    from .operator_checkpoints import WINDOWED_PROTOCOL
    row = db.execute('SELECT o.document,p.document FROM runtime_operator_checkpoint_plans o '
        'JOIN runtime_sources p ON p.action_id=? AND p.checkpoint_plan_key=p.action_id '
        'JOIN runtime_actions a ON a.action_id=o.action_id AND a.result IS NULL '
        'WHERE o.action_id=?', (plan_key, action_id)).fetchone()
    if row is None:
        raise DataflowError('FENCED', 'Output append lost its original unfinished plan')
    protocol, plan = (json.loads(raw) for raw in row)
    if protocol['schema'] != WINDOWED_PROTOCOL:
        return available
    if (plan['action_id'] != action_id or plan['physical_digest'] != protocol['plan_id']
            or plan_key != identity(['checkpoint-plan-reservation-v1', protocol['run_id'], action_id, protocol['plan_id']])):
        raise DataflowError('FENCED', 'Output append changed its original storage window')
    maximum = plan['reserved_bytes']
    if not 0 <= available < needed <= maximum:
        raise DataflowError('BUDGET_EXCEEDED', 'Output append exceeds its sealed original storage window')
    consumed, ceiling = db.execute("SELECT consumed,ceiling FROM runtime_budgets WHERE name='artifact_staging_bytes'").fetchone()
    from .run_journal import RunJournal
    occupied, chunks, pending, limit = RunJournal._storage_quantities(db)
    extra = min(maximum - available, ceiling - consumed, limit - occupied - chunks - pending)
    if extra < needed - available:
        # The caller raises the original capacity error without changing facts.
        return available
    db.execute("UPDATE runtime_budgets SET consumed=consumed+? WHERE name='artifact_staging_bytes'", (extra,))
    db.execute("UPDATE runtime_reservations SET amount=amount+? WHERE name='artifact_staging_bytes' AND reservation_id=?",
               (extra, plan_key))
    RunJournal._storage_usage(db)
    return available + extra
