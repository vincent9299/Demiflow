"""Spendable next-cut space in the original source and reservation tables.

An immutable sealed plan determines the amount. Moving it to a cut or back
does not change the original byte charge; committed objects are never treated
as available space. No checkpoint material or worker authority lives here.
"""
import json

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.errors import ExecutionBudgetExceeded
from demiflow.execution.contracts.recovery_contract import document, identity

_BUDGET = 'artifact_staging_bytes'


def migrate(db):
    """Add an optional plan association to original purpose rows."""
    if 'checkpoint_plan_key' not in {r[1] for r in db.execute('PRAGMA table_info(runtime_sources)')}:
        db.execute('ALTER TABLE runtime_sources ADD COLUMN checkpoint_plan_key TEXT')
    db.execute('CREATE INDEX IF NOT EXISTS checkpoint_plan_purpose ON runtime_sources(checkpoint_plan_key) '
               'WHERE checkpoint_plan_key IS NOT NULL')


def _sealed(journal, action_id, physical_digest, *, admitted=False):
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    limits = journal.recovery_identity()['limits']
    sealed = load_execution_plan(journal.directory, action_id,
        _max_carrier_bytes=limits['max_control_bytes'],
        purpose='confirmed_results' if admitted else 'execute')
    physical = sealed.get('physical')
    if (physical is None or physical.schema not in ('demiflow.physical_dataflow.v6', 'demiflow.physical_dataflow.v7', 'demiflow.physical_dataflow.v8', 'demiflow.physical_dataflow.v9')
            or physical.plan_id != physical_digest or physical.checkpoint_storage_bytes is None):
        raise DataflowError('INVALID_CONTRACT', 'Checkpoint plan requires its original sealed positive P')
    return _reservation(journal, action_id, physical, sealed['facts'])


def _reservation(journal, action_id, physical, facts):
    """Project storage ownership from an already authenticated journal plan."""
    limits = journal.recovery_identity()['limits']
    physical_digest = physical.plan_id
    key = identity(['checkpoint-plan-reservation-v1', journal.recovery_identity()['run_id'], action_id, physical_digest])
    value = dict(schema='demiflow.checkpoint_plan.v1', action_id=action_id,
                 physical_digest=physical_digest, reserved_bytes=physical.checkpoint_storage_bytes)
    raw = document(value, min(limits['max_control_bytes'], physical.bounds.max_control_bytes)).decode()
    return key, raw, facts, physical.bounds


def _check(db, action_id, facts):
    original = db.execute('SELECT document FROM runtime_sources WHERE action_id=?',
                          (action_id + '-dataflow-sealed',)).fetchone()
    if original is None or json.loads(original[0]) != facts:
        raise DataflowError('FENCED', 'Checkpoint plan differs from original sealed facts')
    if not db.execute('SELECT 1 FROM runtime_actions WHERE action_id=? AND result IS NULL', (action_id,)).fetchone():
        raise DataflowError('FENCED', 'Checkpoint plan requires its original unfinished action')


def _capacity(db, key):
    row = db.execute('SELECT amount FROM runtime_reservations WHERE name=? AND reservation_id=?', (_BUDGET, key)).fetchone()
    if row is None:
        raise DataflowError('INVALID_CONTRACT', 'Checkpoint plan lost its original reservation')
    return row[0]


def remaining(db):
    """Unused P on original plan/cut purposes, excluding their real allocations."""
    columns = {r[1] for r in db.execute('PRAGMA table_info(runtime_sources)')}
    kinds = [name for name in ('checkpoint_plan_key', 'checkpoint_cut_key') if name in columns]
    if not kinds:
        return 0  # Old reservations remain occupied U; no inferred P purpose.
    predicate = ' OR '.join('s.action_id=s.' + name for name in kinds)
    value = db.execute('SELECT COALESCE(sum(r.amount),0) FROM runtime_reservations r '
        'JOIN runtime_sources s ON s.action_id=r.reservation_id '
        "WHERE r.name='artifact_staging_bytes' AND (" + predicate + ')').fetchone()[0]
    if type(value) is not int or not 0 <= value < 2**63:
        raise DataflowError('CORRUPT_ARTIFACT', 'Original checkpoint remaining storage is invalid')
    return value


def reserve(journal, fence, action_id, *, physical_digest):
    """Reserve the sealed P before business dispatch, once on the original ledger."""
    return _reserve(journal, fence, action_id, _sealed(journal, action_id, physical_digest))


def _reserve(journal, fence, action_id, binding):
    key, raw, facts, bounds = binding
    amount = json.loads(raw)['reserved_bytes']
    with journal.execution_guard(fence) as db:
        _check(db, action_id, facts)
        old = db.execute('SELECT document,checkpoint_plan_key FROM runtime_sources WHERE action_id=?', (key,)).fetchone()
        if old is not None:
            if old != (raw, key):
                raise DataflowError('FENCED', 'Immutable checkpoint plan changed')
            return key
        journal.reserve_budgets_in_transaction(db, key, {_BUDGET: (amount, bounds.max_spill_bytes)})
        db.execute('INSERT INTO runtime_sources(action_id,document,checkpoint_plan_key) VALUES (?,?,?)', (key, raw, key))
    return key


def capacity(journal, action_id, *, physical_digest):
    """Read available original plan bytes, without counting retained objects."""
    key, raw, facts, _ = _sealed(journal, action_id, physical_digest, admitted=True)
    with journal._connection() as db:
        _check(db, action_id, facts)
        row = db.execute('SELECT document FROM runtime_sources WHERE action_id=?', (key,)).fetchone()
        if row is None or row[0] != raw:
            raise DataflowError('FENCED', 'Checkpoint plan was not admitted')
        return _capacity(db, key)


def ensure(journal, fence, action_id, *, physical_digest):
    """Refill only from currently free bytes; failure leaves all charges intact."""
    # The original reservation is checked in the same refill transaction.
    # Authenticate its sealed bytes; do not rerun placement/capture admission
    # while the already admitted workers need their control replies.
    return _ensure(journal, fence, action_id,
                   _sealed(journal, action_id, physical_digest, admitted=True))


def _ensure(journal, fence, action_id, binding):
    key, raw, facts, bounds = binding
    required = json.loads(raw)['reserved_bytes']
    try:
        with journal.execution_guard(fence) as db:
            _check(db, action_id, facts)
            row = db.execute('SELECT document FROM runtime_sources WHERE action_id=?', (key,)).fetchone()
            if row is None or row[0] != raw:
                raise DataflowError('FENCED', 'Checkpoint plan was not admitted')
            if db.execute('SELECT 1 FROM runtime_sources WHERE checkpoint_plan_key=? '
                          'AND action_id=checkpoint_cut_key LIMIT 1', (key,)).fetchone():
                return False
            missing = required - _capacity(db, key)
            if missing < 0:
                raise DataflowError('INVALID_CONTRACT', 'Checkpoint plan holds more than its sealed bound')
            if not missing:
                return True
            consumed, ceiling = db.execute('SELECT consumed,ceiling FROM runtime_budgets WHERE name=?', (_BUDGET,)).fetchone()
            if ceiling != bounds.max_spill_bytes or consumed + missing > ceiling:
                return False
            db.execute('UPDATE runtime_budgets SET consumed=consumed+? WHERE name=?', (missing, _BUDGET))
            db.execute('UPDATE runtime_reservations SET amount=amount+? WHERE name=? AND reservation_id=?', (missing, _BUDGET, key))
            journal._storage_usage(db)
        return True
    except ExecutionBudgetExceeded:
        return False


def cut_plan(journal, value, *, bounds=None):
    """Read a sealed plan outside the SQLite writer transaction."""
    marker = journal.source_binding(value['action_id'] + '-dataflow-sealed')
    if marker is None:
        if value['reserved_bytes'] is None:
            raise DataflowError('FENCED', 'Unreserved capture requires its original sealed physical plan')
        return None
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    sealed = load_execution_plan(journal.directory, value['action_id'],
        _max_carrier_bytes=journal.recovery_identity()['limits']['max_control_bytes'],
        purpose='confirmed_results')
    physical = sealed.get('physical')
    if physical is None:
        if value['reserved_bytes'] is None:
            raise DataflowError('FENCED', 'Unreserved capture lacks its original physical plan')
        return None
    if (physical.plan_id != value['physical_digest'] or physical.plan_id != value['plan_id']
            or physical.plan_revision != value['plan_revision']
            or physical.checkpoint_storage_bytes != value['reserved_bytes']):
        raise DataflowError('FENCED', 'Cut differs from its original sealed P and plan')
    if value['reserved_bytes'] is None:
        if value['schema'] != 'demiflow.checkpoint_storage.v2' or bounds != physical.bounds:
            raise DataflowError('FENCED', 'Unreserved capture differs from its original physical bounds')
    coordinates = {(stage.stage_id, partition) for stage in physical.stages for partition in stage.partitions}
    if any((unit['stage_id'], unit['partition_id']) not in coordinates for unit in value['logical_units']):
        raise DataflowError('FENCED', 'Checkpoint logical unit is outside its original sealed physical plan')
    return sealed['facts']


def borrow_cut(journal, db, value, cut_key, facts):
    """Transfer admitted plan P when present; ordinary capture creates no P."""
    if facts is None:
        return None
    _check(db, value['action_id'], facts)
    if value['reserved_bytes'] is None:
        return None  # The original purpose grants capture, never an estimated P.
    key = identity(['checkpoint-plan-reservation-v1', value['run_id'], value['action_id'], value['physical_digest']])
    row = db.execute('SELECT document FROM runtime_sources WHERE action_id=? AND checkpoint_plan_key=?', (key, key)).fetchone()
    if row is None:
        raise DataflowError('FENCED', 'Checkpoint plan P must be admitted before dispatch')
    plan = json.loads(row[0])
    if plan['reserved_bytes'] != value['reserved_bytes']:
        raise DataflowError('FENCED', 'Cut differs from its original sealed P and plan')
    if _capacity(db, key) < value['reserved_bytes']:
        raise DataflowError('CAPACITY_PENDING', 'Next checkpoint P has not been replenished from free space')
    journal._borrow_checkpoint_storage(db, key, cut_key, value['reserved_bytes'])
    return key


def refund_target(db, cut_key):
    """Return unused bytes to a live cut, or its original unfinished plan after close."""
    from demiflow.execution.contracts.local_boundary import checkpoint_closed_key
    row = db.execute('SELECT document,checkpoint_plan_key FROM runtime_sources '
                     'WHERE action_id=? AND checkpoint_cut_key=?', (cut_key, cut_key)).fetchone()
    if row is None:
        return None
    root, plan_key = json.loads(row[0]), row[1]
    if root['reserved_bytes'] is None:
        return None  # Ordinary captures refund actual U, never create a P pool.
    if (root['attempt'], root['fence']) != db.execute('SELECT attempt,fence FROM runtime_owner').fetchone():
        return None
    closed = db.execute('SELECT 1 FROM runtime_sources WHERE action_id=?',
                        (checkpoint_closed_key(root['action_id'], root['cut_id']),)).fetchone()
    if not closed:
        return cut_key
    if plan_key is not None and db.execute('SELECT 1 FROM runtime_actions WHERE action_id=? AND result IS NULL',
                                         (root['action_id'],)).fetchone():
        return plan_key
    return None


def unreserved_capture(db, cut_key):
    """Classify an already authenticated original purpose, not a missing grant."""
    if cut_key is None:
        return False
    row = db.execute('SELECT json_extract(document,\'$.schema\'),'
        'json_type(document,\'$.reserved_bytes\'),checkpoint_plan_key FROM runtime_sources '
        'WHERE action_id=? AND checkpoint_cut_key=?', (cut_key, cut_key)).fetchone()
    if row is None:
        raise DataflowError('FENCED', 'Checkpoint charge lost its original capture purpose')
    return row == ('demiflow.checkpoint_storage.v2', 'null', None)


def release(journal, db, action_id):
    """Release an ended action's unused plan only after every capture has retired."""
    rows = db.execute('SELECT action_id FROM runtime_sources WHERE action_id=checkpoint_plan_key '
                      "AND json_extract(document,'$.action_id')=?", (action_id,)).fetchall()
    for (key,) in rows:
        if db.execute('SELECT 1 FROM runtime_sources WHERE checkpoint_plan_key=? AND action_id!=? LIMIT 1', (key, key)).fetchone():
            continue
        amount = _capacity(db, key)
        db.execute('UPDATE runtime_budgets SET consumed=consumed-? WHERE name=?', (amount, _BUDGET))
        db.execute('UPDATE runtime_reservations SET amount=0 WHERE name=? AND reservation_id=?', (_BUDGET, key))
