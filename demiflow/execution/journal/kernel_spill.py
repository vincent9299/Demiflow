"""Kernel attribution on the original staging and physical charge ledger.

No byte balance is copied here. Immutable scope metadata authenticates a sealed
limit; every admission sums original live reservations and unique physical
objects in the same transaction. Deleting a pin alone never refunds bytes.
"""
from dataclasses import dataclass
import json
import math
import sqlite3
import time
from types import MappingProxyType

from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.errors import ExecutionBudgetExceeded
from demiflow.execution.contracts.recovery_contract import document


_MAX_SCOPE_BYTES = 8192


def migrate(db):
    """Add versioned attribution; historical rows remain explicitly unscoped."""
    columns = {r[1] for r in db.execute('PRAGMA table_info(runtime_dataflow_staging)')}
    for name in ('kernel_scope_id', 'kernel_scope_document'):
        if name not in columns:
            db.execute('ALTER TABLE runtime_dataflow_staging ADD COLUMN ' + name + ' TEXT')
    db.execute('CREATE INDEX IF NOT EXISTS artifact_staging_kernel '
               'ON runtime_dataflow_staging(kernel_scope_id,reservation_id) '
               'WHERE kernel_scope_id IS NOT NULL')
    # Revision of this read projection, not a second amount/ownership ledger.
    db.execute('CREATE TABLE IF NOT EXISTS runtime_kernel_spill_revision '
               '(singleton INTEGER PRIMARY KEY CHECK(singleton=1), revision INTEGER NOT NULL)')
    db.execute('INSERT OR IGNORE INTO runtime_kernel_spill_revision VALUES (1,0)')
    for table in ('runtime_dataflow_staging', 'runtime_reservations',
                  'runtime_dataflow_settlements', 'runtime_dataflow_objects',
                  'runtime_artifact_closures', 'runtime_artifact_closure_members',
                  'runtime_artifact_closure_dependencies'):
        for event in ('INSERT', 'UPDATE', 'DELETE'):
            name = 'kernel_revision_' + table + '_' + event.lower()
            db.execute('CREATE TRIGGER IF NOT EXISTS ' + name + ' AFTER ' + event + ' ON ' + table +
                       ' BEGIN UPDATE runtime_kernel_spill_revision SET revision=revision+1 WHERE singleton=1; END')


def frozen(value, bounds):
    """Use 16's closed scope codec within the original caller bounds."""
    from demiflow.execution.contracts.kernel_spill import freeze_kernel_spill_scope
    return freeze_kernel_spill_scope(value, bounds=bounds)


def _raw(value):
    return document(thaw_json(value), _MAX_SCOPE_BYTES).decode()


@dataclass(frozen=True)
class Admission:
    """Authenticated original seal and scope retained until the SQL admission."""
    scope: object
    raw: str
    facts: str
    physical: object


def prepare(journal, scope, binding, *, read_bounds=None, deadline=None):
    """Read 06's authenticated original plan before taking the write lock."""
    if scope is None:
        return None
    if type(binding) is not tuple or len(binding) != 5 or binding[2] is None:
        raise DataflowError('FENCED', 'Kernel spill requires an original work or capture binding')
    with journal._connection() as db:
        row = db.execute("SELECT revision,json_extract(document,'$.action_id') FROM runtime_worker_bindings WHERE allocation_id=?",
                         (binding[0],)).fetchone()
    if row is None or row[0] != binding[4]:
        raise DataflowError('FENCED', 'Kernel spill lost its original worker binding')
    action_id = row[1]
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    limits = journal.recovery_identity()['limits']
    if read_bounds is None:
        _, read_bounds = resolve_runtime_policy({}, limits, provider='local')
    if deadline is None:
        deadline = time.monotonic() + read_bounds.timeout_ms / 1000
    sealed = load_execution_plan(journal.directory, action_id, bounds=read_bounds,
        deadline=deadline,
        _max_carrier_bytes=min(limits['max_control_bytes'], read_bounds.max_control_bytes))
    physical = sealed['physical']
    value = frozen(scope, physical.bounds)
    stage = next((s for s in physical.stages if s.stage_id == value['stage_id']), None)
    if (physical.plan_id != value['plan_id'] or physical.plan_revision != value['plan_revision']
            or stage is None or value['occurrence_id'] not in stage.occurrences
            or stage.kernel_spill_bytes is None
            or stage.kernel_spill_bytes.get(value['occurrence_id']) != value['kernel_spill_bytes']):
        raise DataflowError('FENCED', 'Kernel spill differs from its original sealed ceiling')
    from demiflow.execution.contracts.control_memory import owned_control_memory
    from demiflow.execution.contracts.record_codec import admit_workspace
    retained = owned_control_memory((sealed, value), maximum=physical.bounds.max_resident_bytes, unique=True)
    admit_workspace(4 * owned_control_memory(sealed['facts'], maximum=physical.bounds.max_resident_bytes),
                    physical.bounds, retained=retained)
    facts = document(sealed['facts'], physical.bounds.max_control_bytes).decode()
    return Admission(value, _raw(value), facts, physical)


def begin(journal, db, context, *, reservation_id, store_id, binding, checkpoint, cut_key, size, ceiling):
    """Authenticate attribution and admit its delta in the original transaction."""
    if context is None:
        check(db, reservation_id, None)
        return None
    value = context.scope
    marker = db.execute('SELECT 1 FROM runtime_sources WHERE action_id=? AND document=?',
                        (value['action_id'] + '-dataflow-sealed', context.facts)).fetchone()
    run_id = db.execute("SELECT json_extract(document,'$.run_id') FROM runtime_identity").fetchone()[0]
    if (marker is None or run_id != value['run_id']
            or store_id != context.physical.policy.store_id or ceiling != context.physical.bounds.max_spill_bytes):
        raise DataflowError('FENCED', 'Kernel spill lost its original run, store or sealed plan')
    coordinates = tuple(value[k] for k in ('allocation_id','boot_id','work_id','assignment_epoch'))
    if binding is None or binding[:4] != coordinates:
        raise DataflowError('FENCED', 'Kernel attribution does not grant a new work or capture authority')
    actual = json.loads(db.execute('SELECT document FROM runtime_worker_bindings WHERE allocation_id=?',
                                  (binding[0],)).fetchone()[0])
    if actual['fence'] != db.execute('SELECT fence FROM runtime_owner').fetchone()[0]:
        raise DataflowError('FENCED', 'Kernel spill belongs to an earlier original run owner')
    stage = next(s for s in context.physical.stages if s.stage_id == value['stage_id'])
    authority = actual.get('kernel_scope_authority')
    if actual['action_id'] != value['action_id'] or (cut_key is None and (
            actual['partition_id'] not in stage.partitions or authority is None
            or authority.get('version') != 1 or authority.get('stage_id') != value['stage_id'])):
        raise DataflowError('FENCED', 'Kernel spill belongs to another original stage or action')
    # _staging_authority already checks the current work, or the original capture
    # registration for a retired work. Attribution cannot reopen business IO.
    if checkpoint is not None and checkpoint.get('operator_candidate_id') is not None:
        row = db.execute('SELECT candidate,stage_id FROM runtime_operator_checkpoints WHERE candidate_id=?',
                         (checkpoint['operator_candidate_id'],)).fetchone()
        if row is None:
            raise DataflowError('FENCED', 'Kernel save lost its original operator candidate')
        unit = json.loads(row[0])['unit']
        if (checkpoint['action_id'] != value['action_id'] or row[1] != value['stage_id']
                or unit['occurrence_id'] != value['occurrence_id']
                or unit['plan_revision'] != value['plan_revision']):
            raise DataflowError('FENCED', 'Kernel save attribution differs from its original unit')
    elif checkpoint is not None:
        if checkpoint['action_id'] != value['action_id'] or 'driver_cut_key' in checkpoint:
            raise DataflowError('FENCED', 'Kernel capture requires its original registered work')
        from demiflow.execution.contracts.local_boundary import decode_checkpoint_capture_binding
        root, _ = journal._checkpoint_root(db, actual['fence'], cut_key, checkpoint['bounds'])
        raw_capture = db.execute('SELECT document FROM runtime_sources WHERE action_id=? AND checkpoint_cut_key=?',
            (checkpoint['checkpoint_capture_id'],cut_key)).fetchone()[0]
        capture = decode_checkpoint_capture_binding(raw_capture.encode(), bounds=checkpoint['bounds'])
        unit = next((u for u in root['logical_units'] if u['unit_id'] == capture['unit_id']), None)
        if (unit is None or unit['stage_id'] != value['stage_id']
                or root['plan_id'] != value['plan_id'] or root['plan_revision'] != value['plan_revision']):
            raise DataflowError('FENCED', 'Kernel capture differs from the original sealed stage')
    old = db.execute('SELECT kernel_scope_document FROM runtime_dataflow_staging WHERE reservation_id=?',
                     (reservation_id,)).fetchone()
    if old is not None:
        check(db, reservation_id, value)
        return context.raw
    admit(db, value, size)
    return context.raw


def check(db, reservation_id, scope, *, reconcile=False):
    """Retries preserve attribution; only original physical reconciliation omits it."""
    row = db.execute('SELECT kernel_scope_document FROM runtime_dataflow_staging WHERE reservation_id=?',
                     (reservation_id,)).fetchone()
    if row is None:
        if scope is not None:
            raise DataflowError('FENCED', 'Kernel operation has no original staging admission')
        return None
    if scope is None and (row[0] is None or reconcile):
        return None
    from dataclasses import fields
    from demiflow.execution.contracts.kernel_spill import KernelSpillScope
    # Compare to the already authenticated closed value without copying an
    # untrusted caller tree or loading a complete physical plan in this txn.
    if type(scope) is KernelSpillScope:
        scope = {field.name: getattr(scope, field.name) for field in fields(scope)}
    value = json.loads(row[0]) if row[0] is not None else None
    if scope != value and not (reconcile and scope is None):
        raise DataflowError('FENCED', 'Staging operation changed its original kernel scope')
    return value


# Iterate the original unique physical object rows; EXISTS neither copies all
# staging identities nor counts a deduplicated publication twice.
_OBJECTS = """
 SELECT o.store_id,o.digest,o.charge_id,o.bytes FROM runtime_dataflow_objects o
 WHERE EXISTS (SELECT 1 FROM runtime_dataflow_staging s
 JOIN runtime_dataflow_settlements d USING(reservation_id)
 WHERE s.kernel_scope_id=? AND d.store_id=o.store_id AND d.digest=o.digest)
"""


def captured(db, scope_id, bounds):
    """Count unique scoped objects held by original capture/recovery closures."""
    from demiflow.execution.contracts.record_codec import admit_workspace
    # SQLite's distinct recursive frontier is also resident memory. Charge its
    # full recorded upper bound before asking SQLite to construct it.
    count = sum(db.execute('SELECT count(*) FROM ' + table).fetchone()[0] for table in (
        'runtime_artifact_closures', 'runtime_artifact_closure_dependencies'))
    admit_workspace(32768 + 1024 * count, bounds)
    return db.execute("""
      WITH RECURSIVE captured(operation_id) AS (
        SELECT operation_id FROM runtime_artifact_closures
        WHERE status='complete' AND (pending_commit_id IS NOT NULL OR recovery_role='material')
        UNION
        SELECT d.dependency_id FROM captured p
        JOIN runtime_artifact_closure_dependencies d ON d.operation_id=p.operation_id
        JOIN runtime_artifact_closures c ON c.operation_id=d.dependency_id
        WHERE c.closure_state='live' AND c.closure_revision=d.dependency_revision
      )
      SELECT coalesce(sum(o.bytes),0) FROM (""" + _OBJECTS + """) o WHERE
        EXISTS (SELECT 1 FROM runtime_dataflow_staging s
          JOIN runtime_dataflow_settlements d USING(reservation_id)
          WHERE s.kernel_scope_id=? AND (s.checkpoint_cut_key IS NOT NULL OR s.operator_candidate_id IS NOT NULL)
            AND d.store_id=o.store_id AND d.digest=o.digest)
        OR EXISTS (SELECT 1 FROM runtime_artifact_closure_members m
          JOIN captured c ON c.operation_id=m.operation_id
          WHERE m.store_id=o.store_id AND m.digest=o.digest)
    """, (scope_id, scope_id)).fetchone()[0]


def usage(db, scope, *, bounds=None):
    """Project overlapping holding categories and the original unique charge."""
    scope_id = scope['scope_id']
    pending = db.execute("SELECT coalesce(sum(r.amount),0),coalesce(sum(CASE WHEN s.checkpoint_cut_key IS NOT NULL OR s.operator_candidate_id IS NOT NULL "
        "THEN r.amount ELSE 0 END),0) FROM runtime_dataflow_staging s "
        "JOIN runtime_reservations r ON r.reservation_id=s.reservation_id AND r.name='artifact_staging_bytes' "
        "WHERE s.kernel_scope_id=? AND NOT EXISTS "
        "(SELECT 1 FROM runtime_dataflow_settlements d WHERE d.reservation_id=s.reservation_id)",
        (scope_id,)).fetchone()
    stable = db.execute('SELECT coalesce(sum(bytes),0) FROM (' + _OBJECTS + ')',
        (scope_id,)).fetchone()[0]
    capture = captured(db, scope_id, bounds) if bounds is not None else 0
    revision = db.execute('SELECT revision FROM runtime_kernel_spill_revision WHERE singleton=1').fetchone()[0]
    values = dict(revision=revision, staging_bytes=pending[0], stable_bytes=stable,
                  capture_bytes=pending[1]+capture, unknown_bytes=pending[0], charged_bytes=pending[0]+stable)
    if any(type(n) is not int or not 0 <= n < 2**63 for n in values.values()):
        raise DataflowError('INVALID_CONTRACT', 'Original kernel spill quantities exceed int63')
    # Until settle, the original journal cannot prove that the writer exited;
    # unknown overlaps staging. Neither category independently charges bytes.
    return MappingProxyType(values)


def admit(db, scope, delta):
    """Reject growth above the sealed kernel cap without modifying any ledger."""
    if scope is not None and usage(db, scope)['charged_bytes'] + delta > scope['kernel_spill_bytes']:
        raise ExecutionBudgetExceeded('kernel_spill_bytes', 'Original shared kernel spill ceiling is exhausted')


def read(journal, fence, *, kernel_scope, bounds, deadline, binding=None):
    """Bounded read of original charge facts, with no new IO or execution right."""
    if type(deadline) not in (int,float) or not math.isfinite(deadline):
        raise DataflowError('INVALID_CONTRACT', 'Kernel spill query needs its original absolute deadline')
    if time.monotonic() >= deadline:
        raise DataflowError('DEADLINE_EXCEEDED', 'Kernel spill query deadline exhausted')
    from demiflow.execution.contracts.record_codec import admit_workspace
    admit_workspace(4*_MAX_SCOPE_BYTES, bounds)
    value = frozen(kernel_scope, bounds)
    if binding is not None:
        with journal._execution_read(fence) as original:
            known = original.execute('SELECT kernel_scope_document FROM runtime_dataflow_staging '
                'WHERE kernel_scope_id=? LIMIT 1', (value['scope_id'],)).fetchone()
        if known is None:
            # An unallocated scope still needs its sealed original ceiling;
            # otherwise an invented scope could masquerade as zero usage.
            prepared = prepare(journal, value, binding, read_bounds=bounds, deadline=deadline)
            del prepared  # Do not retain the decoded plan beside the SQL scan.
    with journal._execution_read(fence) as db:
        if binding is not None:
            journal._artifact_worker_origin(db, binding, cleanup=True)
            if tuple(value[k] for k in ('allocation_id', 'boot_id', 'work_id', 'assignment_epoch')) != binding[:4]:
                raise DataflowError('FENCED', 'Kernel observation changed its original work')
        db.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
        try:
            known = db.execute('SELECT kernel_scope_document FROM runtime_dataflow_staging '
                'WHERE kernel_scope_id=? LIMIT 1', (value['scope_id'],)).fetchone()
            if known is not None and known[0] != _raw(value):
                raise DataflowError('FENCED', 'Kernel spill query changed its original scope')
            result = usage(db, value, bounds=bounds)
            if time.monotonic() >= deadline:
                raise DataflowError('DEADLINE_EXCEEDED', 'Kernel spill query deadline exhausted')
            from demiflow.execution.contracts.kernel_spill import freeze_spill_usage
            return freeze_spill_usage(result, bounds=bounds)
        except sqlite3.OperationalError:
            if time.monotonic() >= deadline:
                raise DataflowError('DEADLINE_EXCEEDED', 'Kernel spill query deadline exhausted') from None
            raise
        finally:
            db.set_progress_handler(None, 0)
