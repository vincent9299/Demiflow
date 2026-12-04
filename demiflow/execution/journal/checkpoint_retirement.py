"""Cleanup-only retirement of original capture purposes after physical exit.

This is not a saver acknowledgement. Execution continues to use the current
fenced ``_checkpoint_root``; this driver-only path cannot grant storage or work.
The current RunContext owns the exclusive runtime lease, and every registered
capture worker must independently have its original 08 exit receipt.
"""
import json

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.local_boundary import (
    checkpoint_capture_key, checkpoint_closed_key, checkpoint_gap_capture_key,
    checkpoint_storage_key, decode_checkpoint_capture_binding,
    decode_checkpoint_storage_binding,
)
from demiflow.execution.contracts.recovery_contract import document


def _capture_exit(db, resources, root, cut_key, key, raw, bounds):
    capture = decode_checkpoint_capture_binding(raw.encode(), bounds=bounds)
    unit = next((u for u in root['logical_units'] if u['unit_id'] == capture['unit_id']), None)
    if (unit is None or (capture['cut_key'], capture['cut_id'], capture['plan_revision']) !=
            (cut_key, root['cut_id'], root['plan_revision'])):
        raise DataflowError('FENCED', 'Retired capture differs from its original cut and unit')
    coordinates = dict(plan_revision=root['plan_revision'], stage_id=unit['stage_id'],
                       partition_id=unit['partition_id'])
    if capture['role'] == 'business':
        expected = checkpoint_capture_key(cut_key, **coordinates)
    else:
        work, = capture['works']
        expected = checkpoint_gap_capture_key(cut_key, **coordinates,
            **{k: capture['gap'][k] for k in ('edge_id', 'producer_partition', 'target_partition',
                                             'route_epoch', 'downstream_boundary')},
            **{k: work[k] for k in ('work_id', 'allocation_id', 'boot_id', 'assignment_epoch')})
    if key != expected:
        raise DataflowError('FENCED', 'Retired capture key differs from its immutable registration')
    for work in capture['works']:
        # This immutable registration was checked against the actual binding
        # before capture. Its boot survives legitimate binding removal, but is
        # never a substitute for the separate actual physical exit receipt.
        if not resources.confirmed_work_exit(run_id=root['run_id'], fence=root['fence'],
                allocation_id=work['allocation_id'], boot_id=work['boot_id'],
                registered_boot=work['boot_id'], _db=db):
            return 'Original capture worker has no exact confirmed physical exit'
    # Registered completed members launched no capture thread. Their material
    # remains subject to the original commit/owner/staging guards below.
    return None


def _material_blocker(db, root, cut_key):
    if db.execute('SELECT 1 FROM runtime_dataflow_staging s WHERE s.checkpoint_cut_key=? AND NOT EXISTS '
                  '(SELECT 1 FROM runtime_dataflow_settlements d WHERE d.reservation_id=s.reservation_id) LIMIT 1',
                  (cut_key,)).fetchone():
        return 'Original checkpoint staging has not actually settled'
    if db.execute("SELECT 1 FROM runtime_dataflow_gc g JOIN runtime_dataflow_staging s "
                  "ON g.charge_id=s.reservation_id WHERE s.checkpoint_cut_key=? AND g.status!='done' LIMIT 1",
                  (cut_key,)).fetchone():
        return 'Original checkpoint physical GC has not finished'
    if db.execute("SELECT 1 FROM runtime_artifacts a WHERE checkpoint_cut_key=? AND (path LIKE '%.staging' OR "
                  "protected=0 AND NOT EXISTS (SELECT 1 FROM runtime_commits c WHERE c.commit_id=a.commit_id AND c.status='acked')) LIMIT 1",
                  (cut_key,)).fetchone():
        return 'Original checkpoint artifact publication is not confirmed'
    scopes = db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_commit_scopes'").fetchone()
    clause = 'action_id=?'
    arguments = (root['action_id'],)
    if scopes:
        clause += ' OR action_id IN (SELECT scope_id FROM runtime_commit_scopes WHERE parent_action_id=?)'
        arguments += (root['action_id'],)
    if db.execute("SELECT 1 FROM runtime_commits WHERE status!='acked' AND (" + clause + ') LIMIT 1',
                  arguments).fetchone():
        return 'Original checkpoint action has an unconfirmed commit or handoff'
    if db.execute('SELECT 1 FROM artifact_owner WHERE owner=? LIMIT 1', (root['cut_id'],)).fetchone():
        return 'Original checkpoint candidate still owns material'
    if db.execute('SELECT 1 FROM runtime_artifact_closures h WHERE owner=? AND pending_commit_id IS NOT NULL '
                  "AND NOT EXISTS (SELECT 1 FROM runtime_commits c WHERE c.commit_id=h.pending_commit_id AND c.status='acked') LIMIT 1",
                  (root['cut_id'],)).fetchone():
        return 'Original checkpoint material handoff is not confirmed'
    if db.execute("SELECT 1 FROM runtime_artifact_closures WHERE owner=? AND status!='released' LIMIT 1",
                  (root['cut_id'],)).fetchone():
        return 'Original checkpoint candidate still holds a material closure'
    return None


def cleanup(journal, fence, action_id, *, physical_digest, closed_cut_ids=()):
    """Retire proven exited purposes, preserving every actual material charge.

    ``closed_cut_ids`` is only supplied by 13.close after 03 confirms physical
    worker and Driver service shutdown. Recovery supplies none and can retire
    only older attempts after verifying their original ACK/material closure.
    Missing evidence returns a precise blocker; corrupt identity is fenced.
    """
    from demiflow.execution.hosts.run_state import RunResourceState
    from demiflow.execution.journal.checkpoint_plans import _sealed
    if type(closed_cut_ids) is not tuple or len(closed_cut_ids) > 8:
        raise DataflowError('INVALID_CONTRACT', 'Cleanup requires bounded original closed candidates')
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    sealed_plan = load_execution_plan(journal.directory, action_id,
        _max_carrier_bytes=journal.recovery_identity()['limits']['max_control_bytes'])
    physical = sealed_plan.get('physical')
    if physical is None or physical.plan_id != physical_digest:
        raise DataflowError('FENCED', 'Checkpoint cleanup lacks its original sealed physical plan')
    bounds, facts = physical.bounds, sealed_plan['facts']
    if physical.checkpoint_storage_bytes is None:
        plan_key = plan_raw = None
    else:
        plan_key, plan_raw, facts, bounds = _sealed(journal, action_id, physical_digest)
    resources = RunResourceState(journal)
    retired, blocked = [], []
    with journal.execution_guard(fence) as db:
        sealed = db.execute('SELECT document FROM runtime_sources WHERE action_id=?',
                            (action_id + '-dataflow-sealed',)).fetchone()
        plan = (db.execute('SELECT document FROM runtime_sources WHERE action_id=? AND checkpoint_plan_key=?',
                          (plan_key, plan_key)).fetchone() if plan_key is not None else None)
        if (sealed is None or json.loads(sealed[0]) != facts
                or plan_key is not None and plan != (plan_raw,)):
            raise DataflowError('FENCED', 'Checkpoint cleanup differs from its original admitted sealed plan')
        attempt, actual_fence = db.execute('SELECT attempt,fence FROM runtime_owner').fetchone()
        run_id = json.loads(db.execute('SELECT document FROM runtime_identity').fetchone()[0])['run_id']
        if actual_fence != fence:
            raise DataflowError('FENCED', 'Checkpoint cleanup requires the current exclusive run owner')
        limit = min(bounds.max_control_bytes, bounds.max_state_bytes)
        # Preflight aggregate bytes before loading/copying any purpose documents.
        where = "action_id=checkpoint_cut_key AND json_extract(document,'$.action_id')=?"
        count, size = db.execute('SELECT count(*),coalesce(sum(length(CAST(document AS BLOB))),0) '
                                'FROM runtime_sources WHERE ' + where, (action_id,)).fetchone()
        if count > min(bounds.max_pending_events, 64) or size > limit:
            raise DataflowError('BUDGET_EXCEEDED', 'Checkpoint cleanup roots exceed their original metadata bound')
        roots = db.execute('SELECT action_id,document,checkpoint_plan_key FROM runtime_sources WHERE ' + where,
                           (action_id,)).fetchall()
        for cut_key, raw, associated_plan in roots:
            root = decode_checkpoint_storage_binding(raw.encode(), bounds=bounds)
            if ((root['run_id'], root['action_id'], root['plan_id'], root['physical_digest'],
                 root['plan_revision'], root['reserved_bytes']) !=
                    (run_id, action_id, physical.plan_id, physical.plan_id,
                     physical.plan_revision, physical.checkpoint_storage_bytes)
                    or associated_plan != plan_key or cut_key != checkpoint_storage_key(action_id, root['cut_id'])
                    or root['reserved_bytes'] is None and root['schema'] != 'demiflow.checkpoint_storage.v2'
                    or root['attempt'] > attempt or root['attempt'] == attempt and root['fence'] != fence):
                raise DataflowError('FENCED', 'Cleanup purpose differs from its original run, attempt or physical plan')
            closed_key = checkpoint_closed_key(action_id, root['cut_id'])
            marker = db.execute('SELECT document FROM runtime_sources WHERE action_id=? AND checkpoint_cut_key=?',
                                (closed_key, cut_key)).fetchone()
            if marker is not None and json.loads(marker[0]) != {'cut_id': root['cut_id']}:
                raise DataflowError('FENCED', 'Checkpoint closed marker changed')
            if root['attempt'] == attempt and (root['cut_id'] not in closed_cut_ids or marker is None):
                blocked.append((root['cut_id'], 'Current checkpoint Driver has not confirmed physical closure'))
                continue
            count, size = db.execute('SELECT count(*),coalesce(sum(length(CAST(document AS BLOB))),0) '
                'FROM runtime_sources WHERE checkpoint_cut_key=?', (cut_key,)).fetchone()
            if count > bounds.max_pending_events + 1 or size + (128 if marker is None else 0) > limit:
                raise DataflowError('BUDGET_EXCEEDED', 'Checkpoint cleanup capture metadata exceeds its original bound')
            captures = db.execute('SELECT action_id,document FROM runtime_sources WHERE checkpoint_cut_key=? '
                                  'AND action_id NOT IN (?,?)', (cut_key, cut_key, closed_key)).fetchall()
            reason = None
            for key, binding in captures:
                reason = _capture_exit(db, resources, root, cut_key, key, binding, bounds)
                if reason is not None:
                    break
            reason = reason or _material_blocker(db, root, cut_key)
            if reason is not None:
                blocked.append((root['cut_id'], reason))
                continue
            if marker is None:
                db.execute('INSERT INTO runtime_sources(action_id,document,checkpoint_cut_key) VALUES (?,?,?)',
                           (closed_key, document({'cut_id': root['cut_id']}).decode(), cut_key))
            row = db.execute("SELECT amount FROM runtime_reservations WHERE name='artifact_staging_bytes' AND reservation_id=?",
                             (cut_key,)).fetchone()
            if root['reserved_bytes'] is None:
                if row is not None:
                    raise DataflowError('FENCED', 'Unreserved capture acquired an unrelated P reservation')
                db.execute('DELETE FROM runtime_sources WHERE checkpoint_cut_key=?', (cut_key,))
                retired.append(root['cut_id'])
                continue
            if row is None or not 0 <= row[0] <= root['reserved_bytes']:
                raise DataflowError('INVALID_CONTRACT', 'Cleanup purpose lost its original unused P reservation')
            remaining = row[0]
            if db.execute('SELECT 1 FROM runtime_actions WHERE action_id=? AND result IS NULL', (action_id,)).fetchone():
                target = db.execute("SELECT amount FROM runtime_reservations WHERE name='artifact_staging_bytes' AND reservation_id=?",
                                    (plan_key,)).fetchone()
                if target is None or target[0] + remaining > root['reserved_bytes']:
                    raise DataflowError('INVALID_CONTRACT', 'Cleanup would exceed the original sealed plan P')
                db.execute("UPDATE runtime_reservations SET amount=amount+? WHERE name='artifact_staging_bytes' AND reservation_id=?",
                           (remaining, plan_key))
            else:
                db.execute("UPDATE runtime_budgets SET consumed=consumed-? WHERE name='artifact_staging_bytes'", (remaining,))
            db.execute("DELETE FROM runtime_reservations WHERE name='artifact_staging_bytes' AND reservation_id=?", (cut_key,))
            db.execute('DELETE FROM runtime_sources WHERE checkpoint_cut_key=?', (cut_key,))
            if db.execute('SELECT 1 FROM runtime_actions WHERE action_id=? AND result IS NOT NULL', (action_id,)).fetchone():
                from demiflow.execution.journal.checkpoint_plans import release
                release(journal, db, action_id)
            retired.append(root['cut_id'])
        journal._storage_usage(db)
    return {'retired': tuple(retired), 'blocked': tuple(blocked)}
