"""Resume an ACKed active work in its original scope after the prior real exit.

The same producer table preserves every birth and transfer. No new scope,
physical refund, completion, or source range is manufactured here.
"""
from dataclasses import asdict
import json

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.errors import ExecutionBudgetExceeded
from demiflow.execution.contracts.recovery_contract import document


def _cursor_document(cursor):
    from demiflow.execution.contracts.dataflow import thaw_json
    return dict(split_id=cursor.split_id, offset=thaw_json(cursor.offset), next_sequence=cursor.next_sequence,
        end_of_input=cursor.end_of_input, lease_ref=None if cursor.lease_ref is None else asdict(cursor.lease_ref),
        pending_refs=[asdict(ref) for ref in cursor.pending_refs])


def prepare_resume(journal, action, scope, physical, binding, proposal):
    """Read the current ACK only when the original stage has another birth."""
    from .recovery_generations import current, _read_image
    origin = json.dumps(binding[:4], separators=(',', ':'))
    with journal._connection() as db:
        row = db.execute('SELECT document FROM runtime_worker_bindings WHERE allocation_id=?', (binding[0],)).fetchone()
        registered = json.loads(row[0]) if row else {}
        stage = next((s for s in physical.stages if registered.get('partition_id') in s.partitions), None)
        if stage is None:
            raise DataflowError('FENCED', 'Resume producer lacks its original stage binding')
        previous = db.execute('SELECT worker_origin,owner,status,transfer_operation_id,birth_index '
            'FROM runtime_artifact_scope_producers WHERE scope_id=? AND stage_id=? '
            'ORDER BY birth_index DESC LIMIT 1', (scope, stage.stage_id)).fetchone()
        if previous is None or previous[0] == origin or previous[2] == 'unassigned':
            return None
        generation = current(db, action)
        if generation is None:
            return None
        prepared = db.execute("SELECT prepared FROM runtime_commits WHERE commit_id=? AND action_id=? AND status='acked'",
            (generation['confirmed_commit_id'], action)).fetchone()
    decoded = _read_image(journal, action, generation['confirmed_commit_id'], json.loads(prepared[0]))
    if decoded is None:
        return None
    image = decoded[0]
    domain, split, chunk = (proposal[name] for name in ('domain_id', 'split_ordinal', 'chunk_ordinal'))
    frontier = image.chunk_frontiers.get(domain)
    if frontier is None or (split, chunk) < frontier.released_position:
        return None
    work = image.cut.work_specs.get(binding[2])
    if work is not None:
        contribution = next((c for c in image.contributions if c.work_id == binding[2]), None)
        if (contribution is None or contribution.completion_ref is not None
                or contribution.local_boundary_ref is None):
            return None
    else:
        # Ready work was not executing at the cut. It resumes from its exact
        # retained inputs, never from an invented active contribution or from
        # a completed/consumed result downgraded back to ready.
        work = next((w for w in frontier.ready_work if w.work_id == binding[2]), None)
        if work is None or not work.input_refs or any(ref not in decoded[2] for ref in work.input_refs):
            return None
    if work.stage_id != stage.stage_id or work.partition_id != registered['partition_id']:
        return None
    if work.chunk is not None:
        original = work.chunk
    else:
        original = next((v for v in frontier.building_chunks if
            (v.split_ordinal, v.chunk_ordinal) == (split, chunk)
            and v.start_cursor.split_id in work.source_split_ids), None)
    if (original is None or (original.domain_id, original.split_ordinal, original.chunk_ordinal) != (domain, split, chunk)
            or document(_cursor_document(original.start_cursor)) != document(proposal['start'])
            or json.loads(previous[0])[2] != work.work_id):
        return None
    # An interrupted active producer is retired by its existing cleanup owner,
    # using actual 08 exit evidence. Never infer exit from a newer fence.
    if previous[2] != 'retired':
        from .chunk_custody import retire
        retire(journal, registered['fence'], scope, owner=previous[1],
               transfer_operation_id=previous[3], binding=None)
    return dict(generation=generation, previous_birth=previous[4], work_id=work.work_id,
                stage_id=stage.stage_id, scope_id=scope)


def adopt_resume(journal, db, context, *, scope_id, stage_id, origin, owner):
    """Atomically append one admitted birth; old receipts and physical U stay."""
    from .recovery_generations import current
    from .chunk_custody import _cleanup
    from .chunk_scopes import unused
    proof = context.resume
    if (proof is None or proof['scope_id'] != scope_id or proof['stage_id'] != stage_id
            or proof['work_id'] != json.loads(origin)[2]
            or current(db, context.action_id) != proof['generation']):
        raise DataflowError('FENCED', 'Chunk producer birth requires its exact current active ACK')
    scope = db.execute('SELECT status,peak_bytes,unused_bytes,ceiling FROM runtime_artifact_scopes WHERE scope_id=?',
                       (scope_id,)).fetchone()
    if scope is None or scope[0] not in ('building', 'sealed', 'closed'):
        raise DataflowError('FENCED', 'A settled scope cannot acquire a new producer birth')
    maximum = context.physical.bounds.max_pending_events
    births = db.execute('SELECT worker_origin,status,birth_index FROM runtime_artifact_scope_producers '
        'WHERE scope_id=? AND stage_id=? ORDER BY birth_index LIMIT ?', (scope_id, stage_id, maximum + 1)).fetchall()
    if not births or len(births) >= maximum or births[-1][2] != proof['previous_birth']:
        raise DataflowError('FENCED', 'Original producer birth changed or exceeds its control bound')
    if any(status != 'retired' or not _cleanup(journal, db, old) for old, status, _ in births):
        raise DataflowError('FENCED', 'Original producer has not physically exited before resume')
    if (db.execute('SELECT 1 FROM runtime_dataflow_staging s LEFT JOIN runtime_dataflow_settlements d '
            'USING(reservation_id) WHERE s.allocation_scope_id=? AND d.reservation_id IS NULL LIMIT 1', (scope_id,)).fetchone()
            or db.execute("SELECT 1 FROM runtime_dataflow_gc WHERE allocation_scope_id=? AND status!='done' LIMIT 1",
                          (scope_id,)).fetchone()):
        raise DataflowError('FENCED', 'Original scope still has unsettled staging or GC')
    if scope[0] == 'closed':
        # Deduplicate physical objects, including still-needed old recovery or
        # publication owners. They keep U; only the unused part of original L
        # is re-established. Preserve the original remaining P separately.
        held = db.execute('SELECT coalesce(sum(o.bytes),0) FROM runtime_dataflow_objects o WHERE EXISTS '
            '(SELECT 1 FROM runtime_artifact_scope_members m WHERE m.scope_id=? AND m.store_id=o.store_id '
            'AND m.digest=o.digest AND m.status!=\'removed\')', (scope_id,)).fetchone()[0]
        remaining = max(0, scope[1] - held)
        ceiling = min(scope[3], json.loads(db.execute('SELECT document FROM runtime_identity').fetchone()[0])['limits']['max_scratch_bytes'])
        from .checkpoint_plans import remaining as checkpoint_remaining
        if journal._storage_usage(db) + unused(db) + checkpoint_remaining(db) + remaining > ceiling:
            raise ExecutionBudgetExceeded('max_scratch_bytes', 'Original run cannot readmit its ACKed chunk responsibility')
        db.execute("UPDATE runtime_artifact_scopes SET status='sealed',unused_bytes=?,revision=revision+1 WHERE scope_id=?",
                   (remaining, scope_id))
    db.execute('INSERT INTO runtime_artifact_scope_producers '
        '(scope_id,stage_id,worker_origin,owner,status,birth_index,resume_commit_id,resume_revision) '
        "VALUES (?,?,?,?,'live',?,?,?)", (scope_id, stage_id, origin, owner, births[-1][2] + 1,
            proof['generation']['confirmed_commit_id'], proof['generation']['revision']))
