"""Narrow original completed-work material purpose; never business authority."""
import json

from demiflow.execution.contracts.dataflow_errors import DataflowError


def completed_owner(proof, *, root, unit, bounds):
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.execution.contracts.dataflow_codec import decode_wire_document, compute_chunk_work_id, wire_digest
    if proof['kind'] != 'inline':
        return None
    value = decode_wire_document(thaw_json(proof['value']), type_name='WorkCompletion', bounds=bounds)
    if value.chunk is None:
        return None  # Original whole completion registration gains no material purpose.
    expected = (root['run_id'], root['action_id'], root['attempt'], root['fence'], root['plan_id'],
                root['plan_revision'], unit['stage_id'], unit['partition_id'])
    if (tuple(getattr(value, key) for key in ('run_id', 'action_id', 'attempt', 'fence', 'plan_id',
            'plan_revision', 'stage_id', 'partition_id')) != expected or value.chunk is None
            or value.sources or value.operator_states or value.effects
            or wire_digest(value, 'WorkCompletion', bounds) != proof['digest']
            or value.work_id != compute_chunk_work_id(root['action_id'], root['plan_revision'],
                unit['stage_id'], unit['partition_id'], value.chunk.domain_id,
                value.chunk.split_ordinal, value.chunk.chunk_ordinal)):
        raise DataflowError('FENCED', 'Completed capture changed its original cut, unit or completion identity')
    return value


def check_completed_birth(db, completion, *, action_id, fence, digest):
    row = db.execute('SELECT document FROM runtime_worker_bindings WHERE allocation_id=?',
                     (completion.allocation_id,)).fetchone()
    current = json.loads(row[0]) if row else {}
    released = current.get('last_released') or {}
    if ((current.get('action_id'), current.get('boot_id'), current.get('fence')) !=
            (action_id, completion.boot_id, fence)
            or type(released.get('assignment_epoch')) is not int
            or released['assignment_epoch'] < completion.assignment_epoch
            or released['assignment_epoch'] == completion.assignment_epoch and
                (released.get('work_id'), released.get('completion_ref')) != (completion.work_id, digest)):
        raise DataflowError('FENCED', 'Completed capture lacks its original released physical birth')
    # Earlier bounded W members are authenticated by 13's immutable completion
    # registration. The latest released epoch proves this physical birth has
    # advanced past them; it does not replace their stored completion digest.


def registered_completed(capture, *, root, unit, bounds, binding, allocation_scope_id):
    allocation, boot, work, epoch, _ = binding
    if allocation_scope_id is not None:
        return None  # Inline memory completion cannot spend a durable chunk scope.
    for member in capture['completed']:
        if member['work_id'] != work:
            continue
        value = completed_owner(member['completion'], root=root, unit=unit, bounds=bounds)
        if value is not None and (value.allocation_id, value.boot_id, value.work_id, value.assignment_epoch) == (
                allocation, boot, work, epoch):
            return value
    return None
