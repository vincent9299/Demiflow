"""Narrow physical loading purpose on the original worker authorization row.

13 validates the projection; 03 retains its typed closure and passes the same
coordinator/image/carriers here. No business state is read or authorized here.
"""
from dataclasses import replace
import hashlib
import time

from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_codec import runtime_scope_id, worker_rpc_id
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document, identity


def _deadline(service):
    run = service._action.context
    return min(time.monotonic()+service._bounds.timeout_ms/1000,
               run.started+run.limits['timeout_s'], time.monotonic()+run.deadline-time.time())


def _check_time(deadline):
    if time.monotonic() >= deadline:
        raise DataflowError('DEADLINE_EXCEEDED', 'Original restore index loading deadline exhausted')


def _loading(value, *, open_required=True):
    if (value is None or not value['program_loading'] or value['business_enabled']
            or value['work_id'] is not None or open_required and value.get('restore_index_closed', False)):
        raise DataflowError('FENCED', 'Restore index requires the original physical loading purpose')


def _generation(service, db, binding):
    """The original latest ACK and sealed plan remain the only authority."""
    action = service._action.action_id
    # Read only the bounded original identity, never retain a full seal in an
    # index RPC's small control hold. This is M15's own source row, not host SQL.
    from .run_reader import _text_column
    fields = ('schema','run_id','action_id','plan_id')
    row = db.execute('SELECT '+','.join(_text_column("json_extract(document,'$."+key+"')",128)
        for key in fields)+' FROM runtime_sources WHERE action_id=?',
        (action+'-dataflow-sealed',)).fetchone()
    seal = dict(zip(fields,row)) if row is not None else None
    commit = db.execute('SELECT commit_id,status FROM runtime_commits WHERE action_id=? '
                        'ORDER BY sequence DESC LIMIT 1', (action,)).fetchone()
    if (seal is None or seal.get('schema') not in {'demiflow.dataflow_seal.v3','demiflow.dataflow_seal.v4'}
            or (seal.get('run_id'),seal.get('action_id'),seal.get('plan_id')) !=
               (binding['run_id'],binding['action_id'],binding['plan_id'])
            or (binding['run_id'],binding['action_id']) != (service._action.context.ref.run_id,action)
            or commit != (binding['commit_id'],'acked')):
        raise DataflowError('FENCED', 'Restore index lost its original latest ACK or sealed plan')


def bind(service, lease, *, coordinator, image, image_ref, restore_refs, index_ref):
    """Trusted driver port; rerun 13's public proof, never trust a worker index."""
    from demiflow.execution.contracts.restore_index import (
        encode_restore_index, restore_index_binding, restore_index_format_bound)
    from demiflow.execution.contracts.control_memory import owned_control_memory
    from demiflow.execution.contracts.record_codec import admit_workspace
    deadline = _deadline(service)
    _check_time(deadline)
    # Original provider reads happen outside the journal SQL write transaction.
    with service._lock:
        service._check_model_admission()
        current = service._leases.get(lease.allocation_id)
        if current is None or replace(current,expires_at_ms=lease.expires_at_ms) != lease:
            raise DataflowError('FENCED', 'Restore index has no original physical lease')
        _loading(service._worker_binding(lease.allocation_id), open_required=False)
    index = coordinator.project_restore_index(image,image_ref=image_ref,restore_refs=restore_refs)
    _check_time(deadline)
    retained = owned_control_memory((image,image_ref,restore_refs,index,index_ref),
                                   maximum=service._bounds.max_resident_bytes, unique=True)
    proof = restore_index_format_bound(index,bounds=service._bounds)
    admit_workspace(proof['load_peak_bytes'],service._bounds,retained=retained)
    raw = encode_restore_index(index,bounds=service._bounds)
    if len(raw) != index_ref.size_bytes or hashlib.sha256(raw).hexdigest() != index_ref.digest:
        raise DataflowError('FENCED', 'Saved restore index differs from the original 13 projection')
    binding = restore_index_binding(index,index_ref=index_ref,bounds=service._bounds)
    del raw,index
    value = identity(thaw_json(binding))
    with service._lock,service._journal.execution_guard(service._fence) as db:
        _check_time(deadline)
        service._check_model_admission()
        current = service._leases.get(lease.allocation_id)
        if current is None or replace(current,expires_at_ms=lease.expires_at_ms) != lease:
            raise DataflowError('FENCED', 'Restore index lost its physical lease during verification')
        original = service._worker_binding(lease.allocation_id,db=db)
        _loading(original, open_required=False)
        _generation(service,db,binding)
        previous = original.get('restore_index')
        if previous is not None and previous != value and not original.get('restore_index_closed', False):
            raise DataflowError('CAPACITY_PENDING', 'Original index loading IO must retire before replacing its binding')
        if previous != value:
            revision = original.pop('revision')
            original['restore_index'] = value
            original['restore_index_closed'] = False
            # Retain only its exact digest. Original worker-row consumers keep
            # their bounded metadata reads even with long valid artifact keys.
            encoded = document(original,min(4096,service._bounds.max_control_bytes)).decode()
            db.execute('UPDATE runtime_worker_bindings SET revision=?,document=? WHERE allocation_id=?',
                       (revision+1,encoded,lease.allocation_id))
    return binding


def retire(service, lease, *, binding):
    """Trusted driver reports original installation/IO exit, including cleanup.

    03 calls only after 08/09's receipt for this exact binding proves all reads
    exited. Unknown receipt/IO keeps the purpose and original material holds.
    This retires read permission only; installed metadata/material remain owned
    by their original instance/work lifetimes and are not refunded here.
    """
    from demiflow.execution.contracts.restore_index import freeze_restore_index_binding
    value = identity(thaw_json(freeze_restore_index_binding(binding, bounds=service._bounds)))
    with service._lock, service._journal.execution_guard(service._fence) as db:
        current = service._leases.get(lease.allocation_id)
        if current is None or replace(current, expires_at_ms=lease.expires_at_ms) != lease:
            raise DataflowError('FENCED', 'Index retirement lost its original physical lease')
        original = service._worker_binding(lease.allocation_id, db=db)
        if original is None or original.get('restore_index') != value:
            raise DataflowError('FENCED', 'Index retirement differs from the original authenticated binding')
        if any(event.allocation_id == lease.allocation_id and event.boot_id == lease.boot_id
               and event.kind == 'check_grant' and event.payload is not None and event.payload.get('purpose') == 'restore_index'
               for event in service._pending_payloads.values()):
            raise DataflowError('CAPACITY_PENDING', 'Original restore authorization RPC has not retired')
        if not original.get('restore_index_closed', False):
            revision = original.pop('revision')
            original['restore_index_closed'] = True
            db.execute('UPDATE runtime_worker_bindings SET revision=?,document=? WHERE allocation_id=?',
                (revision+1, document(original, min(4096, service._bounds.max_control_bytes)).decode(), lease.allocation_id))


def authorize(service,event,payload,binding,db):
    from demiflow.execution.contracts.restore_index import freeze_restore_index_binding
    if set(payload) != {'purpose','restore_index'} or payload['purpose'] != 'restore_index':
        raise DataflowError('INVALID_CONTRACT', 'Unknown physical read purpose')
    _loading(binding)
    _check_time(_deadline(service))
    service._check_model_admission()
    value = freeze_restore_index_binding(payload['restore_index'],bounds=service._bounds)
    if binding.get('restore_index') != identity(thaw_json(value)):
        raise DataflowError('FENCED', 'Physical read is outside its original restore index')
    expected = worker_rpc_id(run_id=event.run_id,action_id=service._action.action_id,
        attempt=event.attempt,fence=event.fence,allocation_id=event.allocation_id,boot_id=event.boot_id,
        work_id=None,assignment_epoch=None,kind='check_grant',payload=payload)
    if (event.work_id is not None or event.assignment_epoch is not None or event.payload_ref is not None
            or event.controller_epoch != event.attempt or event.operation_id != expected
            or event.scope_id != runtime_scope_id(value['plan_id'],event.attempt)
            or event.plan_revision != value['plan_revision']):
        raise DataflowError('FENCED', 'Restore read differs from its original physical identity')
    _generation(service,db,value)
