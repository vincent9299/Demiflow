"""Original logical release proof for an inline chunk; no physical refund."""
from dataclasses import dataclass
from hashlib import sha256
import json

from demiflow.execution.contracts.dataflow_errors import DataflowError


@dataclass(frozen=True)
class _MemoryRelease:
    facts: object
    partition_id: str
    completion_digest: str
    sinks: tuple


def prepare_memory_release(journal, *, bounds, completion, completion_digest,
                           run_id, action_id, attempt, fence, allocation_id, boot_id,
                           work_id, assignment_epoch, released_event):
    """Recheck current sealed identity and the same authenticated exit event.

    The bounded DTO is only an input to these checks. It is never persisted,
    turned into an artifact, or treated as evidence that a peer body is gone.
    """
    from demiflow.execution.contracts.dataflow import WorkCompletion, WorkerEvent, PartitionWork
    from demiflow.execution.contracts.dataflow_codec import encode_wire
    from demiflow.execution.contracts.chunk_work import validate_chunk_work
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    if type(completion) is not WorkCompletion or completion.chunk is None or type(released_event) is not WorkerEvent:
        raise DataflowError('FENCED', 'Memory release requires original completion and actual exit event')
    current = (run_id, action_id, attempt, fence, allocation_id, boot_id, work_id, assignment_epoch)
    if tuple(getattr(completion, key) for key in ('run_id', 'action_id', 'attempt', 'fence',
            'allocation_id', 'boot_id', 'work_id', 'assignment_epoch')) != current:
        raise DataflowError('FENCED', 'Inline completion differs from current original work birth')
    if (released_event.schema != 'demiflow.dataflow_event.v5' or released_event.kind != 'work_released'
            or released_event.payload_ref is not None or released_event.controller_epoch != attempt
            or tuple(getattr(released_event, key) for key in ('run_id', 'attempt', 'fence', 'allocation_id',
                'boot_id', 'work_id', 'assignment_epoch')) != (run_id, attempt, fence, allocation_id,
                    boot_id, work_id, assignment_epoch)
            or released_event.payload != {'completion_ref': None, 'completion_digest': completion_digest}):
        raise DataflowError('FENCED', 'Memory release lacks its exact original exit event')
    # Explicit v6 validation includes nested roots and full work identity.
    raw = encode_wire(completion, type_name='WorkCompletion', bounds=bounds)
    if sha256(raw).hexdigest() != completion_digest:
        raise DataflowError('FENCED', 'Inline completion differs from its original encoded digest')
    sealed = load_execution_plan(journal.directory, action_id, _max_carrier_bytes=bounds.max_control_bytes)
    physical = sealed.get('physical')
    if (physical is None or (completion.plan_id, completion.plan_revision) != (physical.plan_id, physical.plan_revision)
            or released_event.plan_revision != physical.plan_revision):
        raise DataflowError('FENCED', 'Memory completion differs from its current sealed plan')
    work = PartitionWork('demiflow.partition_work.v1', work_id, completion.stage_id,
        completion.partition_id, (), (completion.chunk.input_ref,), completion.chunk)
    policy = validate_chunk_work(work, action_id=action_id, plan_revision=physical.plan_revision,
        stages=physical.stages, splits=physical.splits, policies=physical.chunk_policies, bounds=bounds)
    if (policy.handoff_mode != 'memory_incremental' or len(raw) > policy.max_chunk_metadata_bytes
            or completion.sources or completion.operator_states or completion.effects):
        raise DataflowError('FENCED', 'Inline completion differs from its proved independent memory domain')
    return _MemoryRelease(sealed['facts'], completion.partition_id, completion_digest,
                          tuple(completion.sinks.values()))


def check_memory_release(db, proof, *, action_id, partition_id, completion_digest):
    """Within the original release transaction, recheck plan and real sink custody."""
    from dataclasses import asdict
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.execution.contracts.recovery_contract import document
    marker = db.execute('SELECT document FROM runtime_sources WHERE action_id=?',
                        (action_id + '-dataflow-sealed',)).fetchone()
    if (type(proof) is not _MemoryRelease or marker is None or json.loads(marker[0]) != proof.facts
            or proof.partition_id != partition_id or proof.completion_digest != completion_digest):
        raise DataflowError('FENCED', 'Memory work release changed before its original transaction')
    for ref in proof.sinks:
        if type(ref) is not ArtifactRef:
            raise DataflowError('FENCED', 'Final memory output lacks its actual durable root')
        root = document(asdict(ref)).decode()
        candidates = db.execute("SELECT operation_id FROM runtime_artifact_closures c WHERE root_document=? "
                "AND worker_origin IS NULL AND status='complete' AND member_count>0 "
                "AND (closure_role='material' OR closure_role IS NULL) LIMIT 16385", (root,)).fetchall()
        from .artifact_closures import complete
        if len(candidates) > 16384 or not any(complete(db, op) for (op,) in candidates):
            raise DataflowError('FENCED', 'Final memory output has no complete original driver custody')
