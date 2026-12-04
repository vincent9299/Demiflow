"""Complete original chunk custody after the real work-local exit boundary."""
from demiflow.execution.contracts.dataflow import ArtifactRef, ArtifactCommand, ArtifactReply, WorkCompletion
from demiflow.execution.contracts.dataflow_codec import compute_chunk_allocation_scope_id
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity


def release_chunk_completion(executor, binding, runner, completion_ref, receipt):
    """Retire the original producer root, never its live instance peer body.

    The same journal transaction checks complete receiving custody. It alone
    releases the producer closure and scope role. Memory holds no chunk disk
    scope; its accepted digest cannot release transport or domain W.
    """
    work, epoch = binding
    policy = executor._physical.chunk_policies.get(work.chunk.domain_id)
    if policy is None or runner._work_binding != binding:
        raise DataflowError('FENCED', 'Chunk retirement lost its original work')
    pending = runner._pending_completion_ref
    if policy.handoff_mode == 'memory_incremental':
        if (type(pending) is not WorkCompletion or type(completion_ref) is not str
                or completion_ref != runner._pending_completion_digest or receipt is not None):
            raise DataflowError('FENCED', 'Memory retirement differs from original completion bytes')
        for ref in pending.sinks.values():
            reply = executor._services.store.release_closure(ref, owner=runner._completion_owner)
            if reply.present is not None or reply.charged_bytes != 0:
                raise DataflowError('UNKNOWN_EFFECT', 'Final chunk output custody has not left its original work')
        return
    assignment, services = executor.assignment, executor._services
    scope = compute_chunk_allocation_scope_id(assignment.run_id, assignment.action_id,
        work.chunk.domain_id, work.chunk.split_ordinal, work.chunk.chunk_ordinal)
    if (type(pending) is not ArtifactRef or completion_ref != pending or receipt is None
            or getattr(services.store, '_allocation_scope_id', None) != scope):
        raise DataflowError('FENCED', 'Durable retirement lacks its original scope and completed custody')
    operation = identity(['work-chunk-retire-v1', scope, work.work_id, epoch, receipt])
    reply = services.journal.artifact(ArtifactCommand(operation, 'retire_scope', None,
        runner._completion_owner, 0, allocation_scope_id=scope, transfer_operation_id=receipt))
    if (type(reply) is not ArtifactReply or reply.operation_id != operation
            or reply.present is not None or reply.charged_bytes != 0):
        raise DataflowError('UNKNOWN_EFFECT', 'Chunk retirement lacks its original completed reply')
