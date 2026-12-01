"""Source chunk controls executed by the original business runner only."""
from demiflow.execution.contracts.chunk_control import decode_source_chunk_command
from demiflow.execution.contracts.dataflow import ArtifactRef, ArtifactCommand, ArtifactReply, thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.sources.source_readers import SourceChunkReader


def receive_source_chunk(runner, command):
    """Apply original custody before discarding 05 state; release W separately.

    The current W plus one most recently consumed receipt per split bounds
    duplicate handling. Epoch and full-description conflicts always reject.
    No RPC or source operation is performed by the transport control thread.
    """
    work, epoch = runner._work_binding
    if (command.get('work_id'), command.get('assignment_epoch')) != (work.work_id, epoch):
        raise DataflowError('FENCED', 'Source chunk command belongs to another original work epoch')
    decoded = decode_source_chunk_command(command, bounds=runner.bounds)
    readers = tuple(reader for reader in runner.e._readers.values() if type(reader) is SourceChunkReader)
    if len(readers) != 1 or work.chunk is not None:
        raise DataflowError('FENCED', 'Source chunk command requires its original independent reader')
    reader, = readers
    receipts = getattr(runner, '_source_chunk_receipts', None)
    if receipts is None:
        receipts = runner._source_chunk_receipts = {}
    if command['kind'] == 'source_chunk_consumed':
        reader.advance_consumed(domain_id=command['domain_id'], split_ordinal=command['split_ordinal'],
                                through_chunk_ordinal=command['through_chunk_ordinal'])
        # Keep the most recent original receipt only after real consumed
        # proof. Future current-W receipts remain necessary and bounded.
        older = [ordinal for ordinal in receipts if ordinal <= reader.consumed_through]
        keep = max(older) if older else None
        for ordinal in older:
            if ordinal != keep:
                del receipts[ordinal]
        return
    decoded = decode_source_chunk_command(command, bounds=runner.bounds,
                                          handoff_mode=reader.policy.handoff_mode)
    description = identity(thaw_json([command['chunk_ref'], command['chunk_wire']]))
    accepted = identity(thaw_json(command))
    for previous in receipts.values():
        if previous[0] == description:
            if previous[1] != accepted:
                raise DataflowError('FENCED', 'Repeated source acceptance changed original custody')
            return
    found = [(ordinal, item[0]) for ordinal, item in reader._ready.items() if item[1] == decoded]
    if len(found) != 1:
        raise DataflowError('FENCED', 'Source acceptance lacks its exact original ready material')
    ordinal, chunk = found[0]
    if len(receipts) >= reader.policy.max_pending_chunks + 1:
        raise DataflowError('BUDGET_EXCEEDED', 'Source acceptance receipts exceed their original W')
    from demiflow.execution.contracts.record_codec import metadata_bytes, admit_workspace
    candidate = {**receipts, ordinal: (description, accepted)}
    runner._frame_call(admit_workspace, metadata_bytes(candidate), runner.bounds)
    if reader.policy.handoff_mode == 'durable_incremental':
        from demiflow.execution.contracts.dataflow_codec import compute_chunk_allocation_scope_id
        assignment = runner.services.assignment
        scope = compute_chunk_allocation_scope_id(assignment.run_id, assignment.action_id,
            chunk.domain_id, chunk.split_ordinal, chunk.chunk_ordinal)
        receipt = command['transfer_operation_id']
        owner = reader._owner()
        operation = identity(['source-chunk-retire-v1', scope, work.work_id, epoch, receipt])
        reply = runner.services.journal.artifact(ArtifactCommand(operation, 'retire_scope', None, owner, 0,
            allocation_scope_id=scope, transfer_operation_id=receipt))
        if (type(reply) is not ArtifactReply or reply.operation_id != operation
                or reply.present is not None or reply.charged_bytes != 0):
            raise DataflowError('UNKNOWN_EFFECT', 'Source scope retirement has no original complete reply')
    reader.accept_chunk(decoded)
    receipts[ordinal] = (description, accepted)


def source_chunk_ready(runner, reader, chunk):
    """Emit only the already-held source description on the original event port."""
    reference = reader.ready_reference(chunk)
    if type(reference) is ArtifactRef:
        runner._send('chunk_ready', ref=reference)
    else:
        from demiflow.execution.contracts.dataflow_codec import _project_payload
        runner._send('chunk_ready', {'chunk_wire': dict(schema='demiflow.runtime_wire.v6',
            type='WorkChunk', payload=_project_payload(reference, 'WorkChunk'))})
