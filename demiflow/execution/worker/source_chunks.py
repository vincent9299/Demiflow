"""Source chunk controls executed by the original business runner only."""
from demiflow.execution.contracts.chunk_control import decode_source_chunk_command
from demiflow.execution.contracts.dataflow import ArtifactRef, ArtifactCommand, ArtifactReply, thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.sources.source_readers import SourceChunkReader


def source_chunk_options(executor, source, split):
    """Project only the exact loaded policy for one independent source work."""
    policies = tuple(policy for policy in executor._physical.chunk_policies.values()
                     if source in policy.occurrences)
    if not policies:
        return {}
    policy, = policies
    work = executor._services.work
    binding = (work, getattr(executor._services, 'assignment_epoch', None))
    stage = next(stage for stage in executor.assignment.stages if stage.stage_id == work.stage_id)
    if (executor.assignment.schema not in ('demiflow.dataflow_assignment.v9', 'demiflow.dataflow_assignment.v10')
            or executor.assignment.chunk_policies.get(policy.domain_id) != policy
            or work.chunk is not None or stage.occurrences != (source,)
            or work.source_split_ids != (split.split_id,) or split.split_id not in policy.source_split_ids):
        raise DataflowError('FENCED', 'Chunk source needs its original independent sealed assignment')
    # Publication occurs only after the same runner is constructed and starts.
    # _setup is still opened under 05's durable scope before any read.
    def put(records, **kwargs):
        from .chunk_output import put_chunk_records
        runner = getattr(executor, '_runner', None)
        if (type(binding[1]) is not int or not 0 < binding[1] < 2**63
                or runner is None or runner._work_binding != binding
                or executor._work_binding != binding):
            raise DataflowError('FENCED', 'Source publication lacks its original active runner')
        return put_chunk_records(runner, records, **kwargs)
    options = dict(chunk_policy=policy,
                   put_peer=put if policy.handoff_mode == 'memory_incremental' else None)
    frontier = getattr(executor, '_restored_source_frontier', None)
    if frontier is not None:
        from demiflow.execution.contracts.dataflow_codec import decode_wire_document
        boundary = executor._restored_boundary
        if boundary is None or boundary['schema'] != 'demiflow.local_boundary.v3':
            raise DataflowError('FENCED', 'Restored source window lacks its original material boundary')
        state = thaw_json(boundary['chunk_state'])
        roles = {name: tuple(decode_wire_document(value, type_name='WorkChunk', bounds=executor._services.bounds)
                            for value in state[name])
                 for name in ('building_chunks', 'ready_chunks', 'retained_chunks')}
        if (frontier.domain_id != policy.domain_id or len(roles['building_chunks']) > 1
                or tuple(frontier.building_chunks) != roles['building_chunks']):
            raise DataflowError('FENCED', 'Source restore changed its original building role or domain')
        closed = tuple(sorted((*roles['ready_chunks'], *roles['retained_chunks']), key=lambda c: c.chunk_ordinal))
        building = next(iter(roles['building_chunks']), None)
        released = frontier.released_position
        ordinal = policy.source_split_ids.index(split.split_id)
        if released[0] != ordinal:
            raise DataflowError('FENCED', 'Restored source release is outside its original split')
        next_ordinal = building.chunk_ordinal if building is not None else (
            closed[-1].chunk_ordinal + 1 if closed else released[1])
        options.update(next_chunk_ordinal=next_ordinal, consumed_through=released[1] - 1,
            building=building, restored_window=closed, restore_frontier=frontier)
    return options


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
                runner._frame_metadata_bytes = None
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
    runner._frame_metadata_bytes = None


def source_chunk_ready(runner, reader, chunk):
    """Emit only the already-held source description on the original event port."""
    reference = reader.ready_reference(chunk)
    if type(reference) is ArtifactRef:
        runner._send('chunk_ready', ref=reference)
    else:
        from .chunk_output import register_chunk_body
        register_chunk_body(runner, chunk.input_ref)
        from demiflow.execution.contracts.dataflow_codec import _project_payload
        runner._send('chunk_ready', {'chunk_wire': dict(schema='demiflow.runtime_wire.v6',
            type='WorkChunk', payload=_project_payload(reference, 'WorkChunk', bounds=runner.bounds))})


def advance_source_chunk(runner, source, split_id, reader, *, max_records, deadline_ms):
    """Advance the original reader under W, without row credit or whole EOI."""
    if type(reader) is not SourceChunkReader:
        raise DataflowError('INVALID_CONTRACT', 'Chunk source requires its original source reader')
    from demiflow.execution.pipeline.run_context import source_run_scope
    before = reader.reader._next_sequence
    with source_run_scope(runner.e._source_run):
        status, chunk, _ = reader.next_chunk(max_records=max_records,
            deadline_ms=reader.services.clock_ms() + deadline_ms)
    count = reader.reader._next_sequence - before
    if count:
        runner._metrics[source]['rows_output'] = runner._next_metric(source, 'rows_output', count)
        runner._dirty_metrics.add(source)
    if status == 'chunk':
        source_chunk_ready(runner, reader, chunk)
        return max(1, count)
    if status == 'eoi':
        # The source's domain frontier carries EOF. An incremental edge EOI
        # would falsely complete all future chunk works on that same edge.
        runner._finished_splits.add(split_id)
        runner._finished.add(source)
        runner._dirty_metrics.add(source)
        return 1
    return count


def capture_source_completion(runner, *, reason):
    """Record actual reader EOF without closing its domain's future work ports."""
    import threading
    from demiflow.execution.contracts.dataflow import WorkCompletion, WORK_COMPLETION_MEDIA
    from demiflow.execution.contracts.dataflow_codec import compute_participant_id, encode_wire
    work, epoch = runner._work_binding
    if (work.chunk is not None or runner._thread is not threading.current_thread()
            or reason != 'source_exhausted' or reason != runner._drained_reason
            or not runner._whole_drained()):
        raise DataflowError('FENCED', 'Chunk source completion lacks its actual original EOF')
    if runner._pending_completion_ref is not None:
        return runner._pending_completion_ref
    readers = tuple(runner.e._readers.values())
    if (len(readers) != 1 or type(readers[0]) is not SourceChunkReader
            or readers[0]._ready or readers[0]._rows or not readers[0]._source_eof):
        raise DataflowError('CAPACITY_PENDING', 'Original source still owns building or unaccepted ready material')
    from demiflow.execution.sources.source_readers import capture_source_state, persist_source_state
    sources = tuple(persist_source_state(capture_source_state(reader.reader, bounds=runner.bounds),
        store=runner.services.store, bounds=runner.bounds)[0] for reader in readers)
    if any(not cursor.end_of_input for cursor in sources):
        raise DataflowError('FENCED', 'Original source has not actually reached EOF')
    assignment, store = runner.e.assignment, runner.services.store
    lease = assignment.lease
    value = WorkCompletion('demiflow.work_completion.v1', assignment.run_id, assignment.action_id,
        assignment.attempt, assignment.fence, assignment.plan_id, assignment.plan_revision, work.stage_id,
        work.partition_id, work.work_id, compute_participant_id(work.stage_id, work.partition_id),
        lease.allocation_id, lease.boot_id, epoch, sources, {}, {}, (), (), {}, reason)
    raw = encode_wire(value, type_name='WorkCompletion', bounds=runner.bounds)
    owner = identity(['work-completion-owner-v1', assignment.run_id, assignment.action_id,
                      lease.allocation_id, lease.boot_id, work.work_id, epoch])
    ref = store.put(iter((raw,)), max_bytes=runner.bounds.max_control_bytes, media_type=WORK_COMPLETION_MEDIA)
    if store.retain_closure(ref, owner=owner).present is not True:
        raise DataflowError('UNKNOWN_EFFECT', 'Original source completion custody is incomplete')
    runner._inputs_sealed = True
    runner._completion_owner, runner._pending_completion_ref = owner, ref
    return ref
