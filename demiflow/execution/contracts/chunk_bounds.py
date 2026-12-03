"""Pure maxima of the closed chunk grammar, without live owners or grants."""
from types import MappingProxyType

from .dataflow import ChunkPolicy, CONTROL_INT_MAX
from .dataflow_errors import DataflowError
from .record_codec import _json_shape, json_metadata_memory_bound, metadata_structure_bound


def chunk_metadata_bounds(policy, *, source_cursor_bytes, transfer_bytes,
                          input_refs, channels, buffers, effects, sinks, bounds,
                          source_cursor_memory=None, transfer_memory=None,
                          source_window_grants=0):
    """Bound all five W roles using source/transport owner-proved field widths.

    Returns encoded maxima for WorkChunk, PartitionWork, WorkCompletion and
    ChunkFrontier, plus the original JSON decoder's structural memory ceiling.
    Active PartitionWork occupies W even though its carrier is CutRequest.
    Counts are sealed cardinalities, never live credit or sampled observations.
    No reference is synthesized as available runtime material here.
    Original downstream chunk work has no source grants. Any other caller must
    supply its proved maximum retained grant count, independently of W.
    """
    if type(policy) is not ChunkPolicy:
        raise DataflowError('INVALID_CONTRACT', 'Chunk metadata needs a typed candidate policy')
    values = (source_cursor_bytes, transfer_bytes, input_refs, channels, buffers, effects, sinks)
    if any(type(value) is not int or not 0 <= value <= CONTROL_INT_MAX for value in values):
        raise DataflowError('INVALID_CONTRACT', 'Chunk metadata requires bounded owner proofs')
    if not source_cursor_bytes or not transfer_bytes:
        return None
    if (max(input_refs, channels, buffers, effects, sinks, policy.max_pending_chunks) > bounds.max_pending_events
            or len(policy.source_split_ids) > bounds.max_partitions):
        return None
    for value in (source_cursor_memory, transfer_memory):
        if value is not None and (type(value) is not int or not 0 < value <= CONTROL_INT_MAX):
            raise DataflowError('INVALID_CONTRACT', 'Chunk metadata resident proof must be positive and bounded')
    from .execution_shares import source_window_usage_bounds
    usage = source_window_usage_bounds(source_window_grants, bounds=bounds)
    if usage is None:
        return None
    source_memory = source_cursor_memory if source_cursor_memory is not None else json_metadata_memory_bound(source_cursor_bytes)
    transfer_memory = transfer_memory if transfer_memory is not None else json_metadata_memory_bound(transfer_bytes)
    maximum = CONTROL_INT_MAX
    ref = dict(digest='f' * 64, size_bytes=maximum, store_id='s' * 128,
               key='\x01' * 1024, media_type='\x01' * 256)
    def size(value):
        return _json_shape(value, bounds.max_control_bytes)[0]
    def typed(name, payload=None):
        return dict(type=name, payload=payload)
    try:
        reference = size(ref)
        material = max(size(typed('ArtifactRef')) - 4 + reference,
                       size(typed('TransferBlock')) - 4 + transfer_bytes)
        wc = dict(schema='demiflow.work_chunk.v1', domain_id='f' * 64,
            split_ordinal=maximum, chunk_ordinal=maximum, input_ref=None,
            start_cursor=None, end_cursor=None, row_count=maximum,
            encoded_bytes=maximum, last_in_split=False)
        chunk_bytes = size(wc) - 12 + material + 2 * source_cursor_bytes
        work = dict(schema='demiflow.partition_work.v1', work_id='f' * 64,
            stage_id='s' * 128, partition_id='p' * 128,
            source_split_ids=['f' * 64] * len(policy.source_split_ids),
            input_refs=[None] * input_refs, chunk=None)
        work_bytes = size(work) - 4 * (1 + input_refs) + chunk_bytes + input_refs * material
        output = dict(kind='chunk_output', root_ref=None, rows=maximum,
            encoded_bytes=maximum, domain_id='f' * 64, split_ordinal=maximum, chunk_ordinal=maximum)
        output_bytes = size(output) - 4 + material
        completion = dict(schema='demiflow.work_completion.v3',
            run_id='r' * 128, action_id='a' * 128, attempt=maximum, fence='f' * 128,
            plan_id='f' * 64, plan_revision=maximum, stage_id='s' * 128,
            partition_id='p' * 128, work_id='f' * 64, participant_id='f' * 64,
            allocation_id='a' * 128, boot_id='b' * 128, assignment_epoch=maximum,
            sources=[None] * len(policy.source_split_ids), operator_states={},
            channels={('c' * 108 + f'{i:020d}'): None for i in range(channels)},
            buffers=[None] * buffers, effects=[None] * effects,
            sinks={('s' * 108 + f'{i:020d}'): None for i in range(sinks)},
            completion_reason='terminal_satisfied', chunk=None,
            boundary_ref=None, source_window_usage=[])
        completion_bytes = (size(completion) + chunk_bytes - 4
            + len(policy.source_split_ids) * (source_cursor_bytes - 4)
            + channels * (output_bytes - 4) + (buffers + effects + sinks) * (reference - 4)
            + usage['encoded_bytes'] - size([]))
        frontier = dict(schema='demiflow.chunk_frontier.v1', domain_id='f' * 64,
            next_split_ordinal=maximum, next_chunk_ordinal=maximum,
            source_cursors=[None] * len(policy.source_split_ids), ready_work=[], completed={},
            finished=False, building_chunks=[], head_output_rows=maximum,
            released_position=[maximum, maximum], retained_deliveries={})
        # One distinct original position is in exactly one of building, ready,
        # active, completed or retained. Include the largest role plus the
        # complete binding in CutRequest for an active work (no live endpoint).
        evidence = max(reference + size(typed('ArtifactRef')) - 4,
                       completion_bytes + size(typed('WorkCompletion')) - 4)
        active = work_bytes + size(['a' * 128, 'b' * 128, maximum]) + 2 * 68
        slot = max(chunk_bytes + 1, work_bytes + 1, evidence + 68, active)
        frontier_bytes = (size(frontier) + len(policy.source_split_ids) * (source_cursor_bytes - 4)
                          + policy.max_pending_chunks * slot)
        # Current completion and containing frontier use v9; WorkChunk and
        # PartitionWork retain v6. These shells have identical encoded widths.
        def framed(name, count):
            version = 9 if name in ('WorkCompletion', 'ChunkFrontier') else 6
            return size(dict(schema=f'demiflow.runtime_wire.v{version}', type=name, payload=None)) - 4 + count
        result = dict(work_chunk=framed('WorkChunk', chunk_bytes),
                      partition_work=framed('PartitionWork', work_bytes),
                      work_completion=framed('WorkCompletion', completion_bytes),
                      chunk_frontier=framed('ChunkFrontier', frontier_bytes))
    except DataflowError as exc:
        if exc.code == 'BUDGET_EXCEEDED':
            return None
        raise
    if max(result.values()) > min(bounds.max_control_bytes, bounds.max_state_bytes):
        return None
    # Compose the exact closed metadata trees. Unknown owner subtrees use
    # their explicit bound; encoded bytes are never treated as resident bytes.
    mem = metadata_structure_bound
    none = mem(None)
    reference_memory = mem(ref)
    material_memory = max(mem(typed('ArtifactRef')) - none + reference_memory,
                          mem(typed('TransferBlock')) - none + transfer_memory)
    chunk_memory = mem(wc) - 3 * none + material_memory + 2 * source_memory
    work_memory = mem(work) - (1 + input_refs) * none + chunk_memory + input_refs * material_memory
    output_memory = mem(output) - none + material_memory
    completion_memory = (mem(completion) - (1 + len(policy.source_split_ids) + channels + buffers + effects + sinks) * none
        + chunk_memory + len(policy.source_split_ids) * source_memory + channels * output_memory
        + (buffers + effects + sinks) * reference_memory
        + usage['resident_bytes'] - mem([]))
    # Mapping and sequence entries include their real bounded key/pointer
    # envelopes; all leaves are charged independently without alias discount.
    evidence_memory = max(reference_memory + mem(typed('ArtifactRef')) - none,
                          completion_memory + mem(typed('WorkCompletion')) - none)
    slot_memory = max(chunk_memory + 64, work_memory + 64, evidence_memory + mem('f' * 64) + 128,
                      work_memory + mem(['a' * 128, 'b' * 128, maximum]) + 2 * mem('f' * 64) + 256)
    frontier_memory = (mem(frontier) + len(policy.source_split_ids) * (source_memory - none)
                       + policy.max_pending_chunks * slot_memory)
    for name, amount in (('work_chunk', chunk_memory), ('partition_work', work_memory),
                         ('work_completion', completion_memory), ('chunk_frontier', frontier_memory)):
        result[name + '_memory'] = mem(dict(schema='demiflow.runtime_wire.v6', type=name, payload=None)) - none + amount
    result['resident_bytes'] = result['chunk_frontier_memory']
    return MappingProxyType(result)


def chunk_capture_metadata_bounds(metadata, *, work_units, source_units, window, input_refs, bounds):
    """Bound global cut context and each original unit's v3 capture bundle.

    Every compute position may retain completion and work identity in the
    cut, while its data owner has an active or completed local contribution.
    The complete global context is resident on each capturing physical unit.
    The caller separately charges the coordinator and the original stage grants.
    """
    values = work_units, source_units, window, input_refs
    if any(type(value) is not int or value <= 0 for value in values) or source_units > work_units:
        raise DataflowError('INVALID_CONTRACT', 'Chunk capture needs sealed unit and W counts')
    count = source_units + (work_units - source_units) * window
    if count > bounds.max_pending_events:
        return None
    def base(value):
        return _json_shape(value, bounds.max_control_bytes)[0], metadata_structure_bound(value)
    cut = dict(schema='demiflow.dataflow_cut_request.v5', cut_id='f' * 64, sequence=CONTROL_INT_MAX,
        plan_revision=CONTROL_INT_MAX, route_epoch=CONTROL_INT_MAX, final=False, participants=[],
        work_specs={}, work_assignments={}, chunk_frontiers={}, handoff_completions={})
    cut_wire, cut_memory = base(cut)
    binding_wire, binding_memory = base(['a' * 128, 'b' * 128, CONTROL_INT_MAX])
    key_wire, key_memory = base('f' * 64)
    cut_wire += metadata['chunk_frontier'] + count * (metadata['partition_work'] +
        metadata['work_completion'] + binding_wire + 4 * (key_wire + 4))
    cut_memory += metadata['chunk_frontier_memory'] + count * (metadata['partition_work_memory'] +
        metadata['work_completion_memory'] + binding_memory + 4 * (key_memory + 128))
    # Work identity, source building/ready/retained W descriptors, original
    # input/ref cursor, partial output and completed_digest use the same closed
    # local envelope. A source owns W descriptors; a compute work owns its
    # input roots and partial output. These modes cannot occur in one local.
    position = dict(member_index=CONTROL_INT_MAX, frame_position=CONTROL_INT_MAX)
    state = dict(completed_digest='f' * 64, work_identity=None,
        input_cursor=dict(schema='demiflow.chunk-input-cursor.v1', work_id='f' * 64,
            input_refs=[None] * input_refs, **position), input_origins=['f' * 64] * input_refs,
        processed_input=position, output=dict(root_ref=None, rows=CONTROL_INT_MAX, encoded_bytes=CONTROL_INT_MAX),
        building_chunks=[], ready_chunks=[], retained_chunks=[])
    local = dict(schema='demiflow.local_boundary.v3', cut_id='f' * 64, work_id='f' * 64,
        plan_revision=CONTROL_INT_MAX, inputs=[], outputs=[], pending_inputs=[], gaps=[], state_ids=[],
        prefix=dict(inputs=[], outputs=[], output_positions=[]), chunk_state=state)
    local_wire, local_memory = base(local)
    local_wire += metadata['partition_work'] + max(window, input_refs + 1) * metadata['work_chunk']
    local_memory += metadata['partition_work_memory'] + max(window, input_refs + 1) * metadata['work_chunk_memory']
    all_local = count * local_wire
    if (cut_wire > bounds.max_control_bytes or local_wire > min(bounds.max_control_bytes, bounds.max_state_bytes)
            or all_local > bounds.max_state_bytes):
        return None
    return MappingProxyType(dict(global_cut_bytes=cut_wire, global_cut_memory=cut_memory,
        local_bytes=local_wire, local_memory=local_memory, all_local_bytes=all_local,
        coordinator_memory=cut_memory + count * (local_memory + metadata['work_completion_memory']),
        unit_capture_memory=cut_memory + window * (local_memory + metadata['work_completion_memory']),
        unit_save_memory=4 * local_memory + 2 * local_wire))
