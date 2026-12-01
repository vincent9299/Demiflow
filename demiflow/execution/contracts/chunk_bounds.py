"""Pure maxima of the closed v6 chunk grammar, without live owners or grants."""
from types import MappingProxyType

from .dataflow import ChunkPolicy, CONTROL_INT_MAX
from .dataflow_errors import DataflowError
from .record_codec import _json_shape, json_metadata_memory_bound


def chunk_metadata_bounds(policy, *, source_cursor_bytes, transfer_bytes,
                          input_refs, channels, buffers, effects, sinks, bounds):
    """Bound all five W roles using source/transport owner-proved field widths.

    Returns encoded maxima for WorkChunk, PartitionWork, WorkCompletion and
    ChunkFrontier, plus the original JSON decoder's structural memory ceiling.
    Active PartitionWork occupies W even though its carrier is CutRequest.
    Counts are sealed cardinalities, never live credit or sampled observations.
    No reference is synthesized as available runtime material here.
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
        completion = dict(schema='demiflow.work_completion.v1',
            run_id='r' * 128, action_id='a' * 128, attempt=maximum, fence='f' * 128,
            plan_id='f' * 64, plan_revision=maximum, stage_id='s' * 128,
            partition_id='p' * 128, work_id='f' * 64, participant_id='f' * 64,
            allocation_id='a' * 128, boot_id='b' * 128, assignment_epoch=maximum,
            sources=[None] * len(policy.source_split_ids), operator_states={},
            channels={('c' * 108 + f'{i:020d}'): None for i in range(channels)},
            buffers=[None] * buffers, effects=[None] * effects,
            sinks={('s' * 108 + f'{i:020d}'): None for i in range(sinks)},
            completion_reason='terminal_satisfied', chunk=None)
        completion_bytes = (size(completion) + chunk_bytes - 4
            + len(policy.source_split_ids) * (source_cursor_bytes - 4)
            + channels * (output_bytes - 4) + (buffers + effects + sinks) * (reference - 4))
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
        # Every independently framed DTO includes its original v6 envelope.
        def framed(name, count):
            return size(dict(schema='demiflow.runtime_wire.v6', type=name, payload=None)) - 4 + count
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
    result['resident_bytes'] = json_metadata_memory_bound(result['chunk_frontier'])
    return MappingProxyType(result)
