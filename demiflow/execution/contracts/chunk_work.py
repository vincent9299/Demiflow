"""Pure original work identity and completion carrier checks; no admission."""
from .dataflow_errors import DataflowError


def validate_chunk_representation(chunk, *, policy, bounds):
    """Check the actual carrier's descriptor ceiling, never grant storage.

    A saved memory chunk counts reliable frame bytes; its live peer counted
    original Record bytes. Original capture P admits the complete saved body,
    and actual restore must recheck logical bytes and retained resident owners
    before publishing a peer or advancing the source cursor.
    """
    from .dataflow import ArtifactRef, Bounds, ChunkPolicy, TransferBlock, WorkChunk
    if type(bounds) is not Bounds:
        raise DataflowError('INVALID_CONTRACT', 'Chunk representation requires original Bounds')
    if (type(chunk) is not WorkChunk or type(policy) is not ChunkPolicy
            or chunk.domain_id != policy.domain_id or chunk.row_count > policy.max_rows):
        raise DataflowError('FENCED', 'Chunk representation differs from its original sealed domain')
    root = chunk.input_ref
    if type(root) is TransferBlock:
        if (policy.handoff_mode != 'memory_incremental' or root.peer is None
                or root.row_count != chunk.row_count or root.encoded_bytes != chunk.encoded_bytes):
            raise DataflowError('FENCED', 'Chunk live input differs from its original handoff mode')
        maximum = policy.max_input_bytes
    elif type(root) is ArtifactRef:
        maximum = (bounds.max_spill_bytes if policy.handoff_mode == 'memory_incremental'
                   else policy.max_input_bytes)
    else:
        raise DataflowError('FENCED', 'Chunk input lacks its original material identity')
    if chunk.encoded_bytes > maximum:
        raise DataflowError('FENCED', 'Chunk representation exceeds its original descriptor ceiling')


def validate_chunk_work(work, *, action_id, plan_revision, stages, splits, policies, bounds):
    """Check one compute work against the caller's same sealed projection.

    This does not choose a partition, read a root, reserve a Worker, or enable
    chunk execution. The source range stays in WorkChunk; input_refs names the
    current upstream output and may have different row counts after a map.
    """
    from .dataflow import ArtifactRef, PartitionWork, TransferBlock
    from .dataflow_codec import compute_chunk_work_id
    if type(work) is not PartitionWork or work.chunk is None:
        raise DataflowError('FENCED', 'Expected original compute chunk work')
    chunk = work.chunk
    policy = policies.get(chunk.domain_id)
    stage = next((stage for stage in stages if stage.stage_id == work.stage_id), None)
    if (policy is None or stage is None or work.partition_id not in stage.partitions
            or not set(stage.occurrences) <= set(policy.occurrences)
            or tuple(stage.occurrences) != tuple(occ for occ in policy.occurrences if occ in stage.occurrences)
            or any(split.source_id in stage.occurrences for split in splits)
            or work.source_split_ids or len(work.input_refs) != 1
            or chunk.split_ordinal >= len(policy.source_split_ids)
            or chunk.start_cursor.split_id != policy.source_split_ids[chunk.split_ordinal]
            or work.work_id != compute_chunk_work_id(action_id, plan_revision, work.stage_id,
                work.partition_id, chunk.domain_id, chunk.split_ordinal, chunk.chunk_ordinal)):
        raise DataflowError('FENCED', 'Chunk work differs from its original sealed source range or stage')
    validate_chunk_representation(chunk, policy=policy, bounds=bounds)
    for root in (chunk.input_ref, *work.input_refs):
        if type(root) is TransferBlock:
            if policy.handoff_mode != 'memory_incremental' or root.peer is None:
                raise DataflowError('FENCED', 'Chunk live input differs from its original handoff mode')
        elif type(root) is not ArtifactRef:
            raise DataflowError('FENCED', 'Chunk input lacks its original material identity')
    return policy


def validate_work_completion_identity(value, *, chunk_policy=None):
    """Validate only the representation allowed by the original work mode."""
    from .dataflow import ArtifactRef, WORK_COMPLETION_MEDIA, _sha256
    memory = chunk_policy is not None and chunk_policy.handoff_mode == 'memory_incremental'
    if memory:
        _sha256(value, 'Original memory completion digest')
    elif type(value) is not ArtifactRef or chunk_policy is not None and value.media_type != WORK_COMPLETION_MEDIA:
        raise DataflowError('INVALID_CONTRACT', 'Work completion requires its original artifact identity')
