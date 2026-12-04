"""Current-cut wrapper for already reliable and actually released chunk work."""
from dataclasses import asdict

from demiflow.execution.contracts.dataflow import ArtifactRef, CutContribution
from demiflow.execution.contracts.dataflow_errors import DataflowError


def is_source_completion(value):
    """Recognize the explicit carrier, without granting original-work authority."""
    from demiflow.execution.contracts.dataflow import WorkCompletion
    return (type(value) is WorkCompletion and value.schema in ('demiflow.work_completion.v3', 'demiflow.work_completion.v4', 'demiflow.work_completion.v5')
            and value.chunk is None and value.boundary_ref is not None
            and value.boundary_ref.media_type in ('application/vnd.demiflow.completed_source_boundary.v1',
                                                  'application/vnd.demiflow.completed_source_boundary.v2'))


def verify_source_completion(coordinator, value, work):
    """Read the original EOF proof against this exact sealed source domain."""
    from demiflow.execution.exchange.local_capture import _completed_source_boundary_facts
    if not is_source_completion(value):
        raise DataflowError('FENCED', 'Source completion requires its explicit original boundary')
    return _completed_source_boundary_facts(value, work=work, physical=coordinator._physical,
        store=coordinator._store, bounds=coordinator._physical.bounds)


def matches_completion_lane(value, contribution):
    """Source EOF keeps the chunk lane; ordinary whole work keeps its full lane."""
    if is_source_completion(value):
        return (contribution.schema == 'demiflow.dataflow_cut_contribution.v6'
                and contribution.chunk is None and contribution.local_boundary_ref is not None)
    full_whole = value.schema in ('demiflow.work_completion.v2', 'demiflow.work_completion.v3', 'demiflow.work_completion.v4', 'demiflow.work_completion.v5') and value.chunk is None
    return full_whole == (contribution.schema == 'demiflow.dataflow_cut_contribution.v7')


def contribute(coordinator, pending, value, completion_ref):
    from demiflow.execution.contracts.chunk_boundary import completed_identity, work_identity
    from demiflow.execution.contracts.local_boundary import encode_local_boundary, LOCAL_BOUNDARY_MEDIA_V3
    from demiflow.execution.exchange.local_capture import read_saved_boundary
    from .chunk_projection import _Material
    work = pending.request.work_specs[value.work_id]
    physical, bounds = coordinator._physical, coordinator._physical.bounds
    from demiflow.execution.exchange.dataflow_channels import bind_completion_channels
    if bind_completion_channels(value, cut=pending.request, physical=physical,
                                store=coordinator._store, bounds=bounds):
        raise DataflowError('FENCED', 'Chunk completion cannot create whole-work channel wrappers')
    policy = physical.chunk_policies[work.chunk.domain_id]
    if (policy.handoff_mode != 'durable_incremental' or value.operator_states or value.effects
            or value.sources or value.buffers or len(value.channels) > 1
            or pending.request.handoff_completions.get(work.work_id) != completion_ref):
        raise DataflowError('FENCED', 'Durable completed boundary differs from its original reliable work')
    coordinator._action.context.journal.verify_released_chunk_completion(coordinator._fence,
        completion=value, completion_ref=completion_ref)
    if pending.publication_store is None:
        pending.publication_store = coordinator._store.for_checkpoint(pending.storage_key)
    store, output = pending.publication_store, next(iter(value.channels.values()), None)
    expected = {spec.channel_id for spec in physical.exchanges if work.partition_id in spec.producer_partitions}
    if set(value.channels) != expected:
        raise DataflowError('FENCED', 'Durable completion omitted a sealed output channel')
    saved = None
    if output is not None:
        root = output['root_ref']
        if (type(root) is not ArtifactRef or _Material(store, bounds).actual(root)[:2]
                != (output['rows'], output['encoded_bytes'])):
            raise DataflowError('FENCED', 'Durable completed output changed its reliable frames')
        saved = dict(root_ref=asdict(root), rows=output['rows'], encoded_bytes=output['encoded_bytes'])
    local = dict(schema='demiflow.local_boundary.v3', cut_id=pending.request.cut_id,
        work_id=work.work_id, plan_revision=physical.plan_revision, inputs=[], outputs=[], pending_inputs=[],
        gaps=[], state_ids=[], prefix=dict(inputs=[], outputs=[], output_positions=[]),
        chunk_state=dict(completed_digest=completed_identity(work, value, bounds=bounds),
            work_identity=work_identity(work), input_cursor=None, input_origins=[], processed_input=None,
            output=saved, building_chunks=[], ready_chunks=[], retained_chunks=[]))
    raw = encode_local_boundary(local, bounds=bounds)
    ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=LOCAL_BOUNDARY_MEDIA_V3)
    result = CutContribution(schema='demiflow.dataflow_cut_contribution.v6',
        cut_id=pending.request.cut_id, participant_id=value.participant_id, boot_id=value.boot_id,
        sources=(), operator_states={}, channels={}, buffers=(), effects=(), sinks=value.sinks,
        final=pending.request.final, work_id=work.work_id, allocation_id=value.allocation_id,
        assignment_epoch=value.assignment_epoch, chunk=work.chunk, completion_ref=completion_ref,
        local_boundary_ref=ref)
    coordinator._retain_contribution(pending, result)
    local, digest = read_saved_boundary(result, work=work, graph=coordinator._boundary_graph(),
        physical=physical, store=store, bounds=bounds, completion=value)
    pending.local_boundaries[work.work_id], pending.boundary_digests[work.work_id] = local, digest
    pending.completion_contributions[value.participant_id] = result
    coordinator._contribute(result)
    return result
