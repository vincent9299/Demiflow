"""13's complete consumed-range projection on the original registered cut.

The captured cut, work births, completion bytes and source read cursor remain
unchanged. Only a proved drained range stops retaining its obsolete audit input.
This does not settle storage or return W; those remain original 15/03 decisions.
"""
from dataclasses import replace

from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_codec import decode_wire_document
from demiflow.execution.contracts.dataflow_errors import DataflowError


def compact(coordinator, pending, projection):
    from .drained import validate
    from demiflow.execution.contracts.local_boundary import encode_local_boundary, LOCAL_BOUNDARY_MEDIA_V3
    from demiflow.execution.exchange.local_capture import read_saved_boundary
    domains = set()
    partial = {output.domain_id for output in pending.drained_outputs if output.completion == 'terminal_satisfied'}
    for output in pending.drained_outputs:
        if output.domain_id in partial or coordinator._physical.chunk_policies[output.domain_id].handoff_mode != 'durable_incremental':
            continue
        validate(coordinator, output, projection.request, projection.completions,
                 store=pending.publication_store)
        domains.add(output.domain_id)
    if not domains:
        return projection, pending.boundary_digests
    bounds, boundaries = coordinator._physical.bounds, dict(projection.boundaries)
    digests, values = dict(pending.boundary_digests), []
    for value in projection.contributions:
        work = projection.request.work_specs[value.work_id]
        if work.chunk is not None:
            values.append(value)
            continue
        original = boundaries[value.work_id]
        document = thaw_json(original)
        for name in ('building_chunks', 'ready_chunks', 'retained_chunks'):
            kept = []
            for frame in document['chunk_state'][name]:
                chunk = decode_wire_document(frame, type_name='WorkChunk', bounds=bounds)
                if chunk.domain_id not in domains:
                    kept.append(frame)
                    continue
                frontier = projection.request.chunk_frontiers[chunk.domain_id]
                if (name == 'building_chunks' or not frontier.released_position
                        <= (chunk.split_ordinal, chunk.chunk_ordinal)
                        < (frontier.next_split_ordinal, frontier.next_chunk_ordinal)):
                    raise DataflowError('FENCED', 'Consumed projection crosses a live source range')
            document['chunk_state'][name] = kept
        if document != thaw_json(original):
            raw = encode_local_boundary(document, bounds=bounds)
            ref = pending.publication_store.put(iter((raw,)), max_bytes=len(raw), media_type=LOCAL_BOUNDARY_MEDIA_V3)
            value = replace(value, local_boundary_ref=ref)
            coordinator._retain_contribution(pending, value)
            boundaries[value.work_id], digests[value.work_id] = read_saved_boundary(value, work=work,
                graph=coordinator._boundary_graph(), physical=coordinator._physical,
                store=pending.publication_store, bounds=bounds)
        values.append(value)
    return replace(projection, contributions=tuple(values), boundaries=boundaries,
                   consumed_domains=frozenset(domains)), digests


def confirmed_domains(coordinator, image, completions):
    """Recheck the same original drained proof without traversing audit inputs."""
    from .drained import validate
    domains = set()
    partial = {output.domain_id for output in image.drained_outputs if output.completion == 'terminal_satisfied'}
    for output in image.drained_outputs:
        if output.domain_id not in partial and coordinator._physical.chunk_policies[output.domain_id].handoff_mode == 'durable_incremental':
            validate(coordinator, output, image.cut, completions, store=coordinator._store, confirmed=True)
            domains.add(output.domain_id)
    for key, value in completions.items():
        if image.cut.handoff_completions[key] in image.evidence_refs:
            if (value.chunk is None or value.chunk.domain_id not in domains
                    or value.operator_states or value.buffers or value.effects):
                raise DataflowError('FENCED', 'Evidence-only completion lacks its original consumed range')
    return frozenset(domains)
