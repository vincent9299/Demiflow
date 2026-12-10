"""An absent source keeps its original ACKed recovery facts, without a capture.

Only 13 derives a current-cut metadata wrapper. Source bytes, read cursors and
the original owner are unchanged; this grants neither work nor physical exit.
"""
from dataclasses import replace

from demiflow.execution.contracts.chunk_checkpoint import IMAGE_SCHEMA
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError


def _fail(message):
    raise DataflowError('FENCED', 'Parked chunk source: ' + message)


def select(coordinator, works, frontiers):
    """Return only the immediate authenticated ACK's absent source members."""
    image = coordinator._last_image
    if image is None or image.schema != IMAGE_SCHEMA:
        return ()
    result = []
    for value in image.contributions:
        work = image.cut.work_specs[value.work_id]
        if work.work_id in works or work.chunk is not None or not work.source_split_ids:
            continue
        domains = [key for key, policy in coordinator._physical.chunk_policies.items()
                   if set(work.source_split_ids) <= set(policy.source_split_ids)]
        if len(domains) != 1:
            _fail('source lacks its unique sealed domain')
        domain, = domains
        frontier, original = frontiers.get(domain), image.chunk_frontiers[domain]
        def own_cursors(value):
            return tuple(cursor for cursor in value.source_cursors if cursor.split_id in work.source_split_ids)
        if (frontier is None or own_cursors(frontier) != own_cursors(original)
                or frontier.released_position < original.released_position
                or frontier.released_position > (original.next_split_ordinal, original.next_chunk_ordinal)
                or value.local_boundary_ref is None
                or value.sinks or value.effects
                or (value.completion_ref is None) != (value.work_id in image.resume_work_ids)
                or value.completion_ref is not None and image.completed_work.get(value.work_id) != value.completion_ref):
            _fail('absence cannot change original source progress or recovery membership')
        if value.completion_ref is not None:
            from .chunk_completion import verify_source_completion
            verify_source_completion(coordinator, coordinator._read_boundary_completion(value), work)
        result.append(value)
    return tuple(result)


def validate(coordinator, pending):
    """Recheck exact prior facts; inherited members must never register a saver."""
    inherited = {value.work_id: value for value in pending.inherited}
    active = {key: work for key, work in pending.request.work_specs.items() if key not in inherited}
    expected = select(coordinator, active, pending.request.chunk_frontiers)
    if pending.inherited != expected:
        _fail('contribution differs from the original acknowledged source')
    image = coordinator._last_image
    for key, value in inherited.items():
        if (pending.request.work_specs[key] != image.cut.work_specs[key]
                or pending.request.work_assignments[key] != image.cut.work_assignments[key]
                or value.completion_ref is not None
                   and pending.request.handoff_completions.get(key) != value.completion_ref
                or any(key in capture.work_ids for capture in pending.captures.values())):
            _fail('inherited source changed work, birth or acquired a new capture')
    return inherited


def project(coordinator, pending, *, store):
    """Rebind only the small cut wrapper under the original publication P."""
    from demiflow.execution.exchange.local_capture import read_confirmed_chunk_boundary, read_saved_boundary
    from demiflow.execution.contracts.local_boundary import (
        encode_local_boundary, decode_local_boundary, LOCAL_BOUNDARY_MEDIA_V3)
    from demiflow.execution.contracts.dataflow_codec import decode_wire_document
    image, bounds = coordinator._last_image, coordinator._physical.bounds
    result, boundaries, digests = [], {}, {}
    for key, original in validate(coordinator, pending).items():
        completion = (coordinator._read_boundary_completion(original)
                      if original.completion_ref is not None else None)
        boundary, _ = read_confirmed_chunk_boundary(original, image=image,
            graph=coordinator._boundary_graph(), physical=coordinator._physical,
            store=store, bounds=bounds, completion=completion)
        document = thaw_json(boundary)
        document['cut_id'] = pending.request.cut_id
        # Only a prefix already consumed in the original ACK may leave W.
        # No retained source cursor, byte root or remaining role is rewritten.
        for field in ('building_chunks', 'ready_chunks', 'retained_chunks'):
            kept = []
            for encoded in document['chunk_state'][field]:
                chunk = decode_wire_document(encoded, type_name='WorkChunk', bounds=bounds)
                frontier = pending.request.chunk_frontiers[chunk.domain_id]
                if (chunk.split_ordinal, chunk.chunk_ordinal) >= frontier.released_position:
                    kept.append(encoded)
            document['chunk_state'][field] = kept
        raw = encode_local_boundary(document, bounds=bounds)
        ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=LOCAL_BOUNDARY_MEDIA_V3)
        value = replace(original, cut_id=pending.request.cut_id,
                        final=pending.request.final, local_boundary_ref=ref)
        coordinator._retain_contribution(pending, value)
        verified, digest = read_saved_boundary(value, work=pending.request.work_specs[key],
            graph=coordinator._boundary_graph(), physical=coordinator._physical,
            store=store, bounds=bounds, completion=completion)
        if verified != decode_local_boundary(raw, bounds=bounds):
            _fail('derived wrapper differs from the original source material')
        result.append(value)
        boundaries[key], digests[key] = verified, digest
    return tuple(result), boundaries, digests
