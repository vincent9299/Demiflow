"""The original coordinator's drained range membership and material checks."""
from demiflow.execution.contracts.dataflow import DrainedDomainOutput
from demiflow.execution.contracts.dataflow_errors import DataflowError
from .chunk_inheritance import identity_work


def _fail(message):
    raise DataflowError('FENCED', message)


def members(coordinator, cut, completions, domain, sink):
    policy = coordinator._physical.chunk_policies.get(domain)
    frontier = cut.chunk_frontiers.get(domain)
    if policy is None or policy.handoff_mode not in ('memory_incremental', 'durable_incremental') or frontier is None:
        _fail('Drained output lacks its original memory domain or durable domain')
    graph = coordinator._boundary_graph()
    terminals = {node.occurrence_id for node in graph.nodes if node.kind == 'terminal'
                 and node.kernel.configuration.get('sink_id', node.kernel.kind) == sink}
    stages = {stage.stage_id for stage in coordinator._physical.stages
              if set(stage.occurrences) & terminals and set(stage.occurrences) & set(policy.occurrences)}
    if len(stages) != 1 or frontier.ready_work or frontier.completed or frontier.building_chunks:
        _fail('Drained output requires the actually consumed original domain window')
    values = []
    for key in frontier.retained_deliveries:
        value = completions.get(key)
        if (value is None or value.chunk.domain_id != domain or value.stage_id not in stages
                or sink not in value.sinks):
            _fail('Drained range lacks its exact original terminal completion')
        values.append(value)
    values.sort(key=lambda item: (item.chunk.split_ordinal, item.chunk.chunk_ordinal))
    if not values:
        _fail('Drained range has no actually consumed work')
    positions = {(item.chunk.split_ordinal, item.chunk.chunk_ordinal) for item in values}
    if len(positions) != len(values):
        _fail('Drained range repeats an original source position')
    first, last = values[0].chunk, values[-1].chunk
    if (first.split_ordinal, first.chunk_ordinal) != frontier.released_position:
        _fail('Drained range skips its unreleased original source head')
    after = (last.split_ordinal + 1, 0) if last.last_in_split else (last.split_ordinal, last.chunk_ordinal + 1)
    if after != (frontier.next_split_ordinal, frontier.next_chunk_ordinal):
        _fail('Drained range exceeds its actual consumed source frontier')
    starts, ends, previous = {}, {}, None
    for value in values:
        chunk = value.chunk
        if previous is not None:
            if chunk.split_ordinal == previous.split_ordinal:
                if chunk.chunk_ordinal != previous.chunk_ordinal + 1 or chunk.start_cursor != previous.end_cursor:
                    _fail('Drained output crosses a missing original source range')
            elif not previous.last_in_split or (chunk.split_ordinal, chunk.chunk_ordinal) != (previous.split_ordinal + 1, 0):
                _fail('Drained output crosses an unproved source split')
        starts.setdefault(chunk.start_cursor.split_id, chunk.start_cursor)
        ends[chunk.end_cursor.split_id] = chunk.end_cursor
        previous = chunk
    if any(work.chunk is not None and work.chunk.domain_id == domain and key not in completions
           for key, work in cut.work_specs.items()):
        _fail('Drained output cannot replace active computation')
    return tuple((cut.work_specs.get(item.work_id) or identity_work(item), item.sinks[sink])
                 for item in values), starts, ends


def confirmed_work(coordinator, keys, sink):
    image = coordinator._last_image
    if image is None:
        return {}
    result = {item.work_id: item.sinks[sink] for item in image.contributions
              if item.work_id in keys and sink in item.sinks}
    missing = set(keys) - result.keys()
    if missing:
        values = coordinator.confirmed_chunk_completions(image)
        result.update({key: value.sinks[sink] for key, value in values.items()
                       if key in missing and sink in value.sinks})
    return result


def validate(coordinator, output, cut, completions, *, store, confirmed=False):
    if type(output) is not DrainedDomainOutput or output.cut_id != cut.cut_id:
        _fail('Drained output differs from its original frozen cut')
    facts, starts, ends = members(coordinator, cut, completions, output.domain_id, output.sink_id)
    frontier = cut.chunk_frontiers[output.domain_id]
    reason = 'source_exhausted' if frontier.finished else 'prefix'
    if (dict(output.start_cursors) != starts or dict(output.end_cursors) != ends or output.completion != reason):
        _fail('Drained output changes the original continuous consumed source range')
    from demiflow.execution.outputs.drained_validation import verify
    return verify(output, facts, confirmed_work=None if confirmed else confirmed_work(
        coordinator, {work.work_id for work, _ in facts}, output.sink_id), store=store,
        bounds=coordinator._physical.bounds, action_id=coordinator._action.action_id)


def contribute(coordinator, output):
    pending = coordinator._pending.get(output.cut_id)
    if (pending is None or pending.aborted or pending.storage_key is None
            or pending.request.schema != 'demiflow.dataflow_cut_request.v5'):
        _fail('Drained output requires its original registered chunk cut')
    key = output.domain_id, output.sink_id
    for prior in pending.drained_outputs:
        if (prior.domain_id, prior.sink_id) == key:
            if prior != output:
                _fail('Drained output changed inside its original cut')
            return
    # Projection is finalized only after all original actual saver replies. The
    # immutable request still records its live provenance, never fake release.
    if set(pending.contributions) | {c.participant_id for c in pending.inherited} != set(pending.request.participants):
        _fail('Drained output cannot precede the original complete capture')
    from .chunk_projection import project_candidate
    if pending.publication_store is None:
        pending.publication_store = coordinator._store.for_checkpoint(pending.storage_key)
    # 12 already retained this exact prepared root under the original cut.
    # Record the same idempotent hold before validation, so a rejected candidate
    # is released by the ordinary abort path as well as a successful ACK.
    if output.data_ref not in pending.owned_refs:
        reply = pending.publication_store.retain_closure(output.data_ref, owner=output.cut_id)
        if reply.present is not True or reply.charged_bytes:
            _fail('Drained output has no original complete material custody')
        pending.owned_refs[output.data_ref] = reply
    if pending.chunk_projection is None:
        pending.chunk_projection = project_candidate(coordinator, pending, store=pending.publication_store)
    projection = pending.chunk_projection
    validate(coordinator, output, projection.request, projection.completions, store=pending.publication_store)
    pending.drained_outputs = tuple(sorted((*pending.drained_outputs, output),
                                           key=lambda item: (item.domain_id, item.sink_id)))
