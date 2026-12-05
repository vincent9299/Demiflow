"""Prove retired memory W through original source capture and terminal custody.

These facts live only in the current candidate. The durable result is the
existing DrainedDomainOutput beside the remaining source frontier; it is not a
new completion, execution permission, source ACK or persistent retirement log.
"""
from dataclasses import replace

from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError


def _fail(message):
    raise DataflowError('FENCED', 'Memory retirement: ' + message)


def _position(chunk):
    return chunk.split_ordinal, chunk.chunk_ordinal


def _after(chunk):
    return (chunk.split_ordinal + 1, 0) if chunk.last_in_split else (chunk.split_ordinal, chunk.chunk_ordinal + 1)


def _work(coordinator, fact, *, retained=()):
    from demiflow.execution.contracts.dataflow_codec import compute_chunk_work_id
    from demiflow.execution.outputs.manifests import validate_work_manifest
    from demiflow.execution.contracts.control_memory import owned_control_memory
    from demiflow.execution.contracts.record_codec import admit_workspace
    available = _workspace(coordinator, None, fact, retained)
    admit_workspace(2 * owned_control_memory(fact.output_custody['manifest'],
        maximum=available.max_resident_bytes), available)
    graph = coordinator._boundary_graph(retained=(fact, retained))
    manifest = thaw_json(fact.output_custody['manifest'])
    stage = next((s for s in coordinator._physical.stages if s.stage_id == manifest.get('stage_id')), None)
    policy = coordinator._physical.chunk_policies[fact.domain_id]
    terminals = {n.occurrence_id for n in graph.nodes if n.kind == 'terminal'
        and n.kernel.configuration.get('sink_id', n.kernel.kind) == fact.output_custody['sink_id']}
    if (stage is None or manifest.get('partition_id') not in stage.partitions
            or not set(stage.occurrences) & set(policy.occurrences) & terminals):
        _fail('custody is outside its sealed terminal/domain')
    key = compute_chunk_work_id(fact.action_id, fact.plan_revision, stage.stage_id,
        manifest['partition_id'], fact.domain_id, fact.chunk.split_ordinal, fact.chunk.chunk_ordinal)
    if key != fact.terminal_work_id:
        _fail('custody changed its original terminal work')
    work = fact.terminal_work
    if work is None or fact.terminal_completion is None or fact.terminal_binding is None:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Retirement needs the actual original terminal work and completion')
    completion = fact.terminal_completion
    if (work.work_id != key or completion.work_id != key
            or (completion.run_id, completion.action_id, completion.plan_id, completion.plan_revision) !=
                (coordinator._action.context.ref.run_id, fact.action_id, fact.plan_id, fact.plan_revision)
            or completion.attempt > coordinator._action.context.attempt
            or any(getattr(completion, name) != value for name, value in fact.terminal_binding.items())):
        _fail('terminal completion changed its original physical owner or sealed work')
    from demiflow.execution.contracts.chunk_work import validate_chunk_work
    validate_chunk_work(work, action_id=fact.action_id, plan_revision=fact.plan_revision,
        stages=coordinator._physical.stages, splits=coordinator._physical.splits,
        policies=coordinator._physical.chunk_policies, bounds=coordinator._physical.bounds)
    validate_work_manifest(manifest, action_id=fact.action_id, sink_id=fact.output_custody['sink_id'],
        expected_work=work, bounds=coordinator._physical.bounds)
    from demiflow.execution.storage.reading import read_json_artifact
    from demiflow.execution.outputs.manifests import MANIFEST_MEDIA
    ref = completion.sinks.get(fact.output_custody['sink_id'])
    if ref is None or ref.media_type != MANIFEST_MEDIA:
        _fail('custody lacks its actual original completed manifest')
    original = read_json_artifact(coordinator._store, ref,
        max_bytes=available.max_control_bytes,
        bounds=_workspace(coordinator, None, fact, retained, graph, manifest))
    if original != manifest:
        _fail('custody differs from its actual original completed manifest bytes')
    return work, manifest


def register(coordinator, request, values):
    """Admit local facts and bind them to original source members before capture."""
    from demiflow.execution.contracts.memory_retirement import freeze_memory_retirements
    from demiflow.execution.contracts.control_memory import owned_control_memory
    bounds = coordinator._physical.bounds
    held = owned_control_memory((coordinator._physical, coordinator._last_image, request,
        coordinator._pending_control_values()), maximum=bounds.max_resident_bytes, unique=True)
    if held >= bounds.max_resident_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Memory retirement has no remaining control workspace')
    facts = freeze_memory_retirements(values, bounds=replace(bounds, max_resident_bytes=bounds.max_resident_bytes-held))
    from demiflow.execution.contracts.memory_retirement import retirement_window
    count_limit, byte_limit = retirement_window(bounds=bounds, policies=coordinator._physical.chunk_policies)
    if coordinator._physical.control_layout is not None and (
            len(facts) > count_limit or owned_control_memory(facts, maximum=bounds.max_resident_bytes) > byte_limit):
        raise DataflowError('BUDGET_EXCEEDED', 'Memory retirement exceeds its admitted capture window')
    if owned_control_memory(facts, maximum=bounds.max_resident_bytes, unique=True) > min(
            bounds.max_control_bytes, bounds.max_state_bytes):
        raise DataflowError('BUDGET_EXCEEDED', 'Memory retirement exceeds its original control/output window')
    for fact in facts:
        policy = coordinator._physical.chunk_policies.get(fact.domain_id)
        frontier = request.chunk_frontiers.get(fact.domain_id)
        if (fact.action_id != coordinator._action.action_id or fact.plan_id != coordinator._physical.plan_id
                or fact.plan_revision != request.plan_revision or policy is None
                or policy.handoff_mode != 'memory_incremental' or frontier is None
                or _position(fact.chunk) >= frontier.released_position
                or fact.terminal_work_id in request.work_specs):
            _fail('fact differs from the original released memory window')
        source = request.work_specs.get(fact.source_work_id)
        if (source is None or source.chunk is not None
                or fact.chunk.start_cursor.split_id not in source.source_split_ids
                or request.work_assignments.get(source.work_id) !=
                    (fact.allocation_id, fact.boot_id, fact.assignment_epoch)):
            _fail('source lacks its original captured or authenticated inherited member')
        if fact.source_ref is not None and fact.source_ref != fact.chunk.input_ref:
            _fail('source root is not the original source body')
        if fact.chunk.chunk_ordinal == 0:
            split = next((s for s in coordinator._physical.splits if s.split_id == fact.chunk.start_cursor.split_id), None)
            if (split is None or fact.chunk.start_cursor.next_sequence != 0
                    or fact.chunk.start_cursor.offset != split.start_cursor):
                _fail('retired split does not start at its sealed original cursor')
        if any(work.chunk is not None and work.chunk.domain_id == fact.domain_id
                and _position(work.chunk) == _position(fact.chunk) for work in request.work_specs.values()):
            _fail('retired range still has an active captured work')
        _work(coordinator, fact, retained=(request, facts))
    for domain in {f.domain_id for f in facts}:
        items = sorted((f for f in facts if f.domain_id == domain), key=lambda f: _position(f.chunk))
        for before, after in zip(items, items[1:]):
            if (_after(before.chunk) != _position(after.chunk)
                    or before.chunk.end_cursor.split_id == after.chunk.start_cursor.split_id
                    and before.chunk.end_cursor != after.chunk.start_cursor):
                _fail('retired source prefix has a gap or reordered cursor')
        if _after(items[-1].chunk) != request.chunk_frontiers[domain].released_position:
            _fail('retirement does not cover the released source head')
        image = coordinator._last_image
        prior = None if image is None else image.chunk_frontiers.get(domain)
        first = items[0].chunk
        if prior is None:
            split = next((s for s in coordinator._physical.splits if s.split_id == first.start_cursor.split_id), None)
            if (_position(first) != (0, 0) or first.start_cursor.next_sequence != 0
                    or split is None or first.start_cursor.offset != split.start_cursor):
                _fail('first unconfirmed retirement omits the original source head')
        elif _position(first) < prior.released_position:
            _fail('retirement precedes the original acknowledged frontier')
        # If the preceding ACK already compressed this domain, its output end
        # is the next range's source start; W release itself cannot supply it.
        previous = () if image is None else tuple(o for o in image.drained_outputs if o.domain_id == domain)
        if prior is not None and _position(first) != prior.released_position:
            if (not previous or _position(first) != (prior.next_split_ordinal, prior.next_chunk_ordinal)
                    or any(o.completion == 'terminal_satisfied' for o in previous)):
                _fail('retirement skips an unconfirmed original source position')
        for output in previous:
            cursor = output.end_cursors.get(first.start_cursor.split_id)
            if cursor is not None and cursor != first.start_cursor:
                _fail('retirement does not continue the original confirmed output boundary')
    return facts


def _workspace(coordinator, pending, *values):
    from demiflow.execution.contracts.control_memory import owned_control_memory
    bounds = coordinator._physical.bounds
    held = owned_control_memory((coordinator._physical, coordinator._last_image,
        coordinator._pending_control_values(), values), maximum=bounds.max_resident_bytes, unique=True)
    if held >= bounds.max_resident_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Retired output proof has no remaining workspace')
    return replace(bounds, max_resident_bytes=bounds.max_resident_bytes-held)


def _groups(coordinator, pending):
    from demiflow.execution.contracts.control_memory import owned_control_memory
    from demiflow.execution.contracts.record_codec import admit_workspace
    available = _workspace(coordinator, pending)
    # Admission precedes sorting/grouping; the original facts remain live.
    admit_workspace(2 * owned_control_memory(pending.memory_retirements,
        maximum=available.max_resident_bytes), available)
    result = {}
    for fact in pending.memory_retirements:
        result.setdefault((fact.domain_id, fact.output_custody['sink_id']), []).append(fact)
    return {key: tuple(sorted(values, key=lambda f: _position(f.chunk))) for key, values in result.items()}


def _range(coordinator, pending, domain, sink):
    """Bind the retired prefix to the same cut's actual source capture."""
    facts = _groups(coordinator, pending).get((domain, sink), ())
    if not facts:
        _fail('output has no registered original custody')
    starts, ends = {}, {}
    vector = {c.split_id: c for value in pending.chunk_projection.contributions for c in value.sources}
    for fact in facts:
        chunk = fact.chunk
        if pending.chunk_projection.request.work_assignments.get(fact.source_work_id) != (
                fact.allocation_id, fact.boot_id, fact.assignment_epoch):
            _fail('capture changed the original retirement source birth')
        source = vector.get(chunk.end_cursor.split_id)
        if source is None or source.next_sequence < chunk.end_cursor.next_sequence:
            _fail('retired range exceeds the original source capture')
        # Cursor authority includes snapshot, split and all retained source
        # state, not just a self-reported row count. At its exact end it must
        # equal the captured cursor byte-for-byte.
        if source.next_sequence == chunk.end_cursor.next_sequence and source != chunk.end_cursor:
            _fail('retired endpoint changed its original captured source cursor')
        starts.setdefault(chunk.start_cursor.split_id, chunk.start_cursor)
        ends[chunk.end_cursor.split_id] = chunk.end_cursor
    # The released W prefix must end exactly where the still captured source
    # window starts. Source progress beyond that prefix needs its own saved
    # body/active role; a larger cursor alone does not prove the missing rows.
    for split, end in ends.items():
        following = [work.chunk for work in pending.chunk_projection.request.work_specs.values()
                     if work.chunk is not None and work.chunk.domain_id == domain
                     and work.chunk.start_cursor.split_id == split]
        frontier = pending.chunk_projection.request.chunk_frontiers[domain]
        following.extend(work.chunk for work in frontier.ready_work if work.chunk.start_cursor.split_id == split)
        following.extend(chunk for chunk in frontier.building_chunks if chunk.start_cursor.split_id == split)
        following.extend(value.chunk for value in pending.chunk_projection.completions.values()
                         if value.chunk is not None and value.chunk.domain_id == domain
                         and value.chunk.start_cursor.split_id == split)
        next_cursor = min(following, key=_position).start_cursor if following else vector[split]
        if end != next_cursor:
            _fail('retired output and remaining captured source window are not adjacent')
    return facts, starts, ends


def plans(coordinator, pending):
    """Select continuous retired prefixes; remaining live work stays captured."""
    result = []
    for domain, sink in sorted(_groups(coordinator, pending)):
        facts, starts, ends = _range(coordinator, pending, domain, sink)
        from .drained import confirmed_work
        frontier = pending.request.chunk_frontiers[domain]
        finished = frontier.finished and _after(facts[-1].chunk) == (
            frontier.next_split_ordinal, frontier.next_chunk_ordinal)
        result.append(dict(domain_id=domain, sink_id=sink, start_cursors=starts, end_cursors=ends,
            completion='source_exhausted' if finished else 'prefix', cut_id=pending.request.cut_id,
            confirmed_work=confirmed_work(coordinator, {f.terminal_work_id for f in facts}, sink)))
    return tuple(result)


def validate(coordinator, pending, output, *, store):
    """Compare 12's durable delta with the actual original custody manifests."""
    from demiflow.execution.outputs.drained_validation import verify
    from .drained import confirmed_work
    facts, starts, ends = _range(coordinator, pending, output.domain_id, output.sink_id)
    plan = next(p for p in plans(coordinator, pending)
                if (p['domain_id'], p['sink_id']) == (output.domain_id, output.sink_id))
    if (dict(output.start_cursors) != starts or dict(output.end_cursors) != ends
            or output.completion != plan['completion']):
        _fail('durable output changed its original consumed source range')
    members = []
    for fact in facts:
        _workspace(coordinator, pending, facts, members, output)
        work, manifest = _work(coordinator, fact, retained=(facts, members, output))
        ref = fact.terminal_completion.sinks[output.sink_id]
        coordinator._retain_pending_root(pending, ref, store=store)
        members.append((work, ref))
        del manifest
    return verify(output, tuple(members), confirmed_work=confirmed_work(coordinator,
        {f.terminal_work_id for f in facts}, output.sink_id), store=store,
        bounds=_workspace(coordinator, pending, facts, members, output), action_id=coordinator._action.action_id)


def is_retired_prefix(cut, completions, output):
    """Distinguish an ACK's removed memory prefix from retained terminal work."""
    values = [value.chunk for value in completions.values() if value.chunk is not None
              and value.chunk.domain_id == output.domain_id]
    values.extend(work.chunk for work in cut.work_specs.values() if work.chunk is not None
                  and work.chunk.domain_id == output.domain_id)
    values.extend(work.chunk for work in cut.chunk_frontiers[output.domain_id].ready_work)
    values.extend(cut.chunk_frontiers[output.domain_id].building_chunks)
    return all(chunk.start_cursor.split_id not in output.end_cursors or
               output.end_cursors[chunk.start_cursor.split_id].next_sequence < chunk.start_cursor.next_sequence
               or output.end_cursors[chunk.start_cursor.split_id] == chunk.start_cursor
               for chunk in values)


def verify_confirmed(coordinator, cut, output, *, completions, store):
    """Recheck an authenticated ACK's compressed prefix and its actual bytes.

The original ACK authenticates the removed work membership. Requiring those
exited works or their input bodies here would resurrect W and violate the
retirement contract. The delta still has to be readable and adjacent to the
remaining source window; an unconfirmed caller must use validate instead.
    """
    from demiflow.execution.outputs.manifests import MANIFEST_MEDIA, validate_combined_manifest
    from demiflow.execution.outputs.ranges import verify_range
    from demiflow.execution.storage.reading import read_json_artifact
    from demiflow.execution.contracts.control_memory import owned_control_memory
    policy = coordinator._physical.chunk_policies[output.domain_id]
    frontier = cut.chunk_frontiers[output.domain_id]
    if (not set(output.start_cursors) <= set(policy.source_split_ids)
            or set(output.start_cursors) != set(output.end_cursors)
            or not output.start_cursors or output.completion not in ('prefix', 'source_exhausted')):
        _fail('confirmed memory output lost its source range')
    graph = coordinator._boundary_graph(retained=(cut, output, completions))
    if not any(node.kind == 'terminal' and node.occurrence_id in policy.occurrences
               and node.kernel.configuration.get('sink_id', node.kernel.kind) == output.sink_id
               for node in graph.nodes):
        _fail('confirmed memory output is outside its sealed terminal')
    cursors = {c.split_id: c for c in frontier.source_cursors}
    for split, start in output.start_cursors.items():
        end = output.end_cursors[split]
        if (split not in cursors or start.split_id != split or end.split_id != split
                or start.end_of_input or start.next_sequence > end.next_sequence
                or end.next_sequence > cursors[split].next_sequence
                or end.next_sequence == cursors[split].next_sequence and end != cursors[split]):
            _fail('confirmed memory output exceeds the saved source cursor')
        following = [work.chunk for work in cut.work_specs.values() if work.chunk is not None
                     and work.chunk.domain_id == output.domain_id and work.chunk.start_cursor.split_id == split]
        following.extend(work.chunk for work in frontier.ready_work if work.chunk.start_cursor.split_id == split)
        following.extend(chunk for chunk in frontier.building_chunks if chunk.start_cursor.split_id == split)
        following.extend(value.chunk for value in completions.values() if value.chunk is not None
                         and value.chunk.domain_id == output.domain_id and value.chunk.start_cursor.split_id == split)
        head = min(following, key=_position).start_cursor if following else cursors[split]
        if end != head:
            _fail('confirmed memory output leaves a hole before the remaining source window')
    if output.completion == 'source_exhausted' and (not frontier.finished
            or not all(c.end_of_input for c in output.end_cursors.values())):
        _fail('confirmed memory prefix cannot manufacture source EOF')
    bounds = coordinator._physical.bounds
    held = owned_control_memory((coordinator._physical, cut, output, graph),
        maximum=bounds.max_resident_bytes, unique=True)
    if held >= bounds.max_resident_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Confirmed memory proof exceeds its live workspace')
    bounds = replace(bounds, max_resident_bytes=bounds.max_resident_bytes-held)
    if output.data_ref.media_type != MANIFEST_MEDIA:
        _fail('confirmed output changed its original manifest format')
    value = read_json_artifact(store, output.data_ref, max_bytes=bounds.max_control_bytes, bounds=bounds)
    validate_combined_manifest(value, action_id=coordinator._action.action_id,
        sink_id=output.sink_id, bounds=bounds, kind='delta')
    if (value['total_rows'], value['total_bytes']) != (output.row_count, output.encoded_bytes):
        _fail('confirmed output changed its actual extent')
    for part in value['partitions']:
        if part['frontier'] != dict(work_id=None, stage_id=None, chunk=None):
            _fail('confirmed output is not its original compressed range')
        verify_range(part, part, start=0, original_start=0, original_end=part['rows'],
            store=store, bounds=bounds, schema_ref=value['schema_ref'])
    return frozenset()


def compact(coordinator, pending, projection):
    """Remove only saved source bodies proved covered by this candidate's output."""
    from demiflow.execution.contracts.chunk_boundary import source_range_identity
    from demiflow.execution.contracts.dataflow_codec import decode_wire_document
    from demiflow.execution.contracts.local_boundary import encode_local_boundary, LOCAL_BOUNDARY_MEDIA_V3
    from demiflow.execution.exchange.local_capture import read_saved_boundary
    if not pending.memory_retirements:
        return projection
    expected = set(_groups(coordinator, pending))
    outputs = {(o.domain_id, o.sink_id): o for o in pending.drained_outputs}
    if not expected <= outputs.keys():
        _fail('candidate cannot omit retained unconfirmed output')
    for key in expected:
        if outputs[key].completion == 'terminal_satisfied':
            from .drained import validate as validate_drained
            validate_drained(coordinator, outputs[key], projection.request, projection.completions,
                             store=pending.publication_store)
        else:
            validate(coordinator, pending, outputs[key], store=pending.publication_store)
    retired = {(f.domain_id, *_position(f.chunk)): f.chunk for f in pending.memory_retirements}
    retained_projection = (projection.request, projection.contributions, projection.completions, projection.boundaries)
    boundaries, values = dict(projection.boundaries), []
    for value in projection.contributions:
        work = projection.request.work_specs[value.work_id]
        if work.chunk is not None:
            values.append(value)
            continue
        original = boundaries[value.work_id]
        from demiflow.execution.contracts.control_memory import owned_control_memory
        from demiflow.execution.contracts.record_codec import admit_workspace
        workspace = _workspace(coordinator, pending, retained_projection, boundaries, values)
        admit_workspace(4 * owned_control_memory(original, maximum=workspace.max_resident_bytes), workspace)
        document = thaw_json(original)
        for name in ('building_chunks', 'ready_chunks', 'retained_chunks'):
            kept = []
            for encoded in document['chunk_state'][name]:
                chunk = decode_wire_document(encoded, type_name='WorkChunk',
                    bounds=_workspace(coordinator, pending, retained_projection, boundaries, values, document, kept))
                fact = retired.get((chunk.domain_id, *_position(chunk)))
                if fact is None:
                    kept.append(encoded)
                elif (name != 'retained_chunks' or source_range_identity(chunk, role='retained') !=
                        source_range_identity(fact, role='retained')):
                    _fail('source capture differs from the retired original source range')
            document['chunk_state'][name] = kept
        if document != thaw_json(original):
            workspace = _workspace(coordinator, pending, retained_projection, boundaries, values, document)
            raw = encode_local_boundary(document, bounds=workspace)
            ref = pending.publication_store.put(iter((raw,)), max_bytes=len(raw), media_type=LOCAL_BOUNDARY_MEDIA_V3)
            value = replace(value, local_boundary_ref=ref)
            coordinator._retain_contribution(pending, value)
            completion = projection.completions.get(value.work_id)
            del raw, document
            boundaries[value.work_id], pending.boundary_digests[value.work_id] = read_saved_boundary(value,
                work=work, graph=coordinator._boundary_graph(retained=(retained_projection, boundaries, values)),
                physical=coordinator._physical, store=pending.publication_store,
                bounds=_workspace(coordinator, pending, retained_projection, boundaries, values), completion=completion)
        values.append(value)
    return replace(projection, contributions=tuple(values), boundaries=boundaries)
