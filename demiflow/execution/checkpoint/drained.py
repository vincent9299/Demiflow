"""The original coordinator's drained range membership and material checks."""
from demiflow.execution.contracts.dataflow import DrainedDomainOutput
from demiflow.execution.contracts.dataflow_errors import DataflowError
from .chunk_inheritance import identity_work
from .control_workspace import remaining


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


def validate(coordinator, output, cut, completions, *, store, confirmed=False, retained=()):
    if type(output) is not DrainedDomainOutput or output.cut_id != cut.cut_id:
        _fail('Drained output differs from its original frozen cut')
    pending = getattr(coordinator, '_pending', {}).get(cut.cut_id)
    if not confirmed and output.completion != 'terminal_satisfied' and pending is not None and any(
            (f.domain_id, f.output_custody['sink_id']) == (output.domain_id, output.sink_id)
            for f in pending.memory_retirements):
        from .memory_retirement import validate as validate_memory
        return validate_memory(coordinator, pending, output, store=store)
    policy = coordinator._physical.chunk_policies.get(output.domain_id)
    if (confirmed and policy is not None and policy.handoff_mode == 'memory_incremental'
            and output.completion != 'terminal_satisfied'):
        from .memory_retirement import is_retired_prefix, verify_confirmed
        if is_retired_prefix(cut, completions, output):
            return verify_confirmed(coordinator, cut, output, completions=completions, store=store)
    terminal = output.completion == 'terminal_satisfied'
    original_prefix = None
    if terminal:
        from demiflow.execution.contracts.dataflow import ArtifactRef, thaw_json
        from demiflow.execution.contracts.terminal_prefix import require_terminal_prefix_recovery
        if confirmed:
            require_terminal_prefix_recovery(output, bounds=remaining(coordinator, retained, output, cut, completions))
        prefix = output.terminal_prefix
        if output.schema != 'demiflow.drained_domain_output.v2' or prefix is None:
            _fail('Terminal output requires its original versioned consumption proof')
        if ((output.domain_id, output.sink_id) != (prefix['domain_id'], prefix['sink_id'])
                or output.row_count != sum(item['end'] - item['start'] for item in prefix['ranges'])):
            _fail('Terminal output changed its exact accepted domain, sink or incremental range')
        facts, starts, ends = terminal_members(coordinator, cut, completions, prefix, confirmed=confirmed,
                                               retained=(retained, output))
        if not confirmed:
            from demiflow.execution.contracts.terminal_prefix import CONSUMPTION_SCHEMA, CONSUMPTION_SCHEMA_V2
            raw = thaw_json(prefix)
            del raw['prior_ack'], raw['confirmed_work']
            raw['schema'] = CONSUMPTION_SCHEMA_V2 if raw.pop('member_proofs', None) is not None else CONSUMPTION_SCHEMA
            expected, _, _, _ = qualify_terminal(coordinator, cut, completions, raw,
                                                  retained=(retained, output, facts, starts, ends))
            if expected != prefix:
                _fail('Terminal output changed its original previous ACK qualification')
            del raw, expected
        original_prefix = {key: ArtifactRef(**value) for key, value in prefix['confirmed_work'].items()}
        reason = 'terminal_satisfied'
    else:
        facts, starts, ends = members(coordinator, cut, completions, output.domain_id, output.sink_id)
        frontier = cut.chunk_frontiers[output.domain_id]
        reason = 'source_exhausted' if frontier.finished else 'prefix'
    if (dict(output.start_cursors) != starts or dict(output.end_cursors) != ends or output.completion != reason):
        _fail('Drained output changes the original continuous consumed source range')
    from demiflow.execution.outputs.drained_validation import verify
    return verify(output, facts, confirmed_work=original_prefix if terminal else None if confirmed else confirmed_work(
        coordinator, {work.work_id for work, _ in facts}, output.sink_id), store=store,
        bounds=remaining(coordinator, retained, output, cut, completions, facts, starts, ends, original_prefix), action_id=coordinator._action.action_id,
        **({'terminal_prefix': output.terminal_prefix} if terminal else {}))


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
    coordinator._retain_pending_root(pending, output.data_ref, store=pending.publication_store)
    from demiflow.execution.contracts.terminal_prefix import terminal_prefix_roots
    for ref in terminal_prefix_roots(output.terminal_prefix):
        coordinator._retain_pending_root(pending, ref, store=pending.publication_store)
    if pending.chunk_projection is None:
        pending.chunk_projection = project_candidate(coordinator, pending, store=pending.publication_store)
    projection = pending.chunk_projection
    validate(coordinator, output, projection.request, projection.completions, store=pending.publication_store)
    pending.drained_outputs = tuple(sorted((*pending.drained_outputs, output),
                                           key=lambda item: (item.domain_id, item.sink_id)))


def terminal_members(coordinator, cut, completions, prefix, *, confirmed=False, retained=()):
    """Bind actual accepted output to the sealed take and original completed work."""
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.execution.contracts.terminal_prefix import (
        validate_terminal_prefix_owner, validate_terminal_completion_stop, PREFIX_SCHEMA, PREFIX_SCHEMA_V2)
    graph = coordinator._boundary_graph()
    original_prefix = prefix
    bounds = remaining(coordinator, retained, cut, completions, prefix, graph)
    declaration = coordinator._action.declaration
    node = next((node for node in graph.nodes if node.occurrence_id == prefix['terminal_id']
                 and node.kind == 'terminal' and node.occurrence_id in graph.terminals), None)
    if (declaration.get('kind') != 'take' or node is None
            or node.kernel.configuration.get('sink_id', node.kernel.kind) != prefix['sink_id']):
        _fail('Terminal prefix is not the original sealed take output')
    prefix = validate_terminal_prefix_owner(prefix, action_id=coordinator._action.action_id,
        plan_id=coordinator._physical.plan_id, plan_revision=cut.plan_revision,
        terminal_id=node.occurrence_id, limit=declaration.get('arguments', {}).get('limit'), bounds=bounds)
    policy = coordinator._physical.chunk_policies.get(prefix['domain_id'])
    frontier = cut.chunk_frontiers.get(prefix['domain_id'])
    if (prefix['cut_id'] != cut.cut_id or policy is None or frontier is None
            or node.occurrence_id not in policy.occurrences):
        _fail('Terminal prefix differs from its original cut and domain')
    if confirmed:
        if prefix['schema'] not in (PREFIX_SCHEMA, PREFIX_SCHEMA_V2):
            _fail('Confirmed terminal output lacks its original qualified prefix')
        prior = prefix['prior_ack']
        if prior is not None and prior['sequence'] >= cut.sequence:
            _fail('Terminal prefix invents a future or current ACK')
    from .terminal_members import original_members
    originals = original_members(coordinator, cut, completions, prefix, confirmed=confirmed,
                                  retained=(retained, graph, original_prefix))
    values, starts, ends, previous = [], {}, {}, None
    for item in prefix['ranges']:
        work, value, kind, _ = originals[item['work_id']]
        if (value is None or value.chunk is None or value.chunk.domain_id != policy.domain_id
                or (value.chunk.split_ordinal, value.chunk.chunk_ordinal, value.chunk.last_in_split)
                   != (item['split_ordinal'], item['chunk_ordinal'], item['last_in_split'])
                or value.sinks.get(prefix['sink_id']) != ArtifactRef(**item['data_ref'])):
            _fail('Terminal prefix lacks its exact original completed output')
        stage = next((stage for stage in coordinator._physical.stages if stage.stage_id == work.stage_id), None)
        if stage is None or node.occurrence_id not in stage.occurrences or work.partition_id not in stage.partitions:
            _fail('Terminal range belongs to another original terminal work')
        if item['end'] < item['total_rows'] and (value.work_id in frontier.retained_deliveries
                or frontier.head_output_rows != item['end']):
            _fail('Partial terminal prefix differs from the original unconsumed head')
        chunk = value.chunk
        if previous is None:
            if kind == 'current' and (chunk.split_ordinal, chunk.chunk_ordinal) != frontier.released_position:
                _fail('Terminal prefix skips the original unreleased source head')
        elif chunk.split_ordinal == previous.split_ordinal and chunk.start_cursor != previous.end_cursor:
            _fail('Terminal prefix changes its original consecutive source cursors')
        starts.setdefault(chunk.start_cursor.split_id, chunk.start_cursor)
        ends[chunk.end_cursor.split_id] = chunk.end_cursor
        if value.completion_reason == 'terminal_satisfied':
            from .satisfaction import validate as validate_satisfaction
            validate_satisfaction(coordinator, value, prefix=prefix)
        values.append((work, value.sinks[prefix['sink_id']]))
        previous = chunk
    # Upstream early exits must carry the same actual stop authorization too.
    for value in completions.values():
        belongs = (value.chunk is not None and value.chunk.domain_id == policy.domain_id
                   or value.chunk is None and {cursor.split_id for cursor in value.sources} & set(policy.source_split_ids))
        if value.completion_reason == 'terminal_satisfied' and belongs:
            from .satisfaction import validate as validate_satisfaction
            from .satisfaction import all_facts
            facts = all_facts(value)
            validate_satisfaction(coordinator, value,
                prefix=None if facts and all(f['kind'] == 'local_limit' for f in facts) else prefix)
    return tuple(values), starts, ends


def qualify_terminal(coordinator, cut, completions, consumption, *, retained=()):
    from dataclasses import asdict
    from demiflow.execution.contracts.terminal_prefix import qualify_terminal_prefix, CONSUMPTION_SCHEMA, CONSUMPTION_SCHEMA_V2
    from demiflow.execution.contracts.terminal_prefix import freeze_terminal_prefix
    original_consumption = consumption
    consumption = freeze_terminal_prefix(consumption, bounds=remaining(coordinator, retained, cut, completions, consumption))
    if consumption['schema'] not in (CONSUMPTION_SCHEMA, CONSUMPTION_SCHEMA_V2):
        _fail('New terminal preparation requires original consumption facts')
    facts, starts, ends = terminal_members(coordinator, cut, completions, consumption,
                                           retained=(retained, original_consumption))
    previous = coordinator._last_image
    roots = confirmed_work(coordinator, {work.work_id for work, _ in facts}, consumption['sink_id'])
    if roots and (previous is None or not set(roots.values()) <= set(previous.material_roots)):
        _fail('Terminal prefix lacks its previous ACK material roots')
    prior = (None if previous is None else dict(commit_id=previous.commit_id,
        cut_id=previous.cut.cut_id, sequence=previous.cut.sequence))
    from .terminal_members import original_members, member_proofs
    retained = (retained, original_consumption, facts, starts, ends, roots, prior)
    originals = original_members(coordinator, cut, completions, consumption, retained=retained)
    proofs = (member_proofs(originals, bounds=remaining(coordinator, retained, cut, completions, consumption, originals))
              if consumption['schema'] == CONSUMPTION_SCHEMA_V2 or any(v[2] == 'retired' for v in originals.values()) else None)
    return qualify_terminal_prefix(consumption, prior_ack=prior,
        confirmed_work={key: asdict(ref) for key, ref in roots.items()},
        bounds=remaining(coordinator, retained, cut, completions, consumption, originals, proofs),
        member_proofs=proofs), facts, starts, ends


def validate_outputs(coordinator, cut, completions, outputs, *, store, confirmed=False):
    """Verify every range and require actual accepted proof for every early stop."""
    from demiflow.execution.contracts.terminal_prefix import validate_terminal_completion_stop
    covered, prefixes = {}, []
    for output in outputs:
        members = validate(coordinator, output, cut, completions, store=store, confirmed=confirmed,
                           retained=(outputs, covered, prefixes))
        old = covered.get(output.sink_id, frozenset())
        if old & members:
            _fail('Drained domains overlap the same original terminal work')
        covered[output.sink_id] = old | members
        if output.completion == 'terminal_satisfied':
            prefixes.append(output.terminal_prefix)
    for value in completions.values():
        if value.completion_reason != 'terminal_satisfied':
            continue
        from .satisfaction import validate as validate_satisfaction
        validate_satisfaction(coordinator, value)
        from .satisfaction import all_facts
        facts = all_facts(value)
        if facts and all(f['kind'] in ('local_limit', 'downstream_satisfied') for f in facts):
            continue  # Original work completion, never a whole-action take.
        from demiflow.execution.contracts.terminal_prefix import terminal_satisfaction_digest
        matches = [prefix for prefix in prefixes if (
            any(f['kind'] == 'action_take' and f['occurrence_id'] == prefix['terminal_id'] for f in facts)
            and (value.chunk is None or value.chunk.domain_id == prefix['domain_id'])) or (
            not facts and value.terminal_stop_digest ==
            terminal_satisfaction_digest(prefix, bounds=remaining(coordinator, cut, completions, outputs, covered, prefixes)))]
        if len(matches) != 1:
            _fail('Early completion lacks its exact accepted terminal prefix')
        validate_satisfaction(coordinator, value, prefix=matches[0])
    return covered


def satisfied_domains(coordinator, cut, outputs):
    """Project final coverage from already byte-verified original prefixes.

    Commit and cold recovery must call validate_outputs first. This projection
    changes no source EOF or frontier and grants no material release.
    """
    from demiflow.execution.contracts.terminal_prefix import validate_terminal_prefix_owner
    graph, result = coordinator._boundary_graph(), set()
    terminals = {node.occurrence_id: node.kernel.configuration.get('sink_id', node.kernel.kind)
                 for node in graph.nodes if node.kind == 'terminal' and node.occurrence_id in graph.terminals}
    actual = {}
    for output in outputs:
        if output.completion != 'terminal_satisfied':
            continue
        prefix = output.terminal_prefix
        if (coordinator._action.declaration.get('kind') != 'take' or prefix is None
                or prefix['cut_id'] != cut.cut_id or terminals.get(prefix['terminal_id']) != output.sink_id):
            _fail('Final terminal proof differs from its sealed action and cut')
        validate_terminal_prefix_owner(prefix, action_id=coordinator._action.action_id,
            plan_id=coordinator._physical.plan_id, plan_revision=cut.plan_revision,
            terminal_id=prefix['terminal_id'],
            limit=coordinator._action.declaration.get('arguments', {}).get('limit'),
            bounds=remaining(coordinator, cut, outputs, graph, result, terminals, actual))
        actual.setdefault(output.domain_id, set()).add(prefix['terminal_id'])
    for domain, policy in coordinator._physical.chunk_policies.items():
        required = set(policy.occurrences) & terminals.keys()
        if required and actual.get(domain) == required:
            # No current computation may disappear behind output satisfaction.
            for key, work in cut.work_specs.items():
                belongs = (work.chunk is not None and work.chunk.domain_id == domain
                    or work.chunk is None and set(work.source_split_ids) & set(policy.source_split_ids))
                if belongs and key not in cut.handoff_completions:
                    _fail('Final terminal proof cannot replace active computation')
            result.add(domain)
    return frozenset(result)
