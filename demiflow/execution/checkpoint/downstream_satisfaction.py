"""R4 graph and same-cut authentication of flat downstream demand evidence."""
from demiflow.execution.contracts.dataflow import PartitionWork
from demiflow.execution.contracts.dataflow_errors import DataflowError
from .control_workspace import remaining


def _fail(message):
    raise DataflowError('FENCED', 'Downstream satisfaction: ' + message)


def work_value(value, *, bounds):
    """Read 16's original typed work payload or 11's persisted wire frame."""
    if type(value) is PartitionWork:
        return value
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.execution.contracts.dataflow_codec import decode_wire_document
    value = thaw_json(value)
    if value.get('schema') == 'demiflow.partition_work.v1':
        # The public R4 format carries PartitionWork's closed payload. These
        # are its existing whole/chunk wire versions, not a new work identity.
        value = dict(schema='demiflow.runtime_wire.v6' if value.get('chunk') is not None
                     else 'demiflow.runtime_wire.v5', type='PartitionWork', payload=value)
    return decode_wire_document(value, type_name='PartitionWork', bounds=bounds)


def validate(coordinator, completion, fact, graph, *, cut=None, completions=None, completion_for=None):
    """Prove every branch to original Limit inputs, without granting EOF.

    The authenticated completion carries 03's original authorization. A retired
    origin keeps that original birth; an origin or consumer present in this cut
    must additionally match the cut's exact work, epoch and received completion.
    """
    from demiflow.execution.contracts.work_satisfaction import freeze_work_satisfaction
    from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id, compute_chunk_work_id
    from demiflow.execution.exchange.streams import exchange_stream_targets
    from .satisfaction import all_facts
    if completion.completion_reason not in ('terminal_satisfied', 'source_exhausted', 'chunk_exhausted'):
        _fail('cancelled or failed work cannot become satisfied completion')
    bounds = remaining(coordinator, completion, fact, graph, cut, completions)
    stages = {s.stage_id: s for s in coordinator._physical.stages}
    nodes = {n.occurrence_id: n for n in graph.nodes}
    specs = {e.edge_id: e for e in coordinator._physical.exchanges}
    scope = coordinator._action.context.ref.run_id, coordinator._action.action_id, coordinator._physical.plan_id, coordinator._physical.plan_revision
    origins, owners, rows = {}, {}, {}

    def work(item, epoch, birth=None):
        value = work_value(item, bounds=remaining(coordinator, completion, fact, graph,
            cut, completions, origins, owners, rows))
        stage = stages.get(value.stage_id)
        coords = scope[1], scope[3], value.stage_id, value.partition_id
        expected = (compute_whole_work_id(*coords) if value.chunk is None else
            compute_chunk_work_id(*coords, value.chunk.domain_id, value.chunk.split_ordinal, value.chunk.chunk_ordinal))
        if (stage is None or value.partition_id not in stage.partitions or value.work_id != expected
                or type(epoch) is not int or epoch <= 0):
            _fail('work differs from its sealed coordinates or epoch')
        if value.chunk is not None:
            from demiflow.execution.contracts.chunk_work import validate_chunk_work
            validate_chunk_work(value, action_id=scope[1], plan_revision=scope[3],
                stages=coordinator._physical.stages, splits=coordinator._physical.splits,
                policies=coordinator._physical.chunk_policies, bounds=bounds)
        previous = owners.setdefault(value.work_id, (value, epoch))
        if previous != (value, epoch):
            _fail('one original consumer changed work or epoch')
        if cut is not None and value.work_id in cut.work_specs:
            assigned = cut.work_assignments[value.work_id]
            if (cut.work_specs[value.work_id] != value or assigned[2] != epoch
                    or birth is not None and assigned[:2] != birth):
                _fail('origin or consumer differs from this cut ownership')
        return value

    for origin in fact['origins']:
        local = freeze_work_satisfaction(origin['satisfaction'], bounds=remaining(coordinator,
            completion, fact, graph, cut, completions, origins, owners, rows))
        original = work(origin['work'], local['assignment_epoch'], (origin['allocation_id'], origin['boot_id']))
        if ((origin['run_id'], local['action_id'], local['plan_id'], local['plan_revision']) != scope
                or local['schema'] != 'demiflow.work_satisfaction.v2' or local['kind'] != 'local_limit'
                or local['work_id'] != original.work_id):
            _fail('origin is not the original local Limit authorization')
        node = nodes.get(local['occurrence_id'])
        ports = {(e.consumer, e.input_port) for e in graph.edges if e.consumer == local['occurrence_id']}
        if (node is None or node.kernel.kind != 'LimitOp'
                or node.kernel.configuration.get('limit') != local['limit']
                or local['accepted_rows'] != local['limit']
                or node.occurrence_id not in stages[original.stage_id].occurrences
                or {(p['occurrence_id'], p['input_port']) for p in local['satisfied_ports']} != ports):
            _fail('origin changed its sealed Limit or logical inputs')
        key = local['satisfaction_id']
        if key in origins:
            _fail('origin is duplicated')
        origins[key] = original, local
        received = (completion_for(original.work_id, (origins, owners, rows, local)) if completion_for is not None else
                    None if completions is None else completions.get(original.work_id))
        if received is not None and (
                (received.run_id, received.allocation_id, received.boot_id, received.assignment_epoch) !=
                (origin['run_id'], origin['allocation_id'], origin['boot_id'], local['assignment_epoch'])
                or local not in all_facts(received)):
            _fail('origin differs from the received same-cut completion')
        remaining(coordinator, completion, fact, graph, cut, completions, origins, owners, received)
        del received
    for row in fact['demand_edges']:
        consumer = work(row['consumer_work'], row['consumer_assignment_epoch'])
        stream = row['stream']
        edge = next((e for e in graph.edges if e.edge_id == stream['edge_id']), None)
        spec = specs.get(stream['edge_id'])
        if (edge is None or spec is None or stream['kind'] != 'edge'
                or stream['route_epoch'] != spec.route_epoch
                or stream['target_partition'] != consumer.partition_id
                or consumer.partition_id not in exchange_stream_targets(spec, stream['producer_partition'])
                or edge.consumer not in stages[consumer.stage_id].occurrences
                or not row['origin_ids'] or not set(row['origin_ids']) <= origins.keys()):
            _fail('demand edge changes its route, consumer or origin')
        key = stream['edge_id'], stream['producer_partition'], stream['target_partition'], consumer.work_id
        if key in rows:
            _fail('demand edge is duplicated')
        rows[key] = consumer, frozenset(row['origin_ids'])
    if not origins or not rows:
        _fail('stop has no original demand evidence')
    target = stages.get(completion.stage_id)
    if target is None or completion.partition_id not in target.partitions:
        _fail('target lost its sealed stage')
    used_rows, used_origins, active = set(), set(), set()
    def prove(occurrence, port, stage_id, partition, work_id, allowed):
        coordinator._action.context.check_stop()
        key = occurrence, port, work_id
        if key in active:
            _fail('demand proof contains a cycle')
        hits = {sid for sid in allowed if origins[sid][0].work_id == work_id
                and (occurrence, port) in {(p['occurrence_id'], p['input_port'])
                    for p in origins[sid][1]['satisfied_ports']}}
        if hits:
            used_origins.update(hits)
            return hits
        active.add(key)
        outgoing = [e for e in graph.edges if e.producer == occurrence]
        if not outgoing:
            _fail('a still-needed branch has no Limit origin')
        result = set()
        for edge in outgoing:
            if edge.consumer in stages[stage_id].occurrences:
                result.update(prove(edge.consumer, edge.input_port, stage_id, partition, work_id, allowed))
                continue
            spec = specs.get(edge.edge_id)
            if spec is None:
                _fail('cross-work branch lacks its sealed exchange')
            for destination in exchange_stream_targets(spec, partition):
                selected = [(k, v) for k, v in rows.items() if k[:3] == (edge.edge_id, partition, destination)]
                if not selected:
                    _fail('proof omits a consumer or shared branch')
                if cut is not None:
                    required = {w.work_id for w in cut.work_specs.values()
                        if w.partition_id == destination and edge.consumer in stages[w.stage_id].occurrences}
                    if not required <= {v[0].work_id for _, v in selected}:
                        _fail('proof omits an actual same-cut consumer')
                for row_key, (consumer, ids) in selected:
                    if not ids <= allowed:
                        _fail('multi-hop propagation changed its origin set')
                    used_rows.add(row_key)
                    found = prove(edge.consumer, edge.input_port, consumer.stage_id,
                                  destination, consumer.work_id, ids)
                    if found != set(ids):
                        _fail('demand row names an unrelated origin')
                    result.update(found)
        active.remove(key)
        return result
    for port in fact['affected_inputs']:
        if port['occurrence_id'] not in target.occurrences:
            _fail('stop expands beyond target inputs')
        prove(port['occurrence_id'], port['input_port'], completion.stage_id,
              completion.partition_id, completion.work_id, frozenset(origins))
    if used_rows != rows.keys() or used_origins != origins.keys():
        _fail('proof includes unused origins or unrelated demand edges')
    remaining(coordinator, completion, fact, graph, cut, completions, origins, owners, rows,
              stages, nodes, specs, used_rows, used_origins, active)
    return fact


def image_material(coordinator, image, *, require_roots):
    """Validate the current image only; return 16's exact evidence roots."""
    from demiflow.execution.contracts.work_satisfaction import work_satisfaction_roots
    from .satisfaction import all_facts
    roots = set()
    contributions = {c.work_id:c for c in image.contributions if c.completion_ref is not None}
    graph = None
    for contribution in image.contributions:
        if contribution.completion_ref is None:
            continue
        value = coordinator._read_boundary_completion(contribution,
            bounds=remaining(coordinator, image, contributions, roots, graph))
        for fact in all_facts(value):
            if fact['kind'] != 'downstream_satisfied':
                continue
            if graph is None:
                graph = coordinator._boundary_graph(retained=(image, contributions, roots, value))
            def original(work_id, retained):
                member = contributions.get(work_id)
                return (None if member is None else coordinator._read_boundary_completion(member,
                    bounds=remaining(coordinator, image, contributions, roots, graph, value, fact, retained)))
            current = contribution.cut_id == image.cut.cut_id
            if not current and image.completed_work.get(contribution.work_id) != contribution.completion_ref:
                _fail('inherited demand lost its exact completed-work root')
            # A retained completion keeps the authorization of its own birth.
            # A later attempt may run the same logical consumer at a new epoch;
            # that does not rewrite this already confirmed immutable evidence.
            validate(coordinator, value, fact, graph,
                cut=image.cut if current else None, completion_for=original if current else None)
            roots.update(work_satisfaction_roots(fact,
                bounds=remaining(coordinator, image, contributions, roots, graph, value, fact)))
        # Do not accumulate unrelated completed records in the control window.
        fact = original = None
        del value
    if require_roots and not roots <= set(image.material_roots):
        _fail('current ACK omits original demand evidence material')
    return tuple(sorted(roots, key=lambda r: (r.store_id, r.key)))


def satisfied_domains(coordinator, image):
    """Directed source stops close drained domains, never their EOF flags.

    Material and actual boundaries are verified before this projection on both
    publication and recovery. An active computation or unhanded chunk cannot
    disappear behind a downstream authorization.
    """
    from .satisfaction import satisfied_source_splits
    stops, result = {}, set()
    for contribution in image.contributions:
        if contribution.completion_ref is not None:
            value = coordinator._read_boundary_completion(contribution,
                bounds=remaining(coordinator, image, stops, result))
            affected = satisfied_source_splits(value)
            for cursor in value.sources:
                if cursor.split_id in affected:
                    if stops.setdefault(cursor.split_id, cursor) != cursor:
                        _fail('directed sources disagree on their actual completed cursor')
            del value
    for domain, policy in coordinator._physical.chunk_policies.items():
        frontier = image.chunk_frontiers[domain]
        cursors = {c.split_id:c for c in frontier.source_cursors}
        if (not policy.source_split_ids or not set(policy.source_split_ids) <= cursors.keys()
                or any(not cursors[key].end_of_input and key not in stops for key in policy.source_split_ids)):
            continue
        if any(not cursors[key].end_of_input and cursors[key] != stops[key]
               for key in policy.source_split_ids):
            _fail('directed source differs from its actual domain frontier')
        if frontier.building_chunks or frontier.ready_work:
            _fail('directed stop cannot replace unhanded chunk material')
        for key, work in image.cut.work_specs.items():
            belongs = (work.chunk is not None and work.chunk.domain_id == domain
                or work.chunk is None and set(work.source_split_ids) & set(policy.source_split_ids))
            if belongs and key not in image.cut.handoff_completions and key not in image.completed_work:
                _fail('directed stop cannot replace active computation')
        result.add(domain)
    return frozenset(result)
