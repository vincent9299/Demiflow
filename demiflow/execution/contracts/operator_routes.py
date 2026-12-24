"""Original sealed identities and dense progress for incremental streams."""
from .dataflow_errors import DataflowError
from .operator_checkpoint import UNIT_SCHEMA, decode_operator_unit, operator_unit_id


def require_operator_incremental(spec):
    """Require an original whole-work route with explicit per-stream positions."""
    valid = (len(spec.producer_partitions) == len(spec.consumer_partitions) if spec.routing == 'forward'
              else spec.routing in ('hash', 'rebalance', 'broadcast', 'target')
              or spec.routing == 'adaptive' and spec.mode == 'memory_incremental'
              and not spec.keys and len(spec.consumer_partitions) >= 2)
    if (spec.mode not in ('memory_incremental', 'durable_incremental', 'finite_sealed') or not valid
            or spec.chunk_domain_id is not None or not spec.producer_partitions
            or not spec.consumer_partitions):
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Independent route requires its original whole-work adapter')


def operator_finite_outputs(physical, graph, occurrence):
    """Map original finite spool state keys to this producer's sealed edges."""
    from .recovery_contract import identity
    outgoing = {edge.edge_id for edge in graph.edges if edge.producer == occurrence}
    return {identity(['finite-spool', spec.channel_id]): spec for spec in physical.exchanges
            if spec.mode == 'finite_sealed' and spec.edge_id in outgoing}


def operator_route_targets(spec, producer_partition):
    """Return reachable destinations; the original router chooses actual rows."""
    require_operator_incremental(spec)
    if producer_partition not in spec.producer_partitions:
        raise DataflowError('FENCED', 'Independent route changed its original producer')
    index = spec.producer_partitions.index(producer_partition) if spec.routing == 'forward' else 0
    return ((spec.consumer_partitions[index],) if spec.routing == 'forward' else spec.consumer_partitions)


def operator_route_producers(spec, target_partition):
    """Return exactly the original upstream members of this destination."""
    require_operator_incremental(spec)
    if target_partition not in spec.consumer_partitions:
        raise DataflowError('FENCED', 'Independent route changed its original destination')
    return ((spec.producer_partitions[spec.consumer_partitions.index(target_partition)],)
            if spec.routing == 'forward' else spec.producer_partitions)


def route_unit(physical, occurrence, partition, *, run_id, action_id, bounds):
    """Derive one producer identity from the original stage and split mapping."""
    template = physical.operator_checkpoint['units'][occurrence]
    stage = next(stage for stage in physical.stages if stage.stage_id == template['stage_id'])
    if partition not in stage.partitions or template['scope_kind'] == 'chunk':
        raise DataflowError('FENCED', 'Independent stream changed its original whole-work scope')
    scope = partition
    if template['scope_kind'] == 'source':
        splits = [split.split_id for index, split in enumerate(
            split for split in physical.splits if split.source_id == occurrence)
            if stage.partitions[index % len(stage.partitions)] == partition]
        if len(splits) != 1:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Independent stream requires its original source-split adapter')
        scope, = splits
    return decode_operator_unit(dict(schema=UNIT_SCHEMA, run_id=run_id, action_id=action_id,
        plan_revision=physical.plan_revision, occurrence_id=occurrence, partition_id=partition,
        scope_kind=template['scope_kind'], scope_id=scope), bounds=bounds)


def input_stream(physical, edge, spec, *, run_id, action_id, partition, bounds, producer_partition=None):
    """Authenticate the upstream logical token independently of Record IDs."""
    require_operator_incremental(spec)
    if edge.edge_id != spec.edge_id or partition not in spec.consumer_partitions:
        raise DataflowError('FENCED', 'Independent input differs from its original channel')
    producers = operator_route_producers(spec, partition)
    if producer_partition is None and len(producers) == 1:
        producer_partition, = producers
    if producer_partition not in producers:
        raise DataflowError('FENCED', 'Independent input lacks its exact original producer')
    unit = route_unit(physical, edge.producer, producer_partition,
        run_id=run_id, action_id=action_id, bounds=bounds)
    return dict(producer_unit_id=operator_unit_id(unit, bounds=bounds), edge_id=edge.edge_id,
        output_port=edge.output_port, target_partition=partition, route_epoch=spec.route_epoch)


def incoming_units(physical, work, *, run_id, action_id, bounds):
    """List only foreign producers feeding this sealed original work."""
    templates = physical.operator_checkpoint['units']
    own = {occ for occ, value in templates.items() if value['stage_id'] == work.stage_id}
    edges = {edge for occ in own for edge in templates[occ]['inputs']}
    exchanges = {spec.edge_id: spec for spec in physical.exchanges}
    result = {}
    for occurrence, template in templates.items():
        if occurrence in own:
            continue
        for edge in edges.intersection(template['outputs']):
            spec = exchanges[edge]
            require_operator_incremental(spec)
            if work.partition_id not in spec.consumer_partitions:
                raise DataflowError('FENCED', 'Independent upstream changed its sealed destination')
            for producer in operator_route_producers(spec, work.partition_id):
                unit = route_unit(physical, occurrence, producer,
                    run_id=run_id, action_id=action_id, bounds=bounds)
                result[operator_unit_id(unit, bounds=bounds)] = unit
    return result


def confirmed_output_prefix(head, runtime, stream, *, bounds):
    """Require exact cumulative output coverage before deriving a channel tail."""
    from .operator_runtime import validate_operator_runtime_head
    validate_operator_runtime_head(runtime, head, bounds=bounds)
    if operator_unit_id(head['candidate']['unit'], bounds=bounds) != stream['producer_unit_id']:
        raise DataflowError('FENCED', 'Independent output prefix changed its original producer')
    through = runtime['output_positions'].get(stream['output_port'], 0)
    output = next((item for item in head['outputs'] if item['stream'] == stream), None)
    coverage = () if output is None else output['coverage']
    closed = stream['edge_id'] in runtime['closed_outputs']
    count = coverage[-1][1] if coverage else 0
    if count > through or coverage != (() if count == 0 else ((0, count),)):
        raise DataflowError('CORRUPT_ARTIFACT', 'Independent output prefix lacks its exact original output coverage')
    return count, runtime['finished'] or closed


def operator_work_prefix(facts, *, physical, graph, work, bounds):
    """Project confirmed whole-work facts into the original completion codec.

    Each admitted stream has exactly one ordinal per Record. Only a contiguous
    completed input or produced output supplies the natural completion count.
    Final demand also accounts for represented inputs withdrawn by original
    authority, while preserving their unfinished ranges in the local head.
    No per-delivery history is required by this proof.
    """
    from .local_boundary import checkpoint_stream_id, decode_checkpoint_prefix
    from .dataflow import thaw_json
    def through(ranges):
        if not ranges:
            return 0
        if len(ranges) != 1 or ranges[0][0] != 0:
            raise DataflowError('CORRUPT_ARTIFACT', 'Whole completion has an incomplete original prefix')
        return ranges[0][1]
    result = dict(inputs=[], outputs=[], output_positions=[])
    edges = {edge.edge_id: edge for edge in graph.edges}
    for spec in physical.exchanges:
        if spec.mode == 'finite_sealed':
            continue  # Original completion uses material-frame ranges, not dense route ordinals.
        edge = edges[spec.edge_id]
        if edge.producer in facts and edge.consumer in facts:
            continue  # Fused logical edges are not whole-work transport ports.
        for direction, occurrence in (('inputs', edge.consumer), ('outputs', edge.producer)):
            if occurrence not in facts:
                continue
            require_operator_incremental(spec)
            fact = facts[occurrence]
            unit = fact['unit']
            targets = ((work.partition_id,) if direction == 'inputs'
                       else operator_route_targets(spec, work.partition_id))
            for target in targets:
                producers = operator_route_producers(spec, target) if direction == 'inputs' else (work.partition_id,)
                for producer in producers:
                    stream = input_stream(physical, edge, spec, run_id=unit['run_id'], action_id=unit['action_id'],
                        partition=target, producer_partition=producer, bounds=bounds)
                    item = next((value for value in fact[direction] if value['stream'] == stream), None)
                    completion = fact.get('completion')
                    withdrawn = completion is not None and completion['reason'] == 'demand_satisfied'
                    if (item is not None and direction == 'inputs' and not withdrawn
                            and (item['pending'] or item['represented'] != item['completed'])):
                        raise DataflowError('CAPACITY_PENDING', 'Whole completion still owns original pending input')
                    # A final demand retains its pending holes. This transport
                    # prefix never changes those inputs into completed work.
                    field = 'represented' if withdrawn else 'completed'
                    count = through(() if item is None else item[field if direction == 'inputs' else 'coverage'])
                    if count:
                        result[direction].append(dict(stream=dict(kind='edge', edge_id=edge.edge_id,
                            producer_partition=producer, target_partition=target,
                            route_epoch=spec.route_epoch), through_route=count, rows=count))
    for occurrence, fact in facts.items():
        runtime = fact.get('runtime')
        if runtime is not None:
            from .operator_runtime import decode_operator_runtime
            runtime = decode_operator_runtime(runtime, bounds=bounds)
        positions = {} if runtime is None else dict(runtime['output_positions'])
        for item in fact['outputs']:
            port, count = item['stream']['output_port'], through(item['coverage'])
            expected = positions.get(port, count)
            if count > expected:
                raise DataflowError('CORRUPT_ARTIFACT', 'Stream count exceeds its original output count')
            positions[port] = expected
        remote_ports = {edges[spec.edge_id].output_port for spec in physical.exchanges
                        if edges[spec.edge_id].producer == occurrence and edges[spec.edge_id].consumer not in facts}
        result['output_positions'].extend(dict(occurrence_id=occurrence, partition_id=work.partition_id,
            output_port=port, end_output=count) for port, count in positions.items() if count and port in remote_ports)
    for direction in ('inputs', 'outputs'):
        result[direction].sort(key=lambda item: checkpoint_stream_id(item['stream']))
    result['output_positions'].sort(key=lambda item: (item['occurrence_id'], item['partition_id'], item['output_port']))
    return thaw_json(decode_checkpoint_prefix(result, bounds=bounds))


def validate_operator_output_counts(outputs, runtime, *, edge, spec, partition, bounds):
    """Verify all target prefixes against this producer's original row count.

    Hash/rebalance/adaptive/target choose one destination per row; broadcast chooses
    every reachable destination. Closed edges may retain an earlier prefix.
    No unselected row is added to any consumer's progress.
    """
    targets = operator_route_targets(spec, partition)
    total = runtime['output_positions'].get(edge.output_port, 0)
    counts = dict.fromkeys(targets, 0)
    for output in outputs:
        stream = output['stream']
        if stream['edge_id'] != edge.edge_id:
            continue
        target, ranges = stream['target_partition'], output['coverage']
        count = ranges[-1][1] if ranges else 0
        if (target not in counts or stream['output_port'] != edge.output_port
                or ranges != (() if count == 0 else ((0, count),))):
            raise DataflowError('CORRUPT_ARTIFACT', 'Output route lacks its exact dense original prefix')
        counts[target] = count
    values = tuple(counts.values()) if spec.routing == 'broadcast' else (sum(counts.values()),)
    closed = edge.edge_id in runtime['closed_outputs']
    if (len(set(values)) > 1
            or any(value > total or not closed and value != total for value in values)):
        raise DataflowError('CORRUPT_ARTIFACT', 'Routed prefixes differ from original producer output count')
    return values[0]
