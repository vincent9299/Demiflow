"""Authenticate original work satisfaction without granting EOF or fresh demand."""
from demiflow.execution.contracts.dataflow_errors import DataflowError


def validate(coordinator, completion, *, prefix=None, require=False):
    """Check the original sealed action/Limit and exact work/epoch authorization.

Whole local Limit completion stays a whole-work fact. Chunk action take also
requires 13's stronger accepted-output prefix; the work authorization cannot
replace that material proof. Legacy chunk proofs retain their original codec.
    """
    values = getattr(completion, 'work_satisfactions', None)
    if values is not None:
        from demiflow.execution.contracts.work_satisfaction import validate_work_completion_satisfactions
        values = validate_work_completion_satisfactions(completion, values, bounds=coordinator._physical.bounds)
        for facts in values:
            _validate_fact(coordinator, completion, facts,
                prefix=prefix if facts['kind'] == 'action_take' else None)
        if prefix is not None and not any(f['kind'] == 'action_take' for f in values):
            raise DataflowError('FENCED', 'Local Limits cannot authorize a whole-action prefix')
        return values
    facts = getattr(completion, 'work_satisfaction', None)
    if facts is None:
        if require and completion.chunk is None and completion.completion_reason == 'terminal_satisfied':
            raise DataflowError('FENCED', 'Whole early completion lacks its original work satisfaction')
        if prefix is not None:
            from demiflow.execution.contracts.terminal_prefix import validate_terminal_completion_stop
            validate_terminal_completion_stop(completion, prefix, bounds=coordinator._physical.bounds)
        return None
    from demiflow.execution.contracts.work_satisfaction import validate_work_completion_satisfaction
    facts = validate_work_completion_satisfaction(completion, facts, bounds=coordinator._physical.bounds)
    _validate_fact(coordinator, completion, facts, prefix=prefix)
    return facts


def validate_boundary(coordinator, completion, boundary):
    """Match frozen authorization inputs to the later actual saved boundary.

    Other branches may advance a shared stream. A frozen processed range may
    never move backwards; a pending range must still be pending or processed.
    """
    from demiflow.execution.contracts.local_boundary import (
        checkpoint_ranges_contain, checkpoint_block_matches, merge_checkpoint_ranges)
    validate(coordinator, completion)
    actual = {entry['input_id']: entry for entry in boundary['inputs']}
    pending = {entry['input_id']: entry for entry in boundary['pending_inputs']}
    def contains(values, original):
        coverage = original['coverage']
        if any(v['stream'] != original['stream'] or v['port'] != original['port']
               or v['coverage']['kind'] != coverage['kind'] for v in values):
            return False
        covers = [v['coverage'] for v in values]
        if coverage['kind'] == 'finite':
            return (all(c['manifest_ref'] == coverage['manifest_ref'] for c in covers)
                and checkpoint_ranges_contain(merge_checkpoint_ranges([r for c in covers for r in c['ranges']]), coverage['ranges']))
        if coverage['kind'] == 'source':
            ranges = [r for c in covers for r in ([[0, c['through']]] if c['through'] else []) + list(c['complete'])]
            expected = ([[0, coverage['through']]] if coverage['through'] else []) + list(coverage['complete'])
            return checkpoint_ranges_contain(merge_checkpoint_ranges(ranges), expected)
        for block in coverage['blocks']:
            if any(block['last_route_sequence'] < c['through_route'] for c in covers):
                # The saved boundary's original 11 proof authenticates this
                # compacted route prefix; a later shared input may advance it.
                continue
            rows = [r for c in covers for b in c['blocks'] if checkpoint_block_matches(block, b) for r in b['rows']]
            if not checkpoint_ranges_contain(merge_checkpoint_ranges(rows), block['rows']):
                return False
        return max((c['through_route'] for c in covers), default=0) >= coverage['through_route']
    for facts in all_facts(completion):
        frontier = facts.get('boundary_frontier')
        if frontier is None:
            continue
        for role in ('inputs', 'pending_inputs'):
            for entry in frontier[role]:
                key = entry['input_id']
                values = [v for v in (actual.get(key), pending.get(key) if role == 'pending_inputs' else None) if v is not None]
                if not values or not contains(values, entry):
                    raise DataflowError('FENCED', 'Completion moved behind its original satisfaction boundary')
    return boundary


def all_facts(completion):
    """Expose the original set without promoting a legacy fact to a new version."""
    values = getattr(completion, 'work_satisfactions', None)
    if values is not None:
        return values
    value = getattr(completion, 'work_satisfaction', None)
    return () if value is None else (value,)


def _validate_fact(coordinator, completion, facts, *, prefix):
    if (facts['action_id'], facts['plan_id'], facts['plan_revision']) != (
            coordinator._action.action_id, coordinator._physical.plan_id, coordinator._physical.plan_revision):
        raise DataflowError('FENCED', 'Work satisfaction belongs to another sealed action')
    graph = coordinator._boundary_graph(retained=completion)
    downstream = facts['kind'] == 'downstream_satisfied'
    node = None if downstream else next((n for n in graph.nodes if n.occurrence_id == facts['occurrence_id']), None)
    if downstream:
        from .downstream_satisfaction import validate as validate_downstream
        if prefix is not None:
            raise DataflowError('FENCED', 'Downstream demand cannot authorize a whole-action prefix')
        validate_downstream(coordinator, completion, facts, graph)
    elif facts['kind'] == 'consumer_close':
        from ..contracts.operator_checkpoint_spec import CLOSE_SCHEMAS, RUN_CLOSE_SCHEMAS
        declaration = coordinator._action.declaration
        if (node is None or node.kind != 'terminal' or node.occurrence_id not in graph.terminals
                or node.kernel.kind not in ('iter_rows', 'iter_batches') + (('run',) if
                    (coordinator._physical.operator_checkpoint or {}).get('schema') in RUN_CLOSE_SCHEMAS else ())
                or declaration.get('kind') != node.kernel.kind or prefix is not None
                or (coordinator._physical.operator_checkpoint or {}).get('schema')
                    not in CLOSE_SCHEMAS):
            raise DataflowError('FENCED', 'Consumer close differs from its original independent iterator')
    elif facts['kind'] == 'action_take':
        declaration = coordinator._action.declaration
        if (node is None or node.kind != 'terminal' or node.occurrence_id not in graph.terminals
                or declaration.get('kind') != 'take'
                or declaration.get('arguments', {}).get('limit') != facts['limit']):
            raise DataflowError('FENCED', 'Work satisfaction differs from the original take declaration')
        if prefix is not None and any(facts[key] != prefix[other] for key, other in (
                ('occurrence_id', 'terminal_id'), ('limit', 'limit'), ('accepted_rows', 'accepted_rows'))):
            raise DataflowError('FENCED', 'Work satisfaction differs from the accepted terminal prefix')
    elif (node is None or node.kernel.kind != 'LimitOp'
            or node.kernel.configuration.get('limit') != facts['limit'] or prefix is not None):
        raise DataflowError('FENCED', 'Local Limit cannot authorize a different limit or whole-action prefix')
    stage = next((s for s in coordinator._physical.stages if s.stage_id == completion.stage_id), None)
    if stage is None or completion.partition_id not in stage.partitions:
        raise DataflowError('FENCED', 'Work satisfaction lost its original stage partition')
    reachable = set(stage.occurrences)
    for _ in graph.nodes:
        expanded = reachable | {edge.consumer for edge in graph.edges if edge.producer in reachable}
        if expanded == reachable:
            break
        reachable = expanded
    if not downstream and facts['occurrence_id'] not in reachable:
        raise DataflowError('FENCED', 'Work satisfaction names an unrelated graph branch')
    if 'satisfied_ports' in facts:
        expected = {(edge.consumer, edge.input_port) for edge in graph.edges if edge.consumer == facts['occurrence_id']}
        actual = {(port['occurrence_id'], port['input_port']) for port in facts['satisfied_ports']}
        if actual != expected:
            raise DataflowError('FENCED', 'Satisfaction changed the sealed logical input ports')
    entries = ((*facts['boundary_frontier']['inputs'], *facts['boundary_frontier']['pending_inputs'])
               if 'boundary_frontier' in facts else facts['consumption_frontier'])
    for entry in entries:
        port, stream = entry['port'], entry['stream']
        if port['occurrence_id'] not in stage.occurrences:
            raise DataflowError('FENCED', 'Work satisfaction changed its original affected input')
        if stream['kind'] == 'source':
            source = next((c for c in completion.sources if c.split_id == stream['split_id']), None)
            if source is None:
                raise DataflowError('FENCED', 'Work satisfaction targets another original source')
            from demiflow.execution.contracts.checkpoint import cursor_json
            from demiflow.execution.contracts.dataflow import thaw_json
            cursor = entry['cursor']
            if (cursor['next_sequence'] > source.next_sequence
                    or cursor['next_sequence'] == source.next_sequence
                    and thaw_json(cursor) != cursor_json(source)):
                raise DataflowError('FENCED', 'Work satisfaction exceeds its actual completed source frontier')
        elif (stream['target_partition'] != completion.partition_id or not any(
                edge.edge_id == stream['edge_id'] and edge.route_epoch == stream['route_epoch']
                and stream['producer_partition'] in edge.producer_partitions
                and stream['target_partition'] in edge.consumer_partitions
                for edge in coordinator._physical.exchanges)):
            raise DataflowError('FENCED', 'Work satisfaction changed its original input stream')
        elif not any(edge.edge_id == stream['edge_id'] and edge.consumer == port['occurrence_id']
                     and edge.input_port == port['input_port'] for edge in graph.edges):
            raise DataflowError('FENCED', 'Work satisfaction changed the sealed input port')
    return facts


def satisfied_source_splits(completion):
    """Project explicit directed source stops; do not manufacture source EOF."""
    return frozenset(entry['stream']['split_id']
        for fact in all_facts(completion) if fact['kind'] == 'downstream_satisfied'
        for role in ('inputs', 'pending_inputs')
        for entry in fact['boundary_frontier'][role]
        if entry['stream']['kind'] == 'source' and entry['port'] in fact['affected_inputs'])
