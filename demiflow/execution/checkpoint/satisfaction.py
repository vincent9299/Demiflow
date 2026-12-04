"""Authenticate original work satisfaction without granting EOF or fresh demand."""
from demiflow.execution.contracts.dataflow_errors import DataflowError


def validate(coordinator, completion, *, prefix=None, require=False):
    """Check the original sealed action/Limit and exact work/epoch authorization.

Whole local Limit completion stays a whole-work fact. Chunk action take also
requires 13's stronger accepted-output prefix; the work authorization cannot
replace that material proof. Legacy chunk proofs retain their original codec.
    """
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
    if (facts['action_id'], facts['plan_id'], facts['plan_revision']) != (
            coordinator._action.action_id, coordinator._physical.plan_id, coordinator._physical.plan_revision):
        raise DataflowError('FENCED', 'Work satisfaction belongs to another sealed action')
    graph = coordinator._boundary_graph(retained=completion)
    node = next((n for n in graph.nodes if n.occurrence_id == facts['occurrence_id']), None)
    if facts['kind'] == 'action_take':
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
    if facts['occurrence_id'] not in reachable:
        raise DataflowError('FENCED', 'Work satisfaction names an unrelated graph branch')
    for entry in facts['consumption_frontier']:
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
