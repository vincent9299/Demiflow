"""Authorize only the original sealed Limit and its actual reported inputs."""
from ..contracts.dataflow_errors import DataflowError


def accept_limit(ex, event, endpoint, work):
    from ..contracts.work_satisfaction import (
        validate_work_satisfaction_report, validate_work_satisfaction_owner,
        validate_work_satisfaction_replay, work_satisfied_command)
    if ex._cancelled or ex._publication_stopping or ex._state in ('failed', 'cancelled', 'succeeded'):
        raise DataflowError('FENCED', 'Stopped action cannot authorize a new Limit report')
    if ex._phase_work_assignments.get(work.work_id) != (event.allocation_id, event.boot_id, event.assignment_epoch):
        raise DataflowError('FENCED', 'Limit report lost its original dispatched work identity')
    assignment = endpoint.execution_view().assignment
    value = validate_work_satisfaction_report(event.payload, work_id=work.work_id,
        assignment_epoch=event.assignment_epoch, plan_revision=ex._physical.plan_revision, bounds=ex._bounds)
    value = validate_work_satisfaction_owner(value, assignment=assignment, work=work,
        assignment_epoch=event.assignment_epoch, bounds=ex._bounds)
    node = next((n for n in ex._graph.nodes if n.occurrence_id == value['occurrence_id']), None)
    if (node is None or node.kernel.kind != 'LimitOp'
            or node.kernel.configuration['limit'] != value['limit']):
        raise DataflowError('FENCED', 'Limit report differs from its original sealed operator')
    edges = []
    for port in value['affected_inputs']:
        if port['occurrence_id'] != node.occurrence_id:
            raise DataflowError('FENCED', 'Local Limit cannot authorize another occurrence input')
        matches = [edge for edge in ex._graph.edges if edge.consumer == node.occurrence_id
                   and edge.input_port == port['input_port']]
        if not matches:
            raise DataflowError('FENCED', 'Limit report targets no sealed input edge')
        edges.extend(matches)
    for entry in value['consumption_frontier']:
        stream, port = entry['stream'], entry['port']
        if stream['kind'] != 'edge' or not any(edge.edge_id == stream['edge_id']
                and edge.consumer == port['occurrence_id'] and edge.input_port == port['input_port'] for edge in edges):
            raise DataflowError('FENCED', 'Limit consumption lacks its original directed input proof')
    previous = ex._work_satisfactions.get(work.work_id)
    value = validate_work_satisfaction_replay(previous, value, bounds=ex._bounds)
    if previous is None and len(ex._work_satisfactions) >= ex._bounds.max_pending_events:
        raise DataflowError('CAPACITY_PENDING', 'Original work satisfaction window is full')
    ex._control_residency.reserve_retained(value, copies=4)
    command = work_satisfied_command(value, run_id=ex._run_id(), allocation_id=event.allocation_id,
        boot_id=event.boot_id, work=work, assignment_epoch=event.assignment_epoch, bounds=ex._bounds)
    # A send with an unknown outcome keeps this exact authorization for replay.
    ex._work_satisfactions[work.work_id] = value
    endpoint.send_business(command)
    endpoint.flush_business()
    # Demand is not release or EOF. 11 continues all other consumers/branches;
    # only its existing all-consumers query can close this directed output.
    for edge in edges:
        ex._exchange.record_input_satisfied(edge.edge_id, work.partition_id)
        spec = next((e for e in ex._physical.exchanges if e.edge_id == edge.edge_id), None)
        if spec is not None:
            for target, close in ex._exchange.close_satisfied_outputs(spec, ex._by_partition):
                target.send_business(close)
                ex._idle.discard(target.worker_identity[0])


def validate_completion(ex, completion):
    value = completion.work_satisfaction
    if value is None:
        return
    from ..contracts.work_satisfaction import (
        validate_work_satisfaction_replay, validate_work_completion_satisfaction)
    previous = ex._work_satisfactions.get(completion.work_id)
    if previous is None:
        raise DataflowError('FENCED', 'Completion has no original driver work authorization')
    validate_work_satisfaction_replay(previous, value, bounds=ex._bounds)
    validate_work_completion_satisfaction(completion, value, bounds=ex._bounds)
