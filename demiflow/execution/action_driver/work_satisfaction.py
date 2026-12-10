"""Authorize only the original sealed Limit and its actual reported inputs."""
from ..contracts.dataflow_errors import DataflowError


def require_original_operator_demand(ex, candidate, facts, outputs=None):
    """Authenticate saved local evidence against the existing stop authority.

    This serial control read issues no command, frontier request or approval.
    Capturing a subset is valid when another independent branch is authorized
    later; changing any captured fact or its physical birth is not.
    """
    origin = candidate['origin']
    work_id = origin['work_id']
    if ex._phase_work_assignments.get(work_id) != (
            origin['allocation_id'], origin['boot_id'], origin['assignment_epoch']):
        raise DataflowError('FENCED', 'Saved demand lost its original dispatched work')
    original = ex._work_satisfactions.get(work_id, {})
    if (not facts and outputs is None) or any(original.get(fact['satisfaction_id']) != fact for fact in facts):
        raise DataflowError('FENCED', 'Saved demand was not authorized by the original driver')
    if outputs is not None:
        from ..exchange.demand_evidence import freeze_evidence, merge_evidence
        supplied = freeze_evidence(outputs, bounds=ex._bounds)
        stage = next(stage for stage in ex._physical.stages
                     if candidate['unit']['occurrence_id'] in stage.occurrences)
        edges = {edge.edge_id for edge in ex._graph.edges if edge.producer in stage.occurrences}
        values = [ex._exchange.output_demand_evidence(spec, candidate['unit']['partition_id'])
                  for spec in ex._physical.exchanges if spec.edge_id in edges]
        expected = merge_evidence([value for value in values if value is not None], bounds=ex._bounds)
        if expected is None or any(item not in expected[key] for key in supplied for item in supplied[key]):
            raise DataflowError('FENCED', 'Saved output closure was not authorized by the original exchange')


def accept_limit(ex, event, endpoint, work):
    if event.payload.get("schema") == "demiflow.work_satisfaction_report.v2":
        return _accept_limits(ex, event, endpoint, work)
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
    if completion.schema in ('demiflow.work_completion.v4', 'demiflow.work_completion.v5'):
        from ..contracts.work_satisfaction import validate_work_completion_satisfactions
        values = validate_work_completion_satisfactions(completion, completion.work_satisfactions, bounds=ex._bounds)
        original = ex._work_satisfactions.get(completion.work_id, {})
        if {value['satisfaction_id']: value for value in values} != original:
            raise DataflowError('FENCED', 'Completion changed its original authorization set')
        return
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


def _physical_ports(ex, work, frontier, closed, *, action_take=False):
    """Trace sealed paths; each other branch retains its own input demand."""
    from ..exchange.streams import exchange_stream_targets
    stage = next(s for s in ex._physical.stages if s.stage_id == work.stage_id)
    occurrences = set(stage.occurrences)
    edges = tuple(ex._graph.edges)
    specs = {e.edge_id: e for e in ex._physical.exchanges}

    def needed(start):
        pending, seen = [start], set()
        while pending:
            node = pending.pop()
            if node in seen:
                continue
            seen.add(node)
            if node in ex._graph.terminals and not action_take:
                return True
            for edge in edges:
                if edge.producer != node or (edge.consumer, edge.input_port) in closed:
                    continue
                if edge.consumer in occurrences:
                    pending.append(edge.consumer)
                else:
                    spec = specs.get(edge.edge_id)
                    if spec is None or not ex._exchange.consumers_satisfied(
                            edge.edge_id, exchange_stream_targets(spec, work.partition_id)):
                        return True
        return False

    result = {}
    for role in ('inputs', 'pending_inputs'):
        for entry in frontier[role]:
            port, stream = entry['port'], entry['stream']
            key = port['occurrence_id'], port['input_port']
            if key[0] not in occurrences:
                raise DataflowError('FENCED', 'Boundary frontier changed its original stage')
            if stream['kind'] == 'source':
                if key[0] not in ex._graph.sources or stream['source_id'] != key[0]:
                    raise DataflowError('FENCED', 'Frontier has no original source')
            else:
                edge = next((e for e in edges if e.edge_id == stream['edge_id']), None)
                if edge is None or (edge.consumer, edge.input_port) != key or edge.producer in occurrences:
                    raise DataflowError('FENCED', 'Frontier has no original external input edge')
            if key in closed or not needed(key[0]):
                result[key] = dict(port)
    return [result[key] for key in sorted(result, key=lambda k: (k[0], k[1] or ''))]


def _authorize(ex, event, endpoint, work, report, *, action_take=False):
    from ..contracts.dataflow import thaw_json
    from ..contracts.work_satisfaction import (make_work_satisfaction, validate_work_satisfaction_owner,
        validate_work_satisfaction_replay, work_satisfied_command)
    if ex._phase_work_assignments.get(work.work_id) != (event.allocation_id, event.boot_id, event.assignment_epoch):
        raise DataflowError('FENCED', 'Satisfaction lost its original dispatched owner')
    old = ex._work_satisfactions.get(work.work_id, {})
    if old and 'schema' in old:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Single fact cannot prove multiple Limit authorizations')
    closed = {(p['occurrence_id'], p['input_port']) for v in old.values() for p in v.get('satisfied_ports', ())}
    closed.update((p['occurrence_id'], p['input_port']) for p in report['satisfied_ports'])
    value = thaw_json(report)
    if value['kind'] != 'consumer_close':
        value['schema'] = 'demiflow.work_satisfaction.v2'
    previous = old.get(value['satisfaction_id'])
    # Exact report retry retains the original directed authorization even if
    # another branch has since legitimately stopped or advanced its frontier.
    value['affected_inputs'] = (thaw_json(previous['affected_inputs']) if previous is not None else
        _physical_ports(ex, work, value['boundary_frontier'], closed, action_take=action_take))
    if not action_take and previous is None:
        from .downstream_satisfaction import input_evidence
        value['affected_inputs'] = [port for port in value['affected_inputs']
            if input_evidence(ex, work, port, (*old.values(), value)) is not None]
    value = make_work_satisfaction(value, bounds=ex._bounds)
    value = validate_work_satisfaction_owner(value, assignment=endpoint.execution_view().assignment,
        work=work, assignment_epoch=event.assignment_epoch, bounds=ex._bounds)
    value = validate_work_satisfaction_replay(previous, value, bounds=ex._bounds)
    if sum(v['kind'] != 'downstream_satisfied' for v in old.values()) >= len(ex._graph.nodes) and previous is None:
        raise DataflowError('BUDGET_EXCEEDED', 'Work satisfaction exceeds its original graph')
    if previous is None:
        ex._control_residency.reserve_retained(value, copies=4)
    command = work_satisfied_command(value, run_id=ex._run_id(), allocation_id=event.allocation_id,
        boot_id=event.boot_id, work=work, assignment_epoch=event.assignment_epoch, bounds=ex._bounds)
    ex._work_satisfactions[work.work_id] = {**old, value['satisfaction_id']: value}
    endpoint.send_business(command)
    endpoint.flush_business()
    if not action_take:
        from .downstream_satisfaction import publish_inputs
        publish_inputs(ex, work, value)
        return value
    # Only the exact physical inputs may be closed for this work. The global
    # action terminal's logical satisfied_ports can belong to another stage.
    for port in value['affected_inputs']:
        for edge in ex._graph.edges:
            if (edge.consumer, edge.input_port) != (port['occurrence_id'], port['input_port']):
                continue
            spec = next((s for s in ex._physical.exchanges if s.edge_id == edge.edge_id), None)
            if spec is not None:
                # Fused logical ports belong to this work's authorization set;
                # 11 owns only the sealed inter-stage exchange consumers.
                ex._exchange.record_input_satisfied(edge.edge_id, work.partition_id)
                for target, close in ex._exchange.close_satisfied_outputs(spec, ex._by_partition):
                    target.send_business(close)
                    ex._idle.discard(target.worker_identity[0])
    return value


def _accept_limits(ex, event, endpoint, work):
    from ..contracts.work_satisfaction import validate_work_satisfaction_report
    if ex._cancelled or ex._publication_stopping or ex._state in ('failed', 'cancelled', 'succeeded'):
        raise DataflowError('FENCED', 'Stopped action cannot authorize a new Limit')
    if (work.work_id not in ex._started_works or event.work_id != work.work_id
            or event.run_id != ex._run_id()):
        raise DataflowError('FENCED', 'Limit report has no original started work')
    value = validate_work_satisfaction_report(event.payload, work_id=work.work_id,
        assignment_epoch=event.assignment_epoch, plan_revision=ex._physical.plan_revision, bounds=ex._bounds)
    node = next((n for n in ex._graph.nodes if n.occurrence_id == value['occurrence_id']), None)
    ports = {(e.consumer, e.input_port) for e in ex._graph.edges if e.consumer == value['occurrence_id']}
    actual = {(p['occurrence_id'], p['input_port']) for p in value['satisfied_ports']}
    if (node is None or node.kernel.kind != 'LimitOp' or node.kernel.configuration['limit'] != value['limit']
            or actual != ports or not actual):
        raise DataflowError('FENCED', 'Limit report differs from its original logical inputs')
    result = _authorize(ex, event, endpoint, work, value)
    advance_terminal_frontiers(ex)
    return result


def request_terminal_frontier(ex, endpoint, work, epoch, *, demand=None):
    """One immutable public frontier request per original reason/port set."""
    from ..contracts.work_satisfaction import request_work_frontier, work_frontier_request_identity
    from .downstream_satisfaction import frozen
    allocation, boot = endpoint.worker_identity
    if demand is None:
        pending, key = ex._terminal_frontier_requests, work.work_id
        request_id = work_frontier_request_identity(action_id=ex._action.action_id,
            plan_id=ex._physical.plan_id, plan_revision=ex._physical.plan_revision,
            work_id=work.work_id, assignment_epoch=epoch,
            **({'consumed_rows':ex._terminal_close_rows} if getattr(ex, '_terminal_close_rows', None) is not None
               else {'limit':ex._limit}))
    else:
        from .downstream_satisfaction import port_key
        pending = ex._demand_frontier_requests
        key = work.work_id, tuple(port_key(p) for p in demand['ports'])
        request_id = work_frontier_request_identity(action_id=ex._action.action_id,
            plan_id=ex._physical.plan_id, plan_revision=ex._physical.plan_revision,
            work_id=work.work_id, assignment_epoch=epoch, affected_inputs=demand['ports'])
    command = request_work_frontier(run_id=ex._run_id(), allocation_id=allocation, boot_id=boot,
        work_id=work.work_id, assignment_epoch=epoch, request_id=request_id, bounds=ex._bounds)
    previous = pending.get(key)
    if previous is not None and (previous['command'] != command or demand is not None
            and thaw_demand(previous) != thaw_demand(demand)):
        raise DataflowError('FENCED', 'Frontier request changed its original work or demand')
    if previous is None:
        ex._control_residency.reserve_retained((command,demand), copies=4)
        pending[key] = dict(command=command, reply=None)
        if demand is not None:
            pending[key].update(frozen(demand))
    try:
        endpoint.request_work_frontier(work_id=work.work_id, assignment_epoch=epoch, request_id=request_id)
    except DataflowError as error:
        if error.code != 'CAPACITY_PENDING' or not error.retryable:
            raise
        return  # Consume the original completion or retry this same request.
    pending[key]['sent'] = True


def thaw_demand(item):
    from ..contracts.dataflow import thaw_json
    return thaw_json(dict(ports=item['ports'],evidence=item['evidence']))


def accept_terminal_frontier(ex, event, endpoint):
    from ..contracts.work_satisfaction import validate_work_frontier_payload
    payload = validate_work_frontier_payload(event.payload, work_id=event.work_id, bounds=ex._bounds)
    item = next((v for v in getattr(ex, '_demand_frontier_requests', {}).values()
                 if v['command']['request_id'] == payload['request_id']), None)
    downstream = item is not None
    if item is None:
        item = ex._terminal_frontier_requests.get(event.work_id)
        if (item is None or not ex._stopping or not (getattr(ex, '_terminal_close_rows', None) is not None
                or ex._limit is not None and ex._terminal_seen == ex._limit)):
            raise DataflowError('FENCED', 'Work frontier has no original accepted action take')
    if ex._cancelled or ex._publication_stopping or ex._state in ('failed','cancelled','succeeded'):
        raise DataflowError('FENCED', 'Stopped action cannot authorize a frontier')
    if any(getattr(event, k) != item['command'][k] for k in
            ('allocation_id', 'boot_id', 'work_id', 'assignment_epoch')) or payload['request_id'] != item['command']['request_id']:
        raise DataflowError('FENCED', 'Work frontier changed its original request owner')
    if item['reply'] is not None and item['reply'] != payload:
        raise DataflowError('FENCED', 'Work frontier retry changed the original common boundary')
    if item['reply'] is None:
        ex._control_residency.reserve_retained((payload, event), copies=4)
        item['reply'] = payload
        item['event'] = event
    if downstream and item.get('authorized') is None:
        from .downstream_satisfaction import authorize
        authorize(ex,item)
    advance_terminal_frontiers(ex)
    return item.get('authorized')


def _authorize_terminal_frontier(ex, item):
    """Use the original paused frontier when all its remaining demand closes."""
    from ..contracts.dataflow import thaw_json
    from ..contracts.work_satisfaction import work_satisfaction_id
    event, payload = item['event'], item['reply']
    work = ex._works[event.work_id]
    endpoint = ex._endpoints[event.allocation_id]
    stage = next(s for s in ex._physical.stages if s.stage_id == work.stage_id)
    terminals = set(ex._graph.terminals).intersection(stage.occurrences)
    close_rows = getattr(ex, '_terminal_close_rows', None)
    consumer_close = close_rows is not None
    declared = [node.occurrence_id for node in ex._graph.nodes
        if node.occurrence_id in ex._graph.terminals and (
            node.kernel.kind == ex._request.kind and node.kernel.kind in ('iter_rows', 'iter_batches', 'run')
            if consumer_close else node.kernel.kind == 'take'
            and node.kernel.configuration.get('arguments', {}).get('limit') == ex._limit)]
    if not declared:
        raise DataflowError('FENCED', 'Action take lost its original sealed terminal')
    occurrence = min(terminals.intersection(declared) or declared)
    # satisfied_ports describe the declared logical take, including on its
    # upstream works. affected_inputs below describe this work's physical
    # inputs. 13 validates these two identities independently.
    ports = sorted({(e.consumer, e.input_port) for e in ex._graph.edges if e.consumer == occurrence})
    if not terminals:
        frontier = payload['boundary_frontier']
        actual = {(entry['port']['occurrence_id'], entry['port']['input_port'])
            for role in ('inputs', 'pending_inputs') for entry in frontier[role]}
        allowed = {(port['occurrence_id'], port['input_port']) for port in
            _physical_ports(ex, work, frontier, set(), action_take=True)}
        # A stable satisfaction ID cannot be widened later. Retain the real
        # paused reply until every input is no longer needed by another branch.
        if actual - allowed:
            return None
    report = dict(schema='demiflow.work_satisfaction.v4' if consumer_close else 'demiflow.work_satisfaction.v2',
        action_id=ex._action.action_id,
        plan_id=ex._physical.plan_id, plan_revision=ex._physical.plan_revision,
        work_id=work.work_id, assignment_epoch=event.assignment_epoch,
        kind='consumer_close' if consumer_close else 'action_take',
        occurrence_id=occurrence, accepted_rows=close_rows if consumer_close else ex._terminal_seen,
        satisfied_ports=[dict(occurrence_id=n,input_port=p) for n,p in ports],
        boundary_frontier=thaw_json(payload['boundary_frontier']))
    if not consumer_close:
        report['limit'] = ex._limit
    report['satisfaction_id'] = work_satisfaction_id(report, bounds=ex._bounds)
    return _authorize(ex, event, endpoint, work, report, action_take=True)


def advance_terminal_frontiers(ex):
    """Propagate 11's actual demand changes through the bounded original work set."""
    if ex._cancelled or ex._publication_stopping or ex._state in ('failed', 'cancelled', 'succeeded'):
        return
    from .downstream_satisfaction import advance
    if hasattr(ex, '_demand_frontier_requests'):
        advance(ex)
    pending = ex._terminal_frontier_requests
    progress = True
    while progress:
        progress = False
        for item in tuple(pending.values()):
            if item['command']['work_id'] in ex._pending_completions:
                continue  # Natural completion won before request admission.
            if not item.get('sent') and item.get('event') is None:
                command = item['command']
                endpoint = ex._endpoints[command['allocation_id']]
                try:
                    endpoint.request_work_frontier(work_id=command['work_id'],
                        assignment_epoch=command['assignment_epoch'], request_id=command['request_id'])
                except DataflowError as error:
                    if error.code != 'CAPACITY_PENDING' or not error.retryable:
                        raise
                else:
                    item['sent'] = True
            if item.get('event') is None or item.get('authorized') is not None:
                continue
            value = _authorize_terminal_frontier(ex, item)
            if value is not None:
                item['authorized'] = value
                progress = True
