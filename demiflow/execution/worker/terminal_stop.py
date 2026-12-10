"""Authenticated local stop set, retained by the original work owner."""
from ..contracts.dataflow_errors import DataflowError
from ..contracts.terminal_prefix import (
    validate_terminal_stop_owner, validate_terminal_completion_stop,
)


def receive_terminal_stop(runner, command):
    """Install authority only; ordinary ordered port closure still drains work.

    This control callback never invokes kernels, source readers or storage.
    The same physical workspace holds the one immutable proof until all
    business/capture cleanup has succeeded. A retry cannot enqueue more work.
    """
    with runner._condition:
        if runner.e._work_binding != runner._work_binding:
            raise DataflowError('FENCED', 'Terminal stop lost its original active work')
        if getattr(runner.e, '_state', None) in ('failed', 'load_failed'):
            raise DataflowError('FENCED', 'Failed work cannot accept success authority')
        if getattr(runner.e, '_cancel_event', None) is not None and runner.e._cancel_event.is_set():
            raise DataflowError('FENCED', 'Cancelled work cannot accept success authority')
        generation = command.get('activity_generation')
        if 'activity_generation' in command:
            if (type(generation) is not int or not 0 < generation < 2**63
                    or generation <= getattr(runner, '_activity_generation', 0)):
                raise DataflowError('FENCED', 'Stop changed its original activity generation')
            command = {key: value for key, value in command.items() if key != 'activity_generation'}
        work, epoch = runner._work_binding
        value = validate_terminal_stop_owner(command, assignment=runner.e.assignment,
            work=work, assignment_epoch=epoch, bounds=runner.bounds)
        facts = value['satisfaction']
        downstream = facts['schema'] == 'demiflow.work_satisfaction.v3'
        if downstream:
            from .downstream_stop import validate_downstream_stop
            validate_downstream_stop(runner, facts)
            multi, local, occurrence = True, False, None
        else:
            multi = facts['schema'] in ('demiflow.work_satisfaction.v2', 'demiflow.work_satisfaction.v3', 'demiflow.work_satisfaction.v4')
            scoped = facts['schema'] in ('demiflow.work_satisfaction.v1', 'demiflow.work_satisfaction.v2', 'demiflow.work_satisfaction.v4')
            occurrence = facts['occurrence_id'] if scoped else facts['terminal_id']
            terminal = next((node for node in runner.e._graph.nodes if node.occurrence_id == occurrence), None)
            local = scoped and facts['kind'] == 'local_limit'
            expected = (None if terminal is None else terminal.kernel.configuration.get('limit') if local
                        else terminal.kernel.configuration.get('arguments', {}).get('limit'))
            consumer_close = scoped and facts['kind'] == 'consumer_close'
            from ..contracts.operator_checkpoint_spec import CLOSE_SCHEMAS
            if (consumer_close and (runner.e._physical.operator_checkpoint or {}).get('schema')
                    not in CLOSE_SCHEMAS):
                raise DataflowError('FENCED', 'Consumer close lacks its original independent owner proof')
            from ..contracts.operator_checkpoint_spec import RUN_CLOSE_SCHEMAS
            close_kinds = ('iter_rows', 'iter_batches') + (('run',) if
                (runner.e._physical.operator_checkpoint or {}).get('schema') in RUN_CLOSE_SCHEMAS else ())
            kinds = close_kinds if consumer_close else ('LimitOp',) if local else ('take',)
            if (terminal is None or terminal.kernel.kind not in kinds
                    or not local and terminal.kind != 'terminal'
                    or not consumer_close and expected != facts['limit']
                    or not scoped and work.chunk is not None and work.chunk.domain_id != facts['domain_id']):
                raise DataflowError('FENCED', 'Terminal stop differs from the original sealed terminal or domain')
            if local and runner._metrics.get(occurrence, {}).get('rows_output') != facts['accepted_rows']:
                raise DataflowError('FENCED', 'Limit authorization differs from actual original accepted rows')
        stops = getattr(runner, '_terminal_stops', None)
        if stops is None:
            stops = runner._terminal_stops = {}
        key = facts['satisfaction_id'] if multi else 'legacy'
        previous = stops.get(key, (None, 0))[0]
        if previous is not None:
            if previous != value:
                raise DataflowError('FENCED', 'Terminal stop changed its original authorization')
            if generation is not None:
                runner._activity_generation = generation
                runner._idle_sent = False
                runner._wake_generation += 1
                runner._condition.notify_all()
            return
        if downstream:
            ports = {(p['occurrence_id'], p['input_port']) for p in facts['affected_inputs']}
            prior_ports = {(p['occurrence_id'], p['input_port']) for old, _ in stops.values()
                if old['satisfaction']['schema'] == 'demiflow.work_satisfaction.v3'
                for p in old['satisfaction']['affected_inputs']}
            if ports & prior_ports:
                raise DataflowError('FENCED', 'New downstream identity cannot expand an original stop permission')
        if len(stops) >= min(runner.bounds.max_nodes, runner.bounds.max_pending_events):
            raise DataflowError('BUDGET_EXCEEDED', 'Satisfaction set exceeds original graph/control bounds')
        if multi and local:
            report = getattr(runner, '_local_satisfaction_reports', {}).get(key)
            if report is None or any(facts[name] != report[0][name]
                    for name in report[0] if name != 'schema'):
                raise DataflowError('FENCED', 'Limit authorization differs from the actual fixed local report')
        if (getattr(runner, '_inputs_sealed', False)
                or getattr(runner, '_closed_locally', False)):
            raise DataflowError('FENCED', 'Terminal authorization arrived after the original completion boundary')
        from ..contracts.control_memory import owned_control_memory
        size = owned_control_memory(value, maximum=runner.bounds.max_control_bytes,
                                    unique=True, retained_only=True)
        if not runner.e._frame_workspace.hold_queue(size):
            raise DataflowError('CAPACITY_PENDING', 'Terminal authorization awaits original control workspace',
                                retryable=True)
        stops[key] = (value, size)
        if getattr(runner, '_terminal_stop', None) is None:
            runner._terminal_stop = value
        runner._terminal_stop_bytes = sum(item[1] for item in stops.values())
        pending = getattr(runner, '_authorized_closes', None)
        if pending is None:
            pending = runner._authorized_closes = set()
        if downstream or multi and not local:
            pending.add(tuple((port['occurrence_id'], port['input_port']) for port in facts['affected_inputs']))
            if not downstream and occurrence in runner.e._node_specs:
                # A take can finish logically before its authorization arrives.
                # Close its original logical inputs too, so fused intermediate
                # operators receive the same directed stop as physical inputs.
                pending.add(occurrence)
        else:
            pending.add(occurrence)
        if generation is not None:
            runner._activity_generation = generation
        runner._idle_sent = False
        runner._wake_generation += 1
        runner._condition.notify_all()


def terminal_stop_for_completion(runner, reason):
    """Recheck the actual original binding before capture or completion IO."""
    if reason != 'terminal_satisfied':
        return None
    if (getattr(runner.e, '_state', None) in ('failed', 'load_failed')
            or getattr(runner.e, '_cancel_event', None) is not None and runner.e._cancel_event.is_set()):
        raise DataflowError('FENCED', 'Stopped work cannot produce a successful terminal completion')
    value = getattr(runner, '_terminal_stop', None)
    if value is None:
        raise DataflowError('FENCED', 'Terminal completion requires its original explicit authorization')
    work, epoch = runner._work_binding
    return validate_terminal_stop_owner(value, assignment=runner.e.assignment,
        work=work, assignment_epoch=epoch, bounds=runner.bounds)


def completion_satisfaction(stop):
    if stop is not None and stop['satisfaction']['schema'] == 'demiflow.work_satisfaction.v1':
        return stop['satisfaction']
    return None


def completion_satisfactions(runner):
    from ..contracts.work_satisfaction import freeze_work_satisfactions
    values = [value['satisfaction'] for value, _ in getattr(runner, '_terminal_stops', {}).values()
              if value['satisfaction']['schema'] in ('demiflow.work_satisfaction.v2', 'demiflow.work_satisfaction.v3', 'demiflow.work_satisfaction.v4')]
    return freeze_work_satisfactions(sorted(values, key=lambda item: item['satisfaction_id']), bounds=runner.bounds)


def authorized_ports(runner, field='affected_inputs'):
    return {(port['occurrence_id'], port['input_port'])
            for value, _ in getattr(runner, '_terminal_stops', {}).values()
            for port in value['satisfaction'].get(field, ())}


def permit_logical_close(runner, occurrence, *, ports=None):
    node = runner.e._node_specs.get(occurrence)
    if node is None or node.kernel.kind not in ('LimitOp', 'take'):
        return True
    # A target may itself contain another Limit which has not reached its
    # local count. Downstream authority closes only its explicitly covered
    # inputs; it must not invent a local Limit report or wait for one.
    covered = {p['input_port'] for value, _ in getattr(runner, '_terminal_stops', {}).values()
        if (value['satisfaction']['schema'] == 'demiflow.work_satisfaction.v3'
            or value['satisfaction']['schema'] in ('demiflow.work_satisfaction.v2', 'demiflow.work_satisfaction.v4')
            and value['satisfaction']['kind'] in ('action_take', 'consumer_close'))
        for p in value['satisfaction']['affected_inputs'] if p['occurrence_id'] == occurrence}
    requested = ({edge.input_port for edge in runner._incoming.get(occurrence, ())}
                 if ports is None else set(ports))
    if requested and requested <= covered:
        return True
    if any(value['satisfaction'].get('occurrence_id', value['satisfaction'].get('terminal_id')) == occurrence
           for value, _ in getattr(runner, '_terminal_stops', {}).values()):
        return True
    if node.kernel.kind == 'LimitOp':
        # Logical admission has already stopped at the exact sealed limit.
        # Keep physical/source stop permission separate until 03 authenticates.
        pending = getattr(runner, '_local_satisfaction_pending', None)
        if pending is None:
            pending = runner._local_satisfaction_pending = set()
        if not any(value[0]['occurrence_id'] == occurrence
                   for value in getattr(runner, '_local_satisfaction_reports', {}).values()):
            pending.add(occurrence)
    return False


def apply_authorized_closes(runner):
    # Called only on the original business step owner. Control reception does
    # not close a source, invoke a kernel or manufacture input_drained.
    pending = getattr(runner, '_authorized_closes', set())
    for occurrence in tuple(pending):
        if type(occurrence) is tuple:
            from .downstream_stop import close_authorized_ports
            if not close_authorized_ports(runner, occurrence):
                continue
        else:
            runner._close_inputs(occurrence)
            if any(value['satisfaction']['kind'] == 'consumer_close'
                    and value['satisfaction']['occurrence_id'] == occurrence
                    for value, _ in getattr(runner, '_terminal_stops', {}).values()):
                # Closing the iterator is its logical end; produced/prefetched
                # output stays distinct from actual adapter consumption.
                runner._finish_node(occurrence)
        pending.remove(occurrence)


def _coverage_contains(actual, previous, *, bounds):
    from ..contracts.local_boundary import (decode_checkpoint_coverage,
        checkpoint_ranges_contain, checkpoint_block_matches)
    actual = decode_checkpoint_coverage(actual, bounds=bounds)
    previous = decode_checkpoint_coverage(previous, bounds=bounds)
    if actual['kind'] != previous['kind']:
        return False
    if actual['kind'] == 'source':
        ranges = lambda value: ([(0, value['through'])] if value['through'] else []) + list(value['complete'])
        return checkpoint_ranges_contain(ranges(actual), ranges(previous))
    if actual['kind'] == 'finite':
        return actual['manifest_ref'] == previous['manifest_ref'] and checkpoint_ranges_contain(actual['ranges'], previous['ranges'])
    if actual['through_route'] < previous['through_route']:
        return False
    for block in previous['blocks']:
        if block['last_route_sequence'] < actual['through_route']:
            continue
        found = next((value for value in actual['blocks'] if checkpoint_block_matches(value, block)), None)
        if found is None or not checkpoint_ranges_contain(found['rows'], block['rows']):
            return False
    return True


def validate_satisfaction_boundary(runner, inputs):
    """Keep actual later shared-branch progress; never replace it with a report."""
    stops = getattr(runner, '_terminal_stops', {})
    if not stops:
        terminal_stop_for_completion(runner, 'terminal_satisfied')
        stops = {'legacy': (runner._terminal_stop, 0)}
    actual = {item['input_id']: item for item in inputs}
    permitted = authorized_ports(runner)
    edges = {edge.edge_id: edge for edge in runner.e._graph.edges}
    for spec in runner.e._input_specs:
        if spec.edge_id in runner._closed_inputs:
            edge = edges[spec.edge_id]
            if (edge.consumer, edge.input_port) not in permitted:
                raise DataflowError('FENCED', 'Satisfied work closed an input outside its authorization')
    for split in runner._source_splits:
        reader = runner._source_readers.get(split.split_id)
        if reader is not None and not reader.end_of_input and (split.source_id, None) not in permitted:
            raise DataflowError('FENCED', 'Satisfied work stopped an unauthorized source')
    from ..contracts.local_boundary import checkpoint_input_id
    from ..contracts.dataflow import thaw_json
    for stop, _ in stops.values():
        facts = stop['satisfaction']
        if facts['schema'] in ('demiflow.work_satisfaction.v2', 'demiflow.work_satisfaction.v3', 'demiflow.work_satisfaction.v4'):
            expected = facts['boundary_frontier']['inputs']
            for previous in expected:
                current = actual.get(previous['input_id'])
                if (current is None or current['port'] != previous['port'] or current['stream'] != previous['stream']
                        or not _coverage_contains(current['coverage'], previous['coverage'], bounds=runner.bounds)):
                    raise DataflowError('FENCED', 'Completion lost actual authorized boundary progress')
        elif facts['schema'] == 'demiflow.work_satisfaction.v1':
            for expected in facts['consumption_frontier']:
                key = checkpoint_input_id(runner._work_binding[0].work_id, expected['port'], expected['stream'])
                original = actual.get(key)
                if original is None or any(thaw_json(original[name]) != thaw_json(expected[name])
                        for name in ('port', 'stream', 'coverage', 'cursor')):
                    raise DataflowError('FENCED', 'Satisfied work changed its authorized consumption frontier')


def validate_terminal_completion(runner, completion):
    value = terminal_stop_for_completion(runner, completion.completion_reason)
    if value is not None:
        for stop, _ in getattr(runner, '_terminal_stops', {'legacy': (value, 0)}).values():
            validate_terminal_completion_stop(completion, stop['satisfaction'], bounds=runner.bounds)


def release_terminal_stop(runner):
    """Called only after the original business and capture roots really exit."""
    with runner._condition:
        size = getattr(runner, '_terminal_stop_bytes', 0)
        if size:
            runner.e._frame_workspace.release_queue(size)
            runner._terminal_stop_bytes = 0
            runner._terminal_stop = None
            runner._terminal_stops = {}


def validate_unused_finite_tails(runner, gaps, exact, *, reason):
    """A completion drops a gap only after11 proves its authorized unused tail.

    The processed cursor is unchanged. The completion's channel evidence keeps
    the original manifest, suffix and authorization digest for13's cold proof.
    """
    from ..contracts.dataflow import thaw_json
    from ..contracts.local_boundary import checkpoint_stream_id
    if reason != 'terminal_satisfied':
        raise DataflowError('CAPACITY_PENDING', 'Natural whole completion still has original unread finite ranges')
    unused = {checkpoint_stream_id(item['stream']): item for item in exact.get('unused_inputs', ())}
    if len(unused) != len(gaps):
        raise DataflowError('FENCED', 'Finite completion omitted an original unread suffix')
    for gap in gaps:
        tail = unused.get(checkpoint_stream_id(gap['stream']))
        if tail is None or thaw_json(tail['coverage']) != thaw_json(gap['coverage']):
            raise DataflowError('FENCED', 'Finite completion changed an original unread suffix')
