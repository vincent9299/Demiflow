"""Read actual ingress facts for directed stop, without a checkpoint round."""
from demiflow.execution.contracts.dataflow_errors import DataflowError


def at_common_boundary(runner):
    return (not any(getattr(runner, name, None) is not None for name in (
        '_active_kernel', '_active_delivery', '_active_source', '_active_input_handoff', '_active_graph'))
        and not getattr(runner, '_active_finishes', {})
        and all(kernel.checkpoint_ready and not kernel.pending_calls for kernel in runner.e._kernels.values()))


def at_frontier_boundary(runner):
    """Read independent ingress facts without waiting for unrelated kernels.

    A stop report is not a checkpoint image or an input ACK. Independent
    source cursors are usable once their own output owner retains the rows;
    unfinished kernel inputs remain with their exact local progress owners.
    External block coverage contains only completed physical handoffs. The
    finite drain likewise projects its acknowledged cursor, excluding a row
    still being handed off. Other reader adapters and legacy captures keep
    their existing boundary requirement.
    """
    if not active_frontier_supported(runner):
        return at_common_boundary(runner)
    handoff = getattr(runner, '_active_input_handoff', None)
    return ((handoff is None or handoff.reader is runner._finite_input)
        and all(unit.active is None for unit in runner._operator_units.values()
                if unit.slot.unit['scope_kind'] == 'source'))


def active_frontier_supported(runner):
    """Old sealed plans keep their original pending-input and frontier proof."""
    from ..contracts.operator_checkpoint_spec import DEMAND_SCHEMAS
    return (getattr(runner, '_operator_units', None) is not None
        and (getattr(getattr(runner.e, '_physical', None), 'operator_checkpoint', None) or {}).get(
            'schema') in DEMAND_SCHEMAS)


def receive_work_frontier(runner, command):
    from ..contracts.work_satisfaction import decode_work_frontier_request
    value = decode_work_frontier_request(command, bounds=runner.bounds)
    assignment = runner.e.assignment
    work, epoch = runner._work_binding
    expected = dict(run_id=assignment.run_id, allocation_id=assignment.lease.allocation_id,
                    boot_id=assignment.lease.boot_id, work_id=work.work_id, assignment_epoch=epoch)
    if runner.e._work_binding != runner._work_binding or any(value[key] != item for key, item in expected.items()):
        raise DataflowError('FENCED', 'Frontier request changed its original physical work')
    with runner._condition:
        requests = getattr(runner, '_frontier_requests', None)
        if requests is None:
            requests = runner._frontier_requests = {}
        key = value['request_id']
        if key in requests:
            prior, event, _ = requests[key]
            if prior != value:
                raise DataflowError('FENCED', 'Frontier request changed at its original identity')
            if event is not None:
                runner.e._mailbox.send(event)
            return
        if getattr(runner, '_inputs_sealed', False):
            # Natural completion already froze these original inputs. Its
            # authenticated WorkCompletion wins at 03; this late request adds
            # no stop authorization and must not fail the physical carrier.
            return
        if len(requests) >= runner.bounds.max_pending_events:
            raise DataflowError('CAPACITY_PENDING', 'Frontier request has no original pending control slot', retryable=True)
        from ..contracts.control_memory import owned_control_memory
        size = owned_control_memory(value, maximum=runner.bounds.max_control_bytes)
        if not runner.e._frame_workspace.hold_queue(size):
            raise DataflowError('CAPACITY_PENDING', 'Frontier request awaits original physical memory')
        requests[key] = (value, None, size)
        runner._wake_generation += 1
        runner._condition.notify_all()


def capture_frontier(runner):
    """No source pull, callback, persistence, EOF or fabricated output progress."""
    from ..sources.source_readers import capture_source_state
    from ..contracts.work_satisfaction import freeze_boundary_frontier
    from .snapshot import capture_boundary_facts
    if not at_frontier_boundary(runner):
        raise DataflowError('CAPACITY_PENDING', 'Frontier waits for its original input owner boundary')
    if getattr(runner, '_operator_units', None) is None:
        for reader in runner._source_readers.values():
            reader.acknowledge_output()
    sources = []
    roots = getattr(runner, '_capture_cleanup_roots', None)
    if roots is None:
        roots = runner._capture_cleanup_roots = []
    failure = None
    try:
        for reader in runner._source_readers.values():
            source = capture_source_state(reader, bounds=runner.bounds)
            roots.append(source)
            sources.append(source)
        if any(source.pending_records for source in sources):
            raise DataflowError('CAPACITY_PENDING', 'Frontier cannot mark an unprocessed source row consumed')
        inputs, _, _, _ = capture_boundary_facts(runner, sources=sources, state_ids=(),
            chunk_mode=runner._work_binding[0].chunk is not None, prefix=runner._checkpoint_prefix,
            active_frontier=active_frontier_supported(runner))
        replay = getattr(runner, '_checkpoint_replay', None)
        pending, _ = replay.remaining() if replay is not None else ((), ())
        return freeze_boundary_frontier(dict(inputs=sorted(inputs, key=lambda item: item['input_id']),
            pending_inputs=sorted(pending, key=lambda item: item['input_id'])),
            work_id=runner._work_binding[0].work_id, bounds=runner.bounds)
    except BaseException as error:
        failure = error
        raise
    finally:
        errors = []
        for source in sources:
            try:
                source.close()
            except BaseException as error:
                errors.append(error)  # Original runner retains failed roots for close retry.
            else:
                roots[:] = [root for root in roots if root is not source]
        if errors:
            if failure is None:
                raise BaseExceptionGroup('Original frontier capture cleanup remains pending', errors)
            failure.add_note('Original frontier capture cleanup remains pending: ' + repr(errors))


def publish_frontiers(runner):
    """Run under the existing step lock; same request replays the same event."""
    # Control may append a request while business fixes its boundary. Serialize
    # this bounded metadata handoff with the same original runner condition.
    with runner._condition:
        return _publish_frontiers(runner)


def _send_notice(runner, key, event):
    pending = getattr(runner, '_frontier_notices', None)
    if pending is None:
        pending = runner._frontier_notices = {}
    pending[key] = event
    runner.e._mailbox.send(event)
    del pending[key]


def _frontier_event(runner, kind, value):
    # WorkerEvent accepts strict JSON input and freezes its own retained tree.
    # The bounded satisfaction port returns an immutable tree; admit the
    # conversion/validation peak before thawing, retaining both original facts
    # and the reliable event until their separate frontiers are released.
    from ..contracts.bounded_values import measured
    from ..contracts.dataflow import thaw_json
    from ..contracts.record_codec import admit_workspace
    proof = measured(value, bounds=runner.bounds)
    runner._frame_call(admit_workspace, proof['peak_bytes'] + 16384, runner.bounds)
    return runner.e._event(kind, payload=thaw_json(value), work_binding=runner._work_binding)


def _publish_frontiers(runner):
    notices = getattr(runner, '_frontier_notices', {})
    retried = bool(notices)
    for key, event in tuple(notices.items()):
        _send_notice(runner, key, event)
    requests = getattr(runner, '_frontier_requests', {})
    pending = [key for key, (_, event, _) in requests.items() if event is None]
    local = getattr(runner, '_local_satisfaction_pending', set())
    if (not pending and not local) or not at_frontier_boundary(runner):
        return retried
    from ..contracts.work_satisfaction import work_frontier_payload, make_work_satisfaction_report, REPORT_SCHEMA
    from ..contracts.control_memory import owned_control_memory
    frontier = capture_frontier(runner)
    work, epoch = runner._work_binding
    for key in pending:
        command, _, original = requests[key]
        payload = work_frontier_payload(request_id=key, boundary_frontier=frontier,
                                       work_id=work.work_id, bounds=runner.bounds)
        size = 2 * owned_control_memory(payload, maximum=runner.bounds.max_control_bytes) + 16384
        if not runner.e._frame_workspace.hold_queue(size):
            raise DataflowError('CAPACITY_PENDING', 'Fixed frontier awaits original physical memory')
        try:
            event = _frontier_event(runner, 'work_frontier', payload)
        except BaseException:
            runner.e._frame_workspace.release_queue(size)
            raise
        requests[key] = (command, event, original + size)
        _send_notice(runner, ('request', key), event)
    reports = getattr(runner, '_local_satisfaction_reports', None)
    if reports is None:
        reports = runner._local_satisfaction_reports = {}
    for occurrence in sorted(tuple(local)):
        node = runner.e._node_specs[occurrence]
        ports = tuple(dict(occurrence_id=occurrence, input_port=port.name)
                      for port in sorted(node.kernel.inputs, key=lambda port: port.name))
        value = make_work_satisfaction_report(dict(schema=REPORT_SCHEMA,
            action_id=runner.e.assignment.action_id, plan_id=runner.e.assignment.plan_id,
            plan_revision=runner.e.assignment.plan_revision, work_id=work.work_id,
            assignment_epoch=epoch, kind='local_limit', occurrence_id=occurrence,
            limit=node.kernel.configuration['limit'], accepted_rows=runner._metrics[occurrence]['rows_output'],
            satisfied_ports=ports, boundary_frontier=frontier), bounds=runner.bounds)
        size = 2 * owned_control_memory(value, maximum=runner.bounds.max_control_bytes) + 16384
        if not runner.e._frame_workspace.hold_queue(size):
            raise DataflowError('CAPACITY_PENDING', 'Limit report awaits original physical memory')
        try:
            event = _frontier_event(runner, 'work_satisfaction', value)
        except BaseException:
            runner.e._frame_workspace.release_queue(size)
            raise
        reports[value['satisfaction_id']] = (value, event, size)
        local.remove(occurrence)
        _send_notice(runner, ('limit', value['satisfaction_id']), event)
    return True


def release_frontiers(runner):
    requests = getattr(runner, '_frontier_requests', {})
    reports = getattr(runner, '_local_satisfaction_reports', {})
    for _, _, size in (*requests.values(), *reports.values()):
        runner.e._frame_workspace.release_queue(size)
    requests.clear()
    reports.clear()
    getattr(runner, '_frontier_notices', {}).clear()


def frontier_authorizations_pending(runner):
    """An admitted request owns a control handoff until its exact authority.

    Ordinary independent branches keep running. Natural completion must not
    seal inputs while 03 still owes the response to an already admitted query.
    """
    requests = getattr(runner, '_frontier_requests', {})
    if not requests:
        return False
    from ..contracts.work_satisfaction import work_frontier_request_identity
    settled = set()
    for control, _ in getattr(runner, '_terminal_stops', {}).values():
        fact = control['satisfaction']
        if fact.get('kind') not in ('downstream_satisfied', 'action_take', 'consumer_close'):
            continue
        key = work_frontier_request_identity(action_id=fact['action_id'], plan_id=fact['plan_id'],
            plan_revision=fact['plan_revision'], work_id=fact['work_id'], assignment_epoch=fact['assignment_epoch'],
            **({'affected_inputs':fact['affected_inputs']} if fact['kind']=='downstream_satisfied'
               else {'consumed_rows':fact['accepted_rows']} if fact['kind']=='consumer_close'
               else {'limit':fact['limit']}))
        request = requests.get(key)
        if request is not None and request[1] is not None and (
                request[1].payload['boundary_frontier'] == fact['boundary_frontier']):
            settled.add(key)
    return not requests.keys() <= settled
