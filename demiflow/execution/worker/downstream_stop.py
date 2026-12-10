"""Recheck authenticated R4 provenance against the Worker's original sealed graph.

The command channel owns authentication; this pure checker cannot grant a
closure. In particular it never treats an output-stop boolean as evidence.
"""
from ..contracts.dataflow_errors import DataflowError


def validate_downstream_stop(runner, value):
    """No target-side fabricated Limit counters; origins retain their own counts."""
    from ..contracts.dataflow_codec import _project_payload
    from ..exchange.demand_graph import SealedDemand
    proof = SealedDemand(dict(origins=value['origins'], demand_edges=value['demand_edges']),
        physical=runner.e._physical, graph=runner.e._graph, bounds=runner.bounds, run_id=runner.e.assignment.run_id)
    work, epoch = runner._work_binding
    fields = _project_payload(work, 'PartitionWork', bounds=runner.bounds)
    local = set(next(stage for stage in runner.e._physical.stages if stage.stage_id == work.stage_id).occurrences)
    used = set()
    for port in value['affected_inputs']:
        key = (port['occurrence_id'], port['input_port'])
        node = proof.nodes.get(key[0])
        if (node is None or key[0] not in local or (key[1] is None and node.kind != 'source')
                or key[1] is not None and not any((edge.consumer, edge.input_port) == key for edge in proof.edges.values())):
            raise DataflowError('FENCED', 'Downstream stop targets an undeclared original input')
        found = proof.cover(fields, epoch, key, set(proof.origins), set())
        if not found:
            raise DataflowError('FENCED', 'Downstream stop omits a live shared consumer branch')
        used.update(found)
    if used != set(proof.origins):
        raise DataflowError('FENCED', 'Downstream stop carries an unrelated original Limit')
    # 03 can authorize only an actual fixed frontier returned by this original
    # work. A forged current-looking cursor is not a substitute for its reply.
    if not any(event is not None and event.payload['boundary_frontier'] == value['boundary_frontier']
               for _, event, _ in getattr(runner, '_frontier_requests', {}).values()):
        raise DataflowError('FENCED', "Downstream stop lacks the work's actual reported frontier")


def close_authorized_ports(runner, ports):
    """Request directed closure; original continuations still own real exit."""
    from .work_frontier import at_frontier_boundary, capture_frontier
    from .terminal_stop import validate_satisfaction_boundary
    if not at_frontier_boundary(runner):
        return False
    current = capture_frontier(runner)
    validate_satisfaction_boundary(runner, current['inputs'])
    for occurrence, port in sorted(ports, key=lambda item: (item[0], item[1] or '')):
        if port is None:
            # Full branch coverage was checked before installing this source
            # permission. Closing each actual output still flushes its real
            # FIFO and preserves the existing drain/physical cleanup protocol.
            for edge in runner._outgoing.get(occurrence, ()):
                runner._close_output(edge.edge_id)
        else:
            runner._close_inputs(occurrence, ports={port})
    return True
