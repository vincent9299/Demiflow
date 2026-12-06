"""Verify independently confirmed work custody before original phase parking."""
from ..contracts.dataflow_errors import DataflowError
from ..contracts.operator_park import describe_operator_work_park


def verify_operator_work_park(action, *, ledger, work, origin, activity_generation, heads, workspace):
    """Build 07's typed receipt from 03's current authenticated quiet frontier.

    The caller keeps the exact work paused and checks the endpoint's activity
    generation before and after this read. ``workspace`` is the original
    admitted driver operation window; no capture, material write, commit round,
    consumer acknowledgement or new allocation is performed here.
    """
    if (ledger.journal is not action.context.journal or ledger.fence != action.context.fence
            or ledger.action_id != action.action_id or origin['attempt'] != action.context.attempt):
        raise DataflowError('FENCED', 'Work handoff differs from its original action authority')
    with workspace.holding((origin, heads)):
        from ..contracts.operator_park import operator_work_park_bound
        proof = operator_work_park_bound(units=len(heads))
        if proof is None:
            raise DataflowError('BUDGET_EXCEEDED', 'Independent work custody exceeds its original format bound')
        workspace.admit(proof.peak_bytes)
        heads = ledger.require_quiet_work_heads(work, origin=origin, heads=heads)
        return describe_operator_work_park(physical=ledger.physical, work=work,
            run_id=action.context.ref.run_id, action_id=action.action_id, origin=origin,
            activity_generation=activity_generation, heads=heads, bounds=ledger.bounds)


def verify_operator_delivery_custody(*, ledger, receipt, payload, workspace):
    """Prove replay material before abandoning an unconsumed physical copy."""
    from ..contracts.operator_park import (OperatorDeliveryCustody, operator_delivery_selection,
                                         validate_operator_custody_command)
    from ..contracts.recovery_contract import identity
    from ..contracts.local_boundary import _freeze
    with workspace.holding((receipt.value, payload)):
        stream, coverage = operator_delivery_selection(payload, physical=ledger.physical, graph=ledger.graph,
            run_id=ledger.run['run_id'], action_id=ledger.action_id, bounds=ledger.bounds)
        ledger.require_parked_output(receipt, stream=stream, coverage=coverage)
        origin = receipt.value['origin']
        command = dict(kind='operator_delivery_custody', work_id=origin['work_id'],
            assignment_epoch=origin['assignment_epoch'], delivery_id=payload['delivery_id'],
            payload_digest=identity(payload), park_receipt_id=receipt.receipt_id)
        validate_operator_custody_command(command)
        return OperatorDeliveryCustody(receipt, _freeze(command))


def operator_phase_inputs(*, ledger, workspace):
    """Project sealed phase readiness from current independently confirmed heads.

    This is a bounded read of original 15 facts, not a capture or a recovery
    selection. Actual dispatch separately pins and validates the selected
    material. Received and pending inputs count as represented, never completed.
    """
    from ..contracts.operator_routes import input_stream, route_unit, operator_route_producers
    from ..contracts.operator_checkpoint import operator_unit_id, operator_ranges_difference
    ready, eof = set(), set()
    edges = {edge.edge_id: edge for edge in ledger.graph.edges}
    for spec in ledger.physical.exchanges:
        if spec.mode == 'finite_sealed':
            continue  # The original phase selector already requires the complete finite seal.
        edge = edges[spec.edge_id]
        for target in spec.consumer_partitions:
            for producer_partition in operator_route_producers(spec, target):
                stream = input_stream(ledger.physical, edge, spec, run_id=ledger.run['run_id'],
                    action_id=ledger.action_id, partition=target, producer_partition=producer_partition, bounds=ledger.bounds)
                producer = ledger.head(stream['producer_unit_id'], workspace=workspace)
                if producer is None:
                    continue
                with workspace.holding(producer):
                    unit = route_unit(ledger.physical, edge.consumer, target,
                        run_id=ledger.run['run_id'], action_id=ledger.action_id, bounds=ledger.bounds)
                    consumer = ledger.head(operator_unit_id(unit, bounds=ledger.bounds), workspace=workspace)
                    with workspace.holding(consumer):
                        output = next((item['coverage'] for item in producer['outputs'] if item['stream'] == stream), ())
                        represented = () if consumer is None else next((item['represented']
                            for item in consumer['inputs'] if item['stream'] == stream), ())
                        withdrawn = (consumer is not None and consumer['completion'] is not None
                            and consumer['completion']['reason'] == 'demand_satisfied')
                        if not withdrawn and operator_ranges_difference(output, represented, bounds=ledger.bounds):
                            ready.add(target)
                        if producer['completion'] is not None:
                            eof.add((spec.edge_id, producer_partition))
    return frozenset(ready), frozenset(eof)
