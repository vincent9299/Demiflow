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
