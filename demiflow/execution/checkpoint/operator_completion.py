"""Verify natural whole completion against original independent receipts."""
from ..contracts.dataflow import ArtifactRef, thaw_json
from ..contracts.dataflow_errors import DataflowError
from ..contracts.operator_restore import work_units
from ..contracts.operator_routes import operator_work_prefix


def validate_operator_completion(*, ledger, physical, graph, work, frontiers, workspace, store):
    """Compare channel counts to durably final units without another capture.

    The worker's live route counter alone is not proof. Each unit must already
    have its own confirmed final manifest in 15. The original WorkCompletion
    remains the physical release contract; no work or target ACK is invented.
    """
    units = work_units(physical, work, run_id=ledger.run['run_id'], action_id=ledger.action_id, bounds=ledger.bounds)
    facts = {}
    for key, unit in units.items():
        with workspace.holding(facts):
            head = ledger.head(key, workspace=workspace)
        if (head is None or head['completion'] is None or head['candidate']['unit'] != unit
                or head['candidate']['origin']['work_id'] != work.work_id):
            raise DataflowError('CAPACITY_PENDING', 'Whole completion lacks its original final unit receipts')
        from .operator_validation import _read_value
        from ..contracts.operator_runtime import decode_operator_runtime
        with workspace.holding(head):
            runtime = _read_value(ArtifactRef(**head['state_refs']['runtime']), store=store,
                bounds=ledger.bounds, decoder=decode_operator_runtime, workspace=workspace)
        facts[unit['occurrence_id']] = dict(unit=unit, inputs=head['inputs'], outputs=head['outputs'],
            runtime=runtime, completion=head['completion'])
        del head
    with workspace.holding(facts):
        prefix = operator_work_prefix(facts, physical=physical, graph=graph, work=work, bounds=ledger.bounds)
        specs = {spec.channel_id: spec for spec in physical.exchanges}
        for channel, doc in frontiers.items():
            edge = specs[channel].edge_id
            exact = doc.get('exact_coverage')
            if exact is None:
                raise DataflowError('FENCED', 'Independent completion omitted its original logical prefix')
            if specs[channel].mode == 'finite_sealed':
                from .operator_finite import validate_finite_completion
                validate_finite_completion(facts, exact, spec=specs[channel], ledger=ledger,
                    physical=physical, graph=graph, work=work, store=store, workspace=workspace)
                continue
            for direction in ('inputs', 'outputs'):
                expected = [item for item in prefix[direction] if item['stream']['edge_id'] == edge]
                if (thaw_json(exact['prefix'][direction]) != expected
                        or any(item['coverage']['blocks'] for item in exact[direction])):
                    raise DataflowError('FENCED', 'Whole completion differs from independently confirmed original ranges')


def operator_work_finished(*, ledger, work, workspace):
    """Read final local heads; physical retirement remains the caller's duty.

    This is also valid after cold isolation. A finished parked consumer need
    not be constructed again merely to receive an upstream drain message.
    Its material and demand authority were confirmed independently already.
    """
    units = work_units(ledger.physical, work, run_id=ledger.run['run_id'],
        action_id=ledger.action_id, bounds=ledger.bounds)
    for key, unit in units.items():
        head = ledger.head(key, workspace=workspace)
        if head is None or head['completion'] is None:
            return False
        if (head['candidate']['unit'] != unit or head['candidate']['origin']['work_id'] != work.work_id):
            raise DataflowError('FENCED', 'Finished local heads changed their original whole work')
    return True
