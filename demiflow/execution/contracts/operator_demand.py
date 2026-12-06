"""Durable original work authorizations carried by a local saved version."""
from .dataflow import thaw_json
from .dataflow_errors import DataflowError
from .local_boundary import _Budget, _fields, _freeze
from .operator_checkpoint import decode_operator_candidate
from .work_satisfaction import freeze_work_satisfactions, work_satisfaction_roots, freeze_demand_evidence

SCHEMA = 'demiflow.operator_demand.v1'
MEDIA = 'application/vnd.demiflow.operator_demand.v1'


def decode_operator_demand(value, *, bounds):
    """Detach original stop facts, bound to this exact local candidate birth.

    This is saved evidence, never a new stop command. 03's existing authority
    must authenticate these facts before 13 accepts the candidate. Recovery
    keeps their original work/epoch rather than rewriting their provenance.
    """
    value = _Budget(bounds).copy(value)
    if 'outputs' not in value:
        value['outputs'] = None
    _fields(value, ('schema', 'candidate', 'satisfactions', 'outputs'))
    if value['schema'] != SCHEMA:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Unknown independent demand evidence')
    candidate = decode_operator_candidate(value['candidate'], bounds=bounds)
    facts = freeze_work_satisfactions(value['satisfactions'], bounds=bounds)
    outputs = None if value['outputs'] is None else freeze_demand_evidence(value['outputs'], bounds=bounds)
    if not facts and (outputs is None or not outputs['origins'] or not outputs['demand_edges']):
        raise DataflowError('FENCED', 'Independent demand lacks original stop authority')
    for fact in facts:
        if ((fact['action_id'], fact['plan_revision'], fact['work_id'], fact['assignment_epoch']) !=
                (candidate['unit']['action_id'], candidate['unit']['plan_revision'],
                 candidate['origin']['work_id'], candidate['origin']['assignment_epoch'])):
            raise DataflowError('FENCED', 'Independent demand changed its original candidate owner')
    return _freeze(dict(schema=SCHEMA, candidate=thaw_json(candidate), satisfactions=thaw_json(facts),
                        outputs=thaw_json(outputs)))


def operator_demand_roots(value, *, bounds):
    """Follow the original typed frontier/material references, without IO."""
    value = decode_operator_demand(value, bounds=bounds)
    refs = {}
    facts = list(value['satisfactions'])
    outputs = value['outputs']
    if outputs is not None:
        from .dataflow_codec import wire_artifact_roots, _frame_schema
        facts.extend(origin['satisfaction'] for origin in outputs['origins'])
        works = [origin['work'] for origin in outputs['origins']]
        works.extend(row['consumer_work'] for row in outputs['demand_edges'])
        for work in works:
            payload = thaw_json(work)
            for ref in wire_artifact_roots(dict(schema=_frame_schema('PartitionWork', payload),
                    type='PartitionWork', payload=payload), type_name='PartitionWork', bounds=bounds):
                if refs.setdefault((ref.store_id, ref.key), ref) != ref:
                    raise DataflowError('FENCED', 'Independent demand changes an immutable work material')
    for fact in facts:
        for ref in work_satisfaction_roots(fact, bounds=bounds):
            key = ref.store_id, ref.key
            if refs.setdefault(key, ref) != ref:
                raise DataflowError('FENCED', 'Independent demand changes an immutable material')
    return tuple(refs[key] for key in sorted(refs))
