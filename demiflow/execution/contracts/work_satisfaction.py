"""Original work satisfaction facts on the authenticated terminal-stop channel.

03 proves the sealed action/Limit and 11's real demand before authorization.
09 drains calls/outputs/holds before completion. This value grants no EOF, ACK,
resource release, or right to close an input outside its explicit port set.
"""
import hashlib
from types import MappingProxyType
from .bounded_values import copied, encoded, decoded, measured, limits
from .dataflow_errors import DataflowError
from .local_boundary import (_fields, _digest, _uint, _id, _freeze, _port, _stream,
                             _coverage, _cursor, _Budget, checkpoint_input_id)

SCHEMA = 'demiflow.work_satisfaction.v1'
CONTROL_SCHEMA = 'demiflow.terminal_satisfied_control.v2'
_FIELDS = {'schema','action_id','plan_id','plan_revision','work_id','assignment_epoch',
           'kind','occurrence_id','limit','accepted_rows','affected_inputs',
           'consumption_frontier','proof_digest'}


def work_satisfaction_digest(value, *, bounds):
    """Digest original content without its proof_digest; never invent a frontier."""
    value = copied(value, bounds=bounds)
    _fields(value, _FIELDS - {'proof_digest'})
    return hashlib.sha256(encoded(value, bounds=bounds)).hexdigest()


def freeze_work_satisfaction(value, *, bounds=None):
    """Freeze closed original port/stream/coverage/cursor facts before transport.

    affected_inputs contains original {occurrence_id,input_port} ports.
    consumption_frontier contains {port,stream,coverage,cursor}, using the same
    finite/source/edge grammars as LocalBoundary. Empty sets mean no inputs;
    omission never means all branches. Input identity order is canonical.
    """
    b = limits(bounds)
    value = copied(value, bounds=b)
    _fields(value, _FIELDS)
    if value['schema'] != SCHEMA or value['kind'] not in ('action_take','local_limit'):
        raise DataflowError('INVALID_CONTRACT','Unknown work satisfaction kind/version')
    _id(value['action_id'])
    for key in ('plan_id','work_id','occurrence_id','proof_digest'): _digest(value[key])
    for key in ('plan_revision','limit','accepted_rows'): _uint(value[key])
    _uint(value['assignment_epoch'], positive=True)
    if value['limit'] != value['accepted_rows']:
        raise DataflowError('FENCED','Satisfaction must match the original limit exactly')
    # The boundary validator consumes only the original finite structural limits.
    # DTO construction without explicit bounds uses the same default limits.
    budget = object.__new__(_Budget)
    budget.bounds, budget.entries, budget.durable = b, 0, True
    ports = [(_port(p)['occurrence_id'],p['input_port']) for p in budget.items(value['affected_inputs'])]
    if len(set(ports)) != len(ports):
        raise DataflowError('FENCED','Satisfaction repeats an affected input')
    seen, covered, order = set(), set(), []
    for entry in budget.items(value['consumption_frontier']):
        _fields(entry, {'port','stream','coverage','cursor'})
        port, stream = _port(entry['port']), _stream(entry['stream'])
        key = checkpoint_input_id(value['work_id'], port, stream)
        if key in seen: raise DataflowError('FENCED','Satisfaction repeats an original input stream')
        seen.add(key); order.append(key)
        covered.add((port['occurrence_id'],port['input_port']))
        coverage = _coverage(entry['coverage'], budget)
        if coverage != entry['coverage']:
            raise DataflowError('FENCED','Satisfaction requires canonical actual coverage')
        if stream['kind'] == 'source':
            cursor = _cursor(entry['cursor'], budget)
            if (coverage['kind'] != 'source' or cursor['split_id'] != stream['split_id']
                    or port['occurrence_id'] != stream['source_id']
                    or max([coverage['through']] + [end for _,end in coverage['complete']]) > cursor['next_sequence']):
                raise DataflowError('FENCED','Satisfaction exceeds its original source cursor')
        elif entry['cursor'] is not None or coverage['kind'] not in ('edge','finite'):
            raise DataflowError('FENCED','Directed input satisfaction changed its original frontier kind')
    if covered != set(ports) or order != sorted(order):
        raise DataflowError('FENCED','Satisfaction changed its affected inputs or canonical stream order')
    if work_satisfaction_digest({k:v for k,v in value.items() if k != 'proof_digest'}, bounds=b) != value['proof_digest']:
        raise DataflowError('FENCED','Satisfaction changed its original proof digest')
    return _freeze(value)


def make_work_satisfaction(value, *, bounds):
    """Seal actual producer facts; 03 must still validate graph and shared demand."""
    result = copied(value, bounds=bounds)
    result['proof_digest'] = work_satisfaction_digest(result, bounds=bounds)
    return freeze_work_satisfaction(result, bounds=bounds)


def validate_work_satisfaction_replay(previous, value, *, bounds):
    """Permit exact replay only; changing range under the same work is fenced."""
    value = freeze_work_satisfaction(value, bounds=bounds)
    if previous is not None and freeze_work_satisfaction(previous,bounds=bounds) != value:
        raise DataflowError('FENCED','Work satisfaction conflicts with its original authorization')
    return value


def work_satisfied_command(satisfaction, *, run_id, allocation_id, boot_id, work, assignment_epoch, bounds):
    """Build the versioned command on the original authenticated stop channel."""
    from .dataflow_codec import wire_digest
    facts = freeze_work_satisfaction(satisfaction, bounds=bounds)
    result = dict(schema=CONTROL_SCHEMA,kind='terminal_satisfied',run_id=run_id,
        allocation_id=allocation_id,boot_id=boot_id,work_id=work.work_id,
        assignment_epoch=assignment_epoch,work_digest=wire_digest(work,'PartitionWork',bounds),
        satisfaction=copied(facts,bounds=bounds),satisfaction_digest=facts['proof_digest'])
    return copied(decode_work_satisfied_command(result,bounds=bounds),bounds=bounds)


def decode_work_satisfied_command(value, *, bounds):
    value = copied(value,bounds=bounds)
    _fields(value, {'schema','kind','run_id','allocation_id','boot_id','work_id',
                   'assignment_epoch','work_digest','satisfaction','satisfaction_digest'})
    if value['schema'] != CONTROL_SCHEMA or value['kind'] != 'terminal_satisfied':
        raise DataflowError('INVALID_CONTRACT','Unknown work stop command')
    for key in ('run_id','allocation_id','boot_id'): _id(value[key])
    for key in ('work_id','work_digest','satisfaction_digest'): _digest(value[key])
    _uint(value['assignment_epoch'],positive=True)
    facts = freeze_work_satisfaction(value['satisfaction'],bounds=bounds)
    if any(value[k] != facts[k] for k in ('work_id','assignment_epoch')) or value['satisfaction_digest'] != facts['proof_digest']:
        raise DataflowError('FENCED','Work stop command changed its original authorization')
    return _freeze(value)


def validate_work_satisfaction_owner(value, *, assignment, work, assignment_epoch, bounds):
    """Verify deployment/work/ports; 03 separately proves sealed demand semantics."""
    value = freeze_work_satisfaction(value,bounds=bounds)
    if any(value[k] != getattr(assignment,k) for k in ('action_id','plan_id','plan_revision')) or (
            value['work_id'],value['assignment_epoch']) != (work.work_id,assignment_epoch):
        raise DataflowError('FENCED','Work satisfaction belongs to another assignment')
    stages = [s for s in assignment.stages if s.stage_id == work.stage_id]
    if len(stages)!=1:
        raise DataflowError('FENCED','Work satisfaction has no original stage')
    occurrences = stages[0].occurrences
    for entry in value['consumption_frontier']:
        stream,port=entry['stream'],entry['port']
        if port['occurrence_id'] not in occurrences:
            raise DataflowError('FENCED','Satisfaction targets another stage input')
        if stream['kind']=='source':
            if stream['split_id'] not in work.source_split_ids:
                raise DataflowError('FENCED','Satisfaction targets another source split')
        elif stream['target_partition'] != work.partition_id or not any(
                e.edge_id==stream['edge_id'] and e.route_epoch==stream['route_epoch']
                and stream['producer_partition'] in e.producer_partitions
                and stream['target_partition'] in e.consumer_partitions for e in assignment.inputs):
            raise DataflowError('FENCED','Satisfaction changed its original directed input')
    return value


def validate_work_completion_satisfaction(completion, value, *, bounds=None):
    """Check cold completion proof as well as the live authorization."""
    get = lambda key: completion[key] if type(completion) is dict else getattr(completion,key)
    facts = freeze_work_satisfaction(value,bounds=bounds)
    if (get('schema') != 'demiflow.work_completion.v3' or get('completion_reason') != 'terminal_satisfied'
            or any(get(k)!=facts[k] for k in ('action_id','plan_id','plan_revision','work_id','assignment_epoch'))
            or get('terminal_stop_digest') != facts['proof_digest']):
        raise DataflowError('FENCED','Completion changed its original work satisfaction')
    return facts


def work_satisfaction_roots(value, *, bounds=None):
    """Enumerate only declared material references, including original cursors."""
    from .dataflow_codec import artifact_reference_from_fields
    value=freeze_work_satisfaction(value,bounds=bounds)
    refs={}
    for entry in value['consumption_frontier']:
        cursor,coverage=entry['cursor'],entry['coverage']
        candidates = ([cursor['lease_ref'],*cursor['pending_refs']] if cursor is not None else [])
        if coverage['kind']=='finite': candidates.append(coverage['manifest_ref'])
        for fields in candidates:
            if fields is None: continue
            ref=artifact_reference_from_fields(dict(fields)); key=(ref.store_id,ref.key)
            if key in refs and refs[key]!=ref: raise DataflowError('FENCED','Conflicting satisfaction material identity')
            refs[key]=ref
    return tuple(refs[k] for k in sorted(refs))


def work_satisfaction_format_bound(value, *, bounds):
    """Actual value admission; producers must separately prove their worst case."""
    freeze_work_satisfaction(value,bounds=bounds)
    return MappingProxyType(measured(value,bounds=bounds))


def encode_work_satisfaction(value, *, bounds):
    """Encode the complete closed authorization within the original workspace."""
    return encoded(freeze_work_satisfaction(value,bounds=bounds),bounds=bounds)


def decode_work_satisfaction(raw, *, bounds):
    """Decode a bounded value, without conferring control-channel authority."""
    return freeze_work_satisfaction(decoded(raw,bounds=bounds),bounds=bounds)


def validate_work_satisfaction_report(value, *, work_id, assignment_epoch, plan_revision, bounds=None):
    """09's local-Limit report is evidence for 03, never its own authorization."""
    facts = freeze_work_satisfaction(value,bounds=bounds)
    if facts['kind'] != 'local_limit' or any(facts[k] != v for k,v in
            (('work_id',work_id),('assignment_epoch',assignment_epoch),('plan_revision',plan_revision))):
        raise DataflowError('FENCED','Limit report changed its original work or is not local')
    return facts
