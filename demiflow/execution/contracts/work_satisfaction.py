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
SCHEMA_V2 = 'demiflow.work_satisfaction.v2'
SCHEMA_V3 = 'demiflow.work_satisfaction.v3'
SCHEMA_V4 = 'demiflow.work_satisfaction.v4'
CONTROL_SCHEMA_V5 = 'demiflow.terminal_satisfied_control.v5'
CONTROL_SCHEMA_V4 = 'demiflow.terminal_satisfied_control.v4'
REPORT_SCHEMA = 'demiflow.work_satisfaction_report.v2'
CONTROL_SCHEMA_V3 = 'demiflow.terminal_satisfied_control.v3'
CONTROL_SCHEMA = 'demiflow.terminal_satisfied_control.v2'
_FIELDS = {'schema','action_id','plan_id','plan_revision','work_id','assignment_epoch',
           'kind','occurrence_id','limit','accepted_rows','affected_inputs',
           'consumption_frontier','proof_digest'}


def work_satisfaction_digest(value, *, bounds):
    """Digest original content without its proof_digest; never invent a frontier."""
    value = copied(value, bounds=bounds)
    _fields(value, (_FIELDS_V4 if value.get('schema')==SCHEMA_V4 else _FIELDS_V3 if value.get('schema')==SCHEMA_V3 else _FIELDS_V2 if value.get('schema')==SCHEMA_V2 else _FIELDS) - {'proof_digest'})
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
    if type(value) is not dict:
        raise DataflowError('INVALID_CONTRACT','Work satisfaction requires a closed mapping')
    if value.get('schema')==SCHEMA_V3:
        return _freeze_v3(value,bounds=b)
    if value.get('schema') in (SCHEMA_V2, SCHEMA_V4):
        return _freeze_v2(value,bounds=b,report=False)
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
    if result.get('schema') in (SCHEMA_V2,SCHEMA_V3,SCHEMA_V4): result.setdefault('satisfaction_id',work_satisfaction_id(result,bounds=bounds))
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
    result = dict(schema=CONTROL_SCHEMA_V5 if facts['schema']==SCHEMA_V4 else CONTROL_SCHEMA_V4 if facts['schema']==SCHEMA_V3 else CONTROL_SCHEMA_V3 if facts['schema']==SCHEMA_V2 else CONTROL_SCHEMA,kind='terminal_satisfied',run_id=run_id,
        allocation_id=allocation_id,boot_id=boot_id,work_id=work.work_id,
        assignment_epoch=assignment_epoch,work_digest=wire_digest(work,'PartitionWork',bounds),
        satisfaction=copied(facts,bounds=bounds),satisfaction_digest=facts['proof_digest'])
    return copied(decode_work_satisfied_command(result,bounds=bounds),bounds=bounds)


def decode_work_satisfied_command(value, *, bounds):
    value = copied(value,bounds=bounds)
    _fields(value, {'schema','kind','run_id','allocation_id','boot_id','work_id',
                   'assignment_epoch','work_digest','satisfaction','satisfaction_digest'})
    if value['schema'] not in (CONTROL_SCHEMA,CONTROL_SCHEMA_V3,CONTROL_SCHEMA_V4,CONTROL_SCHEMA_V5) or value['kind'] != 'terminal_satisfied':
        raise DataflowError('INVALID_CONTRACT','Unknown work stop command')
    for key in ('run_id','allocation_id','boot_id'): _id(value[key])
    for key in ('work_id','work_digest','satisfaction_digest'): _digest(value[key])
    _uint(value['assignment_epoch'],positive=True)
    facts = freeze_work_satisfaction(value['satisfaction'],bounds=bounds)
    if {SCHEMA:CONTROL_SCHEMA,SCHEMA_V2:CONTROL_SCHEMA_V3,SCHEMA_V3:CONTROL_SCHEMA_V4,SCHEMA_V4:CONTROL_SCHEMA_V5}[facts['schema']] != value['schema']:
        raise DataflowError('FENCED','Stop command changed its original fact version')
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
    if value['schema']==SCHEMA_V3 and any(o['run_id']!=assignment.run_id for o in value['origins']):
        raise DataflowError('FENCED','Downstream origins belong to another run')
    if value['schema'] in (SCHEMA_V2, SCHEMA_V3, SCHEMA_V4):
        # action_take names the sealed action terminal even on an upstream
        # work. Only affected_inputs authorize this physical owner to close;
        # 03 and 13 separately verify the global terminal and logical ports.
        local_ports = value['affected_inputs']
        if value['kind'] not in ('action_take', 'consumer_close'):
            local_ports = (*value.get('satisfied_ports', ()), *local_ports)
        if any(p['occurrence_id'] not in occurrences for p in local_ports):
            raise DataflowError('FENCED','Satisfaction targets another logical occurrence')
    for entry in ((*value['boundary_frontier']['inputs'],*value['boundary_frontier']['pending_inputs']) if value['schema'] in (SCHEMA_V2,SCHEMA_V3,SCHEMA_V4) else value['consumption_frontier']):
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
    if (facts['schema'] != SCHEMA or get('schema') != 'demiflow.work_completion.v3' or get('completion_reason') != 'terminal_satisfied'
            or any(get(k)!=facts[k] for k in ('action_id','plan_id','plan_revision','work_id','assignment_epoch'))
            or get('terminal_stop_digest') != facts['proof_digest']):
        raise DataflowError('FENCED','Completion changed its original work satisfaction')
    return facts


def work_satisfaction_roots(value, *, bounds=None):
    """Enumerate only declared material references, including original cursors."""
    from .dataflow_codec import artifact_reference_from_fields
    value=freeze_work_satisfaction(value,bounds=bounds)
    refs={}
    def keep(ref):
        key=(ref.store_id,ref.key)
        if key in refs and refs[key]!=ref:
            raise DataflowError('FENCED','Conflicting satisfaction material identity')
        refs[key]=ref
    for entry in (value['boundary_frontier']['inputs'] if value['schema'] in (SCHEMA_V2,SCHEMA_V3,SCHEMA_V4) else value['consumption_frontier']):
        cursor,coverage=entry['cursor'],entry['coverage']
        candidates = ([cursor['lease_ref'],*cursor['pending_refs']] if cursor is not None else [])
        if coverage['kind']=='finite': candidates.append(coverage['manifest_ref'])
        for fields in candidates:
            if fields is None: continue
            ref=artifact_reference_from_fields(dict(fields)); key=(ref.store_id,ref.key)
            if key in refs and refs[key]!=ref: raise DataflowError('FENCED','Conflicting satisfaction material identity')
            refs[key]=ref
    if value['schema'] in (SCHEMA_V2,SCHEMA_V3,SCHEMA_V4):
        for ref in boundary_frontier_roots(value['boundary_frontier'],work_id=value['work_id'],bounds=limits(bounds)):
            keep(ref)
    if value['schema']==SCHEMA_V3:
        from .dataflow_codec import wire_artifact_roots, _frame_schema
        for origin in value['origins']:
            for ref in work_satisfaction_roots(origin['satisfaction'],bounds=bounds):
                keep(ref)
        for work in (*[o['work'] for o in value['origins']], *[e['consumer_work'] for e in value['demand_edges']]):
            payload=copied(work,bounds=bounds)
            for ref in wire_artifact_roots(dict(schema=_frame_schema('PartitionWork',payload),
                    type='PartitionWork',payload=payload),type_name='PartitionWork',bounds=limits(bounds)):
                keep(ref)
    return tuple(refs[k] for k in sorted(refs))


def work_satisfaction_format_bound(value, *, bounds):
    """Actual value admission; producers must separately prove their worst case."""
    freeze_work_satisfaction(value,bounds=bounds)
    return MappingProxyType(measured(value,bounds=bounds))


def work_satisfaction_v3_member_limit(*, origin_count, demand_edge_count,
        affected_input_count, work_limit, local_satisfaction_limit, frontier_limit, bounds):
    """Prove one complete v3 member from sealed graph counts and owner maxima.

    The three CompletionMemberLimit inputs each bound one full PartitionWork
    payload, original v2 local authorization and target boundary respectively.
    They must cover all potentially referenced works/partitions, not one live
    sample. None means unknown. The returned singleton includes the flat table,
    every origin ID in every edge, ports, identity/digest and array punctuation;
    completion_bounds composes its encode/decode coexistence costs. This pure
    format function grants no permission and does not inspect a running owner.
    """
    from .completion_bounds import CompletionMemberLimit
    for n in (origin_count,demand_edge_count,affected_input_count):_uint(n)
    if (origin_count>bounds.max_nodes*bounds.max_partitions or
            demand_edge_count>bounds.max_edges*bounds.max_partitions**2 or
            affected_input_count>bounds.max_edges+bounds.max_nodes):
        return None
    if not origin_count or not affected_input_count:
        raise DataflowError('INVALID_CONTRACT','Downstream proof requires original origins and ports')
    if any(v is None for v in (work_limit,local_satisfaction_limit,frontier_limit)):return None
    if any(type(v) is not CompletionMemberLimit or v.count!=1
            for v in (work_limit,local_satisfaction_limit,frontier_limit)):
        raise DataflowError('INVALID_CONTRACT','Downstream proof requires complete singleton owner maxima')
    # ASCII IDs <=128, SHA256 <=64, int63 <=19; 4096/128 covers
    # the closed shell and keys. Every reference is in the supplied work or
    # boundary grammar; no opaque arbitrary JSON is assigned a zero cost.
    size=(4096 + frontier_limit.encoded_bytes + 384*affected_input_count
        + origin_count*(1024+work_limit.encoded_bytes+local_satisfaction_limit.encoded_bytes)
        + demand_edge_count*(2048+work_limit.encoded_bytes+67*origin_count))
    nodes=(128 + frontier_limit.nodes + 8*affected_input_count
        + origin_count*(32+work_limit.nodes+local_satisfaction_limit.nodes)
        + demand_edge_count*(64+work_limit.nodes+origin_count))
    if size>=2**63 or nodes>65536:return None
    return CompletionMemberLimit(1,size,nodes)


def encode_work_satisfaction(value, *, bounds):
    """Encode the complete closed authorization within the original workspace."""
    return encoded(freeze_work_satisfaction(value,bounds=bounds),bounds=bounds)


def decode_work_satisfaction(raw, *, bounds):
    """Decode a bounded value, without conferring control-channel authority."""
    return freeze_work_satisfaction(decoded(raw,bounds=bounds),bounds=bounds)


def validate_work_satisfaction_report(value, *, work_id, assignment_epoch, plan_revision, bounds=None):
    """09's local-Limit report is evidence for 03, never its own authorization."""
    facts = (_freeze_v2(value,bounds=limits(bounds),report=True) if value.get('schema')==REPORT_SCHEMA
             else freeze_work_satisfaction(value,bounds=bounds))
    if facts['kind'] != 'local_limit' or any(facts[k] != v for k,v in
            (('work_id',work_id),('assignment_epoch',assignment_epoch),('plan_revision',plan_revision))):
        raise DataflowError('FENCED','Limit report changed its original work or is not local')
    return facts

_FIELDS_V2=(_FIELDS-{'consumption_frontier'})|{'satisfaction_id','satisfied_ports','boundary_frontier'}
_FIELDS_V4=_FIELDS_V2-{'limit'}
_REPORT_FIELDS=_FIELDS_V2-{'affected_inputs','proof_digest'}
_ID_FIELDS=('action_id','plan_id','plan_revision','work_id','assignment_epoch','kind','occurrence_id')
_FIELDS_V3={'schema','kind','action_id','plan_id','plan_revision','work_id','assignment_epoch',
            'satisfaction_id','affected_inputs','boundary_frontier','origins','demand_edges','proof_digest'}


def freeze_demand_evidence(value, *, bounds):
    """Freeze the original flat demand table; 03/09 still prove graph coverage.

    Work values are the closed PartitionWork wire payloads, not new dispatches.
    A digest or a structurally valid table never authenticates an event, epoch,
    route, started consumer or complete branch closure.
    """
    from .dataflow_codec import _validate_payload, compute_whole_work_id, compute_chunk_work_id
    value=copied(value,bounds=bounds);_fields(value,{'origins','demand_edges'})
    for key, maximum in (('origins',bounds.max_nodes*bounds.max_partitions),
                         ('demand_edges',bounds.max_edges*bounds.max_partitions**2)):
        if type(value[key]) is not list or len(value[key])>maximum:
            raise DataflowError('BUDGET_EXCEEDED','Demand evidence exceeds original graph cardinality')
    origins={}; works={}; epochs={}; identity=None
    def work_fields(work, action, revision):
        _validate_payload(work,'PartitionWork')
        chunk=work.get('chunk')
        expected=(compute_whole_work_id(action,revision,work['stage_id'],work['partition_id'])
            if chunk is None else compute_chunk_work_id(action,revision,work['stage_id'],work['partition_id'],
                chunk['domain_id'],chunk['split_ordinal'],chunk['chunk_ordinal']))
        if work['work_id']!=expected or (work['work_id'] in works and works[work['work_id']]!=work):
            raise DataflowError('FENCED','Demand changed an original work identity or content')
        works[work['work_id']]=work
    for origin in value['origins']:
        _fields(origin,{'run_id','allocation_id','boot_id','work','satisfaction'})
        for key in ('run_id','allocation_id','boot_id'):_id(origin[key])
        _fields(origin['satisfaction'],_FIELDS_V2)
        if origin['satisfaction']['schema']!=SCHEMA_V2:
            raise DataflowError('FENCED','Demand origins cannot embed another authorization chain')
        fact=freeze_work_satisfaction(origin['satisfaction'],bounds=bounds)
        if fact['schema']!=SCHEMA_V2 or fact['kind']!='local_limit':
            raise DataflowError('FENCED','Demand requires an original v2 local Limit, never a history chain')
        current=(origin['run_id'],fact['action_id'],fact['plan_id'],fact['plan_revision'])
        if identity is not None and identity!=current:
            raise DataflowError('FENCED','Demand origins belong to different runs or plans')
        identity=current
        work_fields(origin['work'],fact['action_id'],fact['plan_revision'])
        if fact['work_id']!=origin['work']['work_id']:
            raise DataflowError('FENCED','Demand origin changed its authorized work')
        sid=fact['satisfaction_id']
        if sid in origins:raise DataflowError('FENCED','Demand repeats an original Limit')
        origins[sid]=fact
    if list(origins)!=sorted(origins):
        raise DataflowError('FENCED','Demand origins must be canonically ordered')
    keys=[]; streams=set()
    for row in value['demand_edges']:
        _fields(row,{'stream','consumer_work','consumer_assignment_epoch','origin_ids'})
        stream=_stream(row['stream']);work=row['consumer_work'];epoch=row['consumer_assignment_epoch']
        _uint(epoch,positive=True)
        ids=row['origin_ids']
        if (type(ids) is not list or not ids or len(ids)>len(origins)
                or any(type(sid) is not str for sid in ids) or ids!=sorted(set(ids))
                or not set(ids)<=origins.keys() or stream['kind']!='edge'):
            raise DataflowError('FENCED','Demand edge lacks its original unique Limit origins')
        work_fields(work,identity[1],identity[3])
        if (work['partition_id']!=stream['target_partition'] or
                epochs.setdefault(work['work_id'],epoch)!=epoch):
            raise DataflowError('FENCED','Demand changed its original consumer partition or epoch')
        for sid in ids:
            fact=origins[sid]
            if fact['work_id']==work['work_id'] and fact['assignment_epoch']!=epoch:
                raise DataflowError('FENCED','Demand replaced an original Limit assignment epoch')
        sk=tuple(stream[k] for k in ('edge_id','producer_partition','target_partition','route_epoch'))
        if sk in streams:raise DataflowError('FENCED','Demand repeats an original stream consumer')
        streams.add(sk);keys.append((*sk,work['work_id'],epoch))
    if keys!=sorted(keys):raise DataflowError('FENCED','Demand edges must be canonically ordered')
    return _freeze(value)


def _freeze_v3(value, *, bounds):
    _fields(value,_FIELDS_V3)
    if value['kind']!='downstream_satisfied':
        raise DataflowError('INVALID_CONTRACT','Unknown downstream satisfaction kind')
    _id(value['action_id'])
    for key in ('plan_id','work_id','satisfaction_id','proof_digest'):_digest(value[key])
    _uint(value['plan_revision']);_uint(value['assignment_epoch'],positive=True)
    ports=value['affected_inputs']
    if type(ports) is not list or not ports or len(ports)>bounds.max_edges+bounds.max_nodes:
        raise DataflowError('BUDGET_EXCEEDED','Downstream satisfaction needs bounded explicit input ports')
    keys=[(_port(p)['occurrence_id'],p['input_port'] or '') for p in ports]
    if keys!=sorted(set(keys)):
        raise DataflowError('FENCED','Downstream inputs must be sorted and unique')
    frontier=freeze_boundary_frontier(value['boundary_frontier'],work_id=value['work_id'],bounds=bounds)
    covered={(e['port']['occurrence_id'],e['port']['input_port'] or '')
             for role in ('inputs','pending_inputs') for e in frontier[role]}
    if not set(keys)<=covered:
        raise DataflowError('FENCED','Downstream stop lacks its actual target boundary')
    evidence=freeze_demand_evidence({k:value[k] for k in ('origins','demand_edges')},bounds=bounds)
    if not evidence['origins'] or any(any(o['satisfaction'][k]!=value[k]
            for k in ('action_id','plan_id','plan_revision')) for o in evidence['origins']):
        raise DataflowError('FENCED','Downstream authority lacks its original plan origins')
    if (value['satisfaction_id']!=work_satisfaction_id(value,bounds=bounds) or
            value['proof_digest']!=work_satisfaction_digest({k:v for k,v in value.items() if k!='proof_digest'},bounds=bounds)):
        raise DataflowError('FENCED','Downstream authority changed its original identity or content')
    return _freeze(value)


def work_satisfaction_id(value, *, bounds):
    """Stable occurrence identity; content changes never mint another permission."""
    fields = (_ID_FIELDS if value.get('schema')!=SCHEMA_V3 else
              ('action_id','plan_id','plan_revision','work_id','assignment_epoch','kind','affected_inputs'))
    return hashlib.sha256(encoded({k:value[k] for k in fields},bounds=bounds)).hexdigest()


def freeze_boundary_frontier(value, *, work_id, bounds):
    """Original LocalBoundary processed/pending inputs only; no invented EOF."""
    from .local_boundary import _input
    value=copied(value,bounds=bounds);_fields(value,{'inputs','pending_inputs'})
    budget=_Budget(bounds)
    for key,pending in (('inputs',False),('pending_inputs',True)):
        seen=[]
        for entry in budget.items(value[key]):
            actual=_input(entry,budget,work_id,pending=pending)
            if actual!=entry:
                raise DataflowError('FENCED','Frontier must preserve canonical actual processed/pending coverage')
            seen.append(entry['input_id'])
        if seen!=sorted(set(seen)):
            raise DataflowError('FENCED','Frontier repeats or reorders original input streams')
    from .local_boundary import _intersects
    processed={item['input_id']:item for item in value['inputs']}
    for item in value['pending_inputs']:
        old=processed.get(item['input_id'])
        if old is not None and _intersects(old['coverage'],item['coverage']):
            raise DataflowError('FENCED','Work frontier pending input overlaps processed input')
    return _freeze(value)


def _freeze_v2(value, *, bounds, report):
    value=copied(value,bounds=bounds)
    close = not report and value.get('schema') == SCHEMA_V4
    _fields(value,_REPORT_FIELDS if report else _FIELDS_V4 if close else _FIELDS_V2)
    if (value['schema']!=(REPORT_SCHEMA if report else SCHEMA_V4 if close else SCHEMA_V2)
            or value['kind'] not in (('consumer_close',) if close else ('local_limit','action_take'))):
        raise DataflowError('INVALID_CONTRACT','Unknown work demand fact')
    _id(value['action_id'])
    for k in ('plan_id','work_id','occurrence_id','satisfaction_id'):_digest(value[k])
    for k in (('plan_revision','accepted_rows') if close else ('plan_revision','limit','accepted_rows')):_uint(value[k])
    _uint(value['assignment_epoch'],positive=True)
    if (not close and value['accepted_rows']!=value['limit']
            or value['satisfaction_id']!=work_satisfaction_id(value,bounds=bounds)):
        raise DataflowError('FENCED','Limit fact changed its stable identity or satisfied value')
    for key in (('satisfied_ports',) if report else ('satisfied_ports','affected_inputs')):
        if type(value[key]) is not list or len(value[key])>bounds.max_edges:
            raise DataflowError('BUDGET_EXCEEDED','Satisfaction ports exceed the original graph')
        keys=[]
        for port in value[key]:
            _port(port);keys.append((port['occurrence_id'],port['input_port'] or ''))
            if key=='satisfied_ports' and value['kind']=='local_limit' and port['occurrence_id']!=value['occurrence_id']:
                raise DataflowError('FENCED','Local Limit report changed its logical input')
        if keys!=sorted(set(keys)):raise DataflowError('FENCED','Satisfaction ports must be canonical and unique')
    frontier=freeze_boundary_frontier(value['boundary_frontier'],work_id=value['work_id'],bounds=bounds)
    if not report:
        covered={(e['port']['occurrence_id'],e['port']['input_port']) for role in ('inputs','pending_inputs') for e in frontier[role]}
        if not {(p['occurrence_id'],p['input_port']) for p in value['affected_inputs']}<=covered:
            raise DataflowError('FENCED','Stop permission lacks its real physical boundary')
        _digest(value['proof_digest'])
        if value['proof_digest']!=work_satisfaction_digest({k:v for k,v in value.items() if k!='proof_digest'},bounds=bounds):
            raise DataflowError('FENCED','Authorization content changed under its stable identity')
    return _freeze(value)


def make_work_satisfaction_report(value, *, bounds):
    """09 reports observed local satisfaction, without stop permission."""
    value=copied(value,bounds=bounds)
    value.setdefault('satisfaction_id',work_satisfaction_id(value,bounds=bounds))
    result=_freeze_v2(value,bounds=bounds,report=True)
    if result['kind']!='local_limit':raise DataflowError('FENCED','Only 03 assembles action_take authority')
    return result


def freeze_work_satisfactions(values, *, bounds=None):
    """Canonical authorization set; distinct Limit occurrences may coexist."""
    b=limits(bounds)
    values=copied(values,bounds=b)
    if type(values) is not list or len(values)>b.max_nodes+b.max_edges:
        raise DataflowError('BUDGET_EXCEEDED','Satisfaction set exceeds original graph/control limits')
    result=tuple(freeze_work_satisfaction(v,bounds=b) for v in values)
    if any(v['schema'] not in (SCHEMA_V2,SCHEMA_V3,SCHEMA_V4) for v in result):
        raise DataflowError('INCOMPATIBLE_HISTORY','Old single facts cannot prove a multiple-Limit completion')
    if sum(v['schema'] in (SCHEMA_V2,SCHEMA_V4) for v in result)>b.max_nodes:
        raise DataflowError('BUDGET_EXCEEDED','Local Limit set exceeds the original node bound')
    keys=[v['satisfaction_id'] for v in result]
    if keys!=sorted(set(keys)):raise DataflowError('FENCED','Completion satisfaction set must be sorted and unique')
    closed=set()
    for fact in result:
        if fact['schema']==SCHEMA_V3:
            ports={(fact['work_id'],fact['assignment_epoch'],p['occurrence_id'],p['input_port'])
                   for p in fact['affected_inputs']}
            if closed & ports:
                raise DataflowError('FENCED','Downstream authorization expands an already closed port')
            closed.update(ports)
    return result


def validate_work_completion_satisfactions(completion, values, *, bounds=None):
    """Freeze a complete work's occurrence set; 13 separately authenticates coverage."""
    get=lambda k:completion[k] if type(completion) is dict else getattr(completion,k)
    facts=freeze_work_satisfactions(values,bounds=bounds)
    if get('schema') not in ('demiflow.work_completion.v4','demiflow.work_completion.v5'):
        raise DataflowError('INVALID_CONTRACT','Multiple Limit facts require completion v4')
    if get('completion_reason')=='terminal_satisfied' and not facts:
        raise DataflowError('FENCED','Satisfied completion lacks its original authorizations')
    for fact in facts:
        if get('schema')=='demiflow.work_completion.v4' and fact['schema'] in (SCHEMA_V3,SCHEMA_V4):
            raise DataflowError('INCOMPATIBLE_HISTORY','Downstream authority requires completion v5')
        if fact['schema']==SCHEMA_V3 and any(o['run_id']!=get('run_id') for o in fact['origins']):
            raise DataflowError('FENCED','Completion changed the original demand run')
        if any(get(k)!=fact[k] for k in ('action_id','plan_id','plan_revision','work_id','assignment_epoch')):
            raise DataflowError('FENCED','Completion includes another work satisfaction')
    return facts


def boundary_frontier_roots(value, *, work_id, bounds):
    """Typed cursor/finite/pending material roots, never strings in business metadata."""
    from .dataflow import ArtifactRef,canonical_recovery_roots
    value=freeze_boundary_frontier(value,work_id=work_id,bounds=bounds);refs=[]
    for role in ('inputs','pending_inputs'):
        for entry in value[role]:
            if entry['coverage']['kind']=='finite':refs.append(entry['coverage']['manifest_ref'])
            cursor=entry.get('cursor')
            if cursor is not None:refs.extend((cursor['lease_ref'],*cursor['pending_refs']))
            for material in entry.get('materials',()):
                # _materials is the closed LocalBoundary material grammar.
                refs.append(material['data_ref'])
    return canonical_recovery_roots(tuple(ArtifactRef(**dict(r)) for r in refs if r is not None),())[0]


def work_frontier_request_identity(*, action_id, plan_id, plan_revision, work_id,
                                   assignment_epoch, limit=None, affected_inputs=None, consumed_rows=None):
    """One public identity for the request and its later stop authority.

    Preserve existing v1 request IDs; no new wire field or authority is added.
    A local Limit report is separate and cannot settle a frontier request.
    """
    from .recovery_contract import identity
    _id(action_id); _digest(plan_id); _digest(work_id)
    _uint(plan_revision); _uint(assignment_epoch, positive=True)
    if consumed_rows is not None:
        _uint(consumed_rows)
        if limit is not None or affected_inputs is not None:
            raise DataflowError('INVALID_CONTRACT', 'Consumer close cannot claim a declared limit or another demand')
        return identity(['consumer-close-frontier', action_id, plan_id, plan_revision, work_id, assignment_epoch, consumed_rows])
    if affected_inputs is None:
        _uint(limit)
        return identity(['action-take-frontier', action_id, plan_id, work_id, assignment_epoch, limit])
    ports = [(port['occurrence_id'], port['input_port'] or '') for port in affected_inputs]
    if not ports or ports != sorted(set(ports)):
        raise DataflowError('INVALID_CONTRACT', 'Downstream frontier requires its canonical nonempty port set')
    return identity(['downstream-frontier', action_id, plan_id, plan_revision, work_id, assignment_epoch, ports])


def request_work_frontier(*, run_id, allocation_id, boot_id, work_id, assignment_epoch, request_id, bounds):
    """Request a frozen common boundary on the original control path."""
    return decode_work_frontier_request(dict(schema='demiflow.work_frontier_request.v1',
        kind='request_work_frontier',run_id=run_id,allocation_id=allocation_id,boot_id=boot_id,
        work_id=work_id,assignment_epoch=assignment_epoch,request_id=request_id),bounds=bounds)


def decode_work_frontier_request(value, *, bounds):
    value=copied(value,bounds=bounds)
    _fields(value,{'schema','kind','run_id','allocation_id','boot_id','work_id','assignment_epoch','request_id'})
    if value['schema']!='demiflow.work_frontier_request.v1' or value['kind']!='request_work_frontier':
        raise DataflowError('INVALID_CONTRACT','Unknown work frontier request')
    for k in ('run_id','allocation_id','boot_id'):_id(value[k])
    for k in ('work_id','request_id'):_digest(value[k])
    _uint(value['assignment_epoch'],positive=True)
    return _freeze(value)


def work_frontier_payload(*, request_id, boundary_frontier, work_id, bounds):
    frontier=freeze_boundary_frontier(boundary_frontier,work_id=work_id,bounds=bounds)
    digest=hashlib.sha256(encoded(dict(request_id=request_id,work_id=work_id,boundary_frontier=frontier),bounds=bounds)).hexdigest()
    return validate_work_frontier_payload(dict(request_id=request_id,boundary_digest=digest,boundary_frontier=frontier),
        work_id=work_id,bounds=bounds)


def validate_work_frontier_payload(value, *, work_id, bounds=None):
    b=limits(bounds);value=copied(value,bounds=b)
    _fields(value,{'request_id','boundary_digest','boundary_frontier'})
    _digest(work_id);_digest(value['request_id']);_digest(value['boundary_digest'])
    freeze_boundary_frontier(value['boundary_frontier'],work_id=work_id,bounds=b)
    expected=hashlib.sha256(encoded(dict(request_id=value['request_id'],work_id=work_id,
        boundary_frontier=value['boundary_frontier']),bounds=b)).hexdigest()
    if expected!=value['boundary_digest']:raise DataflowError('FENCED','Work frontier changed original boundary')
    return _freeze(value)
