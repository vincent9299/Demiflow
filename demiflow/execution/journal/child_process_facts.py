"""Original child intents and terminal inventory in runtime_sources only."""
import json
from types import MappingProxyType
from demiflow.execution.contracts.dataflow import Bounds
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document, identity, identifier
from .recovery_read_budget import preflight

ORIGIN = 'request-share-sender-origin'
VERSION = 'demiflow.request-share-sender-origin.v3'
MEMBER = 'demiflow.child-process-origin.v1'
COVERAGE = 'demiflow.child-process-coverage.v3'


def initialize(db, run_id):
    """Only the first native identity transaction may establish full v3 origin."""
    db.execute('INSERT INTO runtime_sources(action_id,document) VALUES (?,?)', (ORIGIN,
        document(dict(schema=VERSION,run_id=run_id,owners=0,children=0,complete=True)).decode()))


def _migrate(db):
    if 'child_allocation_id' not in {row[1] for row in db.execute('PRAGMA table_info(runtime_sources)')}:
        db.execute('ALTER TABLE runtime_sources ADD COLUMN child_allocation_id TEXT')
    db.execute('CREATE INDEX IF NOT EXISTS child_process_inventory ON runtime_sources(child_allocation_id,action_id) '
               'WHERE child_allocation_id IS NOT NULL')
    db.execute("CREATE INDEX IF NOT EXISTS child_process_intent_order ON runtime_sources"
               "(child_allocation_id,json_extract(document,'$.intent_id')) WHERE child_allocation_id IS NOT NULL")


def coverage_key(allocation_id):
    identifier(allocation_id)
    return 'child-process-coverage-' + identity(allocation_id)


def member_key(allocation_id, boot_id, intent_id):
    for value in (allocation_id,boot_id,intent_id): identifier(value)
    return 'child-process-origin-' + identity([allocation_id,boot_id,intent_id])


def _read(db, key, bounds):
    preflight(db,[('SELECT document AS value FROM runtime_sources WHERE action_id=?',(key,))],
              bounds=bounds,maximum=min(bounds.max_control_bytes,bounds.max_state_bytes),max_documents=1)
    row = db.execute('SELECT document FROM runtime_sources WHERE action_id=?',(key,)).fetchone()
    value=json.loads(row[0]) if row else None
    if value is not None and type(value) is not dict:
        raise DataflowError('CORRUPT_ARTIFACT','Child fact must be an original object')
    return value


def _write(db, key, value, bounds, *, allocation=None):
    raw = document(value,min(bounds.max_control_bytes,bounds.max_state_bytes)).decode()
    db.execute('INSERT INTO runtime_sources(action_id,document,child_allocation_id) VALUES (?,?,?) '
        'ON CONFLICT(action_id) DO UPDATE SET document=excluded.document,child_allocation_id=excluded.child_allocation_id',
        (key,raw,allocation))


def cover_allocation(db, *, run_id, attempt, fence, action_id, allocation_id, boot_id, bounds, prior_binding):
    """Establish zero-intent coverage before the first business authorization."""
    _migrate(db)
    key = coverage_key(allocation_id)
    old = _read(db,key,bounds)
    expected = dict(schema=COVERAGE,run_id=run_id,attempt=attempt,fence=fence,action_id=action_id,
                    allocation_id=allocation_id,boot_id=boot_id)
    if old is not None:
        if any(old.get(k)!=v for k,v in expected.items()):
            raise DataflowError('FENCED','Child inventory changed its original parent birth')
        return
    origin = _read(db,ORIGIN,bounds)
    complete = origin is not None and origin.get('schema')==VERSION and (
        prior_binding is None or not prior_binding['business_enabled'])
    value = dict(expected,coverage='complete_v3' if complete else 'legacy_unknown',total_count=0,revision=0)
    _write(db,key,value,bounds)


def read_member(db, event, intent_id, bounds):
    key = member_key(event.allocation_id,event.boot_id,intent_id)
    value = _read(db,key,bounds)
    if value is None:
        raise DataflowError('FENCED','Child lifecycle has no original persisted intent')
    coordinates = ('run_id','attempt','fence','scope_id','allocation_id','boot_id','plan_revision')
    if value.get('schema')!=MEMBER or value.get('intent_id')!=intent_id or any(
            value.get(name)!=getattr(event,name) for name in coordinates):
        raise DataflowError('FENCED','Child intent differs from the original parent')
    _validate_member(value,bounds)
    return key,value


def intent(journal, fence, event, *, action_id, occurrence_id, bounds, authorize):
    with journal.execution_guard(fence) as db:
        authorize(db)
        _migrate(db)
        key = member_key(event.allocation_id,event.boot_id,event.payload['intent_id'])
        original = dict(schema=MEMBER,run_id=event.run_id,attempt=event.attempt,fence=fence,
            action_id=action_id,scope_id=event.scope_id,allocation_id=event.allocation_id,boot_id=event.boot_id,
            intent_id=event.payload['intent_id'],occurrence_id=occurrence_id,work_id=event.work_id,
            assignment_epoch=event.assignment_epoch,plan_revision=event.plan_revision)
        old = _read(db,key,bounds)
        if old is not None:
            if any(old.get(k)!=v for k,v in original.items()):
                raise DataflowError('FENCED','Child intent retry changed its original invocation')
            return dict(intent_id=old['intent_id'])
        coverage = _read(db,coverage_key(event.allocation_id),bounds)
        if (coverage is None or coverage['coverage']!='complete_v3' or coverage['boot_id']!=event.boot_id
                or coverage['action_id']!=action_id):
            raise DataflowError('FENCED','Child startup requires original pre-business coverage')
        origin = _read(db,ORIGIN,bounds)
        if origin is None or origin['schema']!=VERSION:
            raise DataflowError('INCOMPATIBLE_HISTORY','Legacy run has no complete child startup inventory')
        maximum = db.execute("SELECT json_extract(document,'$.limits.max_artifacts') FROM runtime_identity").fetchone()[0]
        if origin['children'] >= maximum:
            raise DataflowError('BUDGET_EXCEEDED','Child lifetime count exceeds the original artifact limit')
        original.update(state='intent',birth=None,birth_digest=None,sender_id=None,request_binding=None,
                        exit_proof=None,binding_occurrence=None,authorized_work_id=None,authorized_assignment_epoch=None,revision=0)
        _write(db,key,original,bounds,allocation=event.allocation_id)
        coverage['total_count']+=1;coverage['revision']+=1;origin['children']+=1
        _write(db,coverage_key(event.allocation_id),coverage,bounds)
        _write(db,ORIGIN,origin,bounds)
        return dict(intent_id=original['intent_id'])


def save_member(db, key, value, bounds):
    coverage = _read(db,coverage_key(value['allocation_id']),bounds)
    if coverage is None or coverage['boot_id']!=value['boot_id']:
        raise DataflowError('FENCED','Child member lost original coverage')
    _validate_member(value,bounds)
    value['revision'] += 1;coverage['revision'] += 1
    _write(db,key,value,bounds,allocation=value['allocation_id'])
    _write(db,coverage_key(value['allocation_id']),coverage,bounds)


def page(journal, fence, *, allocation_id, after=None, limit=32, bounds):
    """Project the original facts into 16's closed, revision-bound inventory."""
    with journal._execution_read(fence) as db:
        return page_in_transaction(db,allocation_id=allocation_id,after=after,limit=limit,bounds=bounds,
                                   check_deadline=journal._check_maintenance_deadline)


def page_in_transaction(db, *, allocation_id, after=None, limit=32, bounds, check_deadline):
    """Borrow the recovery owner's snapshot; never reopen another connection."""
    from demiflow.resources.contracts import validate_child_process_page
    from demiflow.execution.contracts.record_codec import admit_workspace
    if type(bounds) is not Bounds or type(limit) is not int or not 1<=limit<=32:
        raise DataflowError('INVALID_CONTRACT','Child inventory requires original bounds and page limit')
    identifier(allocation_id)
    limit=min(limit,bounds.max_pending_events)
    check_deadline()
    has_column = any(row[1]=='child_allocation_id' for row in db.execute('PRAGMA table_info(runtime_sources)'))
    coverage = _read(db,coverage_key(allocation_id),bounds)
    if coverage is None:
        if has_column and db.execute('SELECT 1 FROM runtime_sources WHERE child_allocation_id=? LIMIT 1',
                                     (allocation_id,)).fetchone():
            raise DataflowError('FENCED','Child members lost their original inventory coverage')
        if after is not None:
            raise DataflowError('FENCED','Child inventory cursor has no original coverage')
        value=dict(schema='demiflow.child_process_page.v1',allocation_id=allocation_id,
            inventory_revision=identity(['legacy-child-inventory',allocation_id]),
            members=[],next_cursor=None,total_count=0,coverage='legacy_unknown')
        return validate_child_process_page(value,allocation_id=allocation_id,limit=limit,bounds=bounds)
    original_run = db.execute("SELECT json_extract(document,'$.run_id') FROM runtime_identity").fetchone()[0]
    if (coverage.get('schema')!=COVERAGE or coverage.get('allocation_id')!=allocation_id
            or coverage.get('run_id')!=original_run
            or coverage.get('coverage') not in ('complete_v3','legacy_unknown') or not has_column
            or type(coverage.get('total_count')) is not int or coverage['total_count']<0
            or type(coverage.get('revision')) is not int or coverage['revision']<0):
        raise DataflowError('FENCED','Child inventory lost its original bounded coverage')
    count = db.execute('SELECT count(*) FROM runtime_sources WHERE child_allocation_id=?',(allocation_id,)).fetchone()[0]
    if count!=coverage['total_count']:
        raise DataflowError('FENCED','Child inventory count is incomplete')
    maximum = db.execute("SELECT json_extract(document,'$.limits.max_artifacts') FROM runtime_identity").fetchone()[0]
    if count>maximum:
        raise DataflowError('BUDGET_EXCEEDED','Child inventory exceeds its original lifetime bound')
    revision=identity(coverage); cursor='';offset=0
    if after is not None:
        from collections.abc import Mapping
        fields={'schema','allocation_id','inventory_revision','offset','total_count','coverage','last_intent_id'}
        if (not isinstance(after,Mapping) or set(after)!=fields
                or after['schema']!='demiflow.child_process_cursor.v1'
                or (after['allocation_id'],after['inventory_revision'],after['total_count'],after['coverage']) !=
                    (allocation_id,revision,count,coverage['coverage'])
                or type(after['offset']) is not int or not 0<after['offset']<count):
            raise DataflowError('FENCED','Child cursor changed allocation or original inventory revision')
        cursor=identifier(after['last_intent_id']);offset=after['offset']
        preceding=db.execute("SELECT count(*),substr(max(json_extract(document,'$.intent_id')),1,129) "
            "FROM runtime_sources WHERE child_allocation_id=? AND json_extract(document,'$.intent_id')<=?",
            (allocation_id,cursor)).fetchone()
        if preceding!=(offset,cursor):
            raise DataflowError('FENCED','Child cursor changed its original position')
    # Old v3 rows can be read without a schema write. Bound SQLite's fallback
    # key sort too; new registrations install the original expression index.
    if not db.execute("SELECT 1 FROM sqlite_master WHERE name='child_process_intent_order'").fetchone():
        admit_workspace(1024*count,bounds)
    order="json_extract(document,'$.intent_id')"
    query = ('SELECT document AS value FROM runtime_sources WHERE child_allocation_id=? AND '+order+'>? '
             'ORDER BY '+order+' LIMIT ?')
    args=(allocation_id,cursor,limit)
    preflight(db,[(query,args)],bounds=bounds,maximum=bounds.max_control_bytes,max_documents=limit)
    rows=db.execute('SELECT action_id,document FROM runtime_sources WHERE child_allocation_id=? AND '+order+'>? '
                    'ORDER BY '+order+' LIMIT ?',args).fetchall()
    members=[]
    for key,raw in rows:
        value=json.loads(raw)
        if (value.get('schema')!=MEMBER or value.get('allocation_id')!=allocation_id
                or value.get('boot_id')!=coverage['boot_id'] or value.get('state') not in ('intent','born','retired')
                or key!=member_key(allocation_id,value['boot_id'],value.get('intent_id'))):
            raise DataflowError('FENCED','Child inventory contains a conflicting original member')
        if any(value.get(name)!=coverage.get(name) for name in ('run_id','attempt','fence','action_id','allocation_id','boot_id')):
            raise DataflowError('FENCED','Child member differs from original coverage owner')
        _validate_member(value,bounds)
        members.append(dict(intent_id=value['intent_id'],occurrence_id=value['occurrence_id'],
            owner={name:value[name] for name in ('run_id','attempt','fence','scope_id','allocation_id','boot_id')},
            birth=value['birth'],exit_proof=value['exit_proof']))
    following=offset+len(members)
    next_cursor=(dict(schema='demiflow.child_process_cursor.v1',allocation_id=allocation_id,
        inventory_revision=revision,offset=following,total_count=count,coverage=coverage['coverage'],
        last_intent_id=members[-1]['intent_id']) if members and following<count else None)
    result=dict(schema='demiflow.child_process_page.v1',allocation_id=allocation_id,inventory_revision=revision,
                members=members,next_cursor=next_cursor,total_count=count,coverage=coverage['coverage'])
    check_deadline()
    return validate_child_process_page(result,allocation_id=allocation_id,after=after,limit=limit,bounds=bounds)

def owner(journal, fence, *, allocation_id, bounds):
    """Original pre-business coverage, falling back to the original sender row."""
    from .resource_fact_ports import resource_fact
    from .request_sender_history import _identity, _coordinates, _sealed_identity, _read as read_sender
    from demiflow.execution.contracts.dataflow_codec import runtime_scope_id
    if type(bounds) is not Bounds:
        raise DataflowError('INVALID_CONTRACT','Child owner projection requires original bounds')
    identifier(allocation_id)
    fields=('run_id','attempt','fence','scope_id','allocation_id','boot_id')
    with journal._execution_read(fence) as db:
        run=db.execute("SELECT json_extract(document,'$.run_id') FROM runtime_identity").fetchone()[0]
        attempt=db.execute('SELECT attempt FROM runtime_owner').fetchone()[0]
        value=_read(db,coverage_key(allocation_id),bounds)
        if value is not None:
            if (value.get('schema')!=COVERAGE or value.get('run_id')!=run
                    or value.get('allocation_id')!=allocation_id
                    or type(value.get('attempt')) is not int or not 1<=value['attempt']<=attempt):
                raise DataflowError('FENCED','Child owner lost its original birth coordinates')
            for key in ('action_id','fence','boot_id'):identifier(value.get(key))
            sealed=_sealed_identity(db,value['action_id'],bounds)
            if (sealed is None or sealed.get('schema') not in ('demiflow.dataflow_seal.v3','demiflow.dataflow_seal.v4')
                    or (sealed.get('run_id'),sealed.get('action_id'))!=(run,value['action_id'])):
                raise DataflowError('FENCED','Child owner lost its original sealed action')
            value['scope_id']=runtime_scope_id(sealed['plan_id'],value['attempt'])
            return MappingProxyType({key:value[key] for key in fields})
        # Old v2 runs may lack child markers but retain an immutable authenticated
        # request sender in 08's original allocation. Borrow its bounded port;
        # no resource-table interpretation or current-attempt subtraction here.
        after=''
        while True:
            journal._check_maintenance_deadline()
            page=resource_fact('request_sender_facts_page',db,after=after,limit=1,bounds=bounds)
            if not page['available'] or not page['items']:
                return None
            item,=page['items']
            cursor=item['allocation_id']
            if cursor<=after or page['next_after']!=cursor:
                raise DataflowError('FENCED','Sender owner page changed its original cursor')
            if cursor>allocation_id:return None
            after=cursor
            if cursor==allocation_id:
                value=read_sender(item['document'],min(4096,bounds.max_control_bytes,bounds.max_state_bytes))
                _identity(value)
                if (value['allocation_id']!=allocation_id or value['run_id']!=run or value['attempt']>attempt
                        or not _coordinates(db,value,exited=True,bounds=bounds)):
                    raise DataflowError('FENCED','Original child sender owner differs from its allocation')
                return MappingProxyType({key:value[key] for key in fields})


def binding_for_sender(journal, fence, binding, *, bounds):
    """Find the exact persisted child for a lost notice, never its parent sender."""
    from demiflow.execution.contracts.request_shares import RequestSenderBinding
    with journal._execution_read(fence) as db:
        if not any(row[1]=='child_allocation_id' for row in db.execute('PRAGMA table_info(runtime_sources)')):
            raise DataflowError('FENCED','Lost child notice has no original inventory')
        query=('SELECT document AS value FROM runtime_sources WHERE child_allocation_id=? '
               "AND json_extract(document,'$.sender_id')=? LIMIT 2")
        args=(binding.holder[0],binding.sender_id)
        preflight(db,[(query,args)],bounds=bounds,maximum=bounds.max_control_bytes,max_documents=1)
        row=db.execute(query,args).fetchone()
        if row is None:
            raise DataflowError('FENCED','Lost notice has no original physical child sender')
        value=json.loads(row[0])
        if value.get('state')!='born' or value.get('request_binding') is None:
            raise DataflowError('FENCED','Lost notice child has no live original binding')
        current=RequestSenderBinding(**value['request_binding'])
        if (current.run_id,current.quota_epoch,current.fence,current.action_id,current.sender_id,current.holder,current.scope_id) != (
                binding.run_id,binding.quota_epoch,binding.fence,binding.action_id,binding.sender_id,binding.holder,binding.scope_id):
            raise DataflowError('FENCED','Lost notice changed original child identity')
        return current


def complete_inventory_count(db, origin, *, bounds, check_deadline, allow_legacy=False):
    """Reconcile all original allocation/member counts in this one snapshot."""
    schemas=(VERSION,'demiflow.request-share-sender-origin.v2') if allow_legacy else (VERSION,)
    if origin.get('schema') not in schemas or not origin.get('complete'):
        return None
    expected=origin.get('children') if origin.get('schema')==VERSION else None
    has_column=any(row[1]=='child_allocation_id' for row in db.execute('PRAGMA table_info(runtime_sources)'))
    physical_count=(db.execute('SELECT count(*) FROM runtime_sources WHERE child_allocation_id IS NOT NULL').fetchone()[0]
                    if has_column else 0)
    if expected is not None and physical_count!=expected:
        return None
    after='';total=0
    while True:
        check_deadline()
        row=db.execute("SELECT action_id FROM runtime_sources WHERE action_id LIKE 'child-process-coverage-%' "
                       'AND action_id>? ORDER BY action_id LIMIT 1',(after,)).fetchone()
        if row is None:
            return total if total==physical_count and (expected is None or total==expected) else None
        after=row[0]
        value=_read(db,after,bounds)
        count=value.get('total_count')
        if (value.get('schema')!=COVERAGE or value.get('run_id')!=origin['run_id']
                or value.get('coverage') not in (('complete_v3','legacy_unknown') if allow_legacy else ('complete_v3',))
                or type(count) is not int or count<0
                or after!=coverage_key(value.get('allocation_id'))):
            return None
        actual=(db.execute('SELECT count(*) FROM runtime_sources WHERE child_allocation_id=?',
                           (value['allocation_id'],)).fetchone()[0] if has_column else 0)
        if actual!=count:
            return None
        total+=count
        if total>physical_count:
            return None


def zero_inventory(db, origin, *, bounds, check_deadline):
    """Only a complete zero can use parent-only exit; others still need 08 proof."""
    return complete_inventory_count(db,origin,bounds=bounds,check_deadline=check_deadline)==0


def zero_allocation(db, value, *, bounds):
    """Match the sender's exact birth to its pre-business complete zero marker."""
    coverage=_read(db,coverage_key(value['allocation_id']),bounds)
    return coverage is not None and coverage.get('coverage')=='complete_v3' and coverage.get('total_count')==0 and all(
        coverage.get(key)==value[key] for key in ('run_id','attempt','fence','action_id','allocation_id','boot_id'))


def _freeze(value):
    if type(value) is dict:
        return MappingProxyType({key:_freeze(item) for key,item in value.items()})
    if type(value) in (list,tuple):
        return tuple(_freeze(item) for item in value)
    return value


def _validate_member(value,bounds):
    from demiflow.execution.contracts.worker_process import decode_child_process_fact,child_process_birth_digest
    from demiflow.execution.contracts.request_shares import RequestSenderBinding,child_request_sender_id
    required={'schema','run_id','attempt','fence','action_id','scope_id','allocation_id','boot_id','intent_id',
        'occurrence_id','work_id','assignment_epoch','plan_revision','state','birth','birth_digest','sender_id',
        'request_binding','exit_proof','binding_occurrence','authorized_work_id','authorized_assignment_epoch','revision'}
    if (set(value)!=required or value['schema']!=MEMBER or value['state'] not in ('intent','born','retired')
            or type(value['revision']) is not int or not 0<=value['revision']<2**63):
        raise DataflowError('CORRUPT_ARTIFACT','Child member has an unknown original shape')
    if value['birth'] is not None:
        birth=decode_child_process_fact(value['birth'],bounds=bounds)
        if (child_process_birth_digest(birth)!=value['birth_digest'] or any(getattr(birth,key)!=value[key]
                for key in ('run_id','attempt','fence','scope_id','allocation_id','boot_id','intent_id'))
                or value['sender_id']!=child_request_sender_id(run_id=value['run_id'],quota_epoch=value['attempt'],
                    scope_id=value['scope_id'],allocation_id=value['allocation_id'],boot_id=value['boot_id'],
                    intent_id=value['intent_id'],birth=birth)):
            raise DataflowError('FENCED','Child member changed its original physical birth')
    elif value['state']=='born' or value['sender_id'] is not None or value['request_binding'] is not None:
        raise DataflowError('FENCED','Unborn intent cannot have a usable sender binding')
    if value['request_binding'] is not None:
        binding=RequestSenderBinding(**value['request_binding'])
        if (binding.run_id,binding.quota_epoch,binding.fence,binding.action_id,binding.sender_id,binding.holder,
                binding.scope_id,binding.work_id,binding.assignment_epoch)!=(value['run_id'],value['attempt'],
                value['fence'],value['action_id'],value['sender_id'],(value['allocation_id'],value['boot_id']),
                value['scope_id'],value['authorized_work_id'],value['authorized_assignment_epoch']):
            raise DataflowError('FENCED','Child binding differs from its original physical member')
    if value['state']=='retired':
        proof=decode_child_process_fact(value['exit_proof'],bounds=bounds)
        if proof.intent_id!=value['intent_id'] or proof.birth_digest!=value['birth_digest']:
            raise DataflowError('FENCED','Child member changed its original terminal proof')
    elif value['exit_proof'] is not None:
        raise DataflowError('FENCED','Nonterminal child cannot claim an exit proof')


def inventory_in_transaction(db, value, *, bounds, check_deadline):
    """Digest canonical public members incrementally in the original snapshot.

    member_digest is SHA256 of the canonical JSON member array, in intent order;
    it is independent of page width. Legacy absence is unknown coverage with an
    empty recorded array, never proof that the physical unit had no children.
    """
    import hashlib
    from dataclasses import replace
    from demiflow.execution.contracts.control_memory import json_memory
    from demiflow.execution.contracts.record_codec import admit_workspace
    from demiflow.execution.contracts.dataflow import thaw_json
    after=None;count=0;revision=None;coverage=None;digest=hashlib.sha256(b'[')
    original=_read(db,coverage_key(value['allocation_id']),bounds)
    if original is not None and any(original.get(key)!=value[key] for key in
            ('run_id','attempt','fence','action_id','allocation_id','boot_id')):
        raise DataflowError('FENCED','Child recovery inventory differs from its original sender')
    retained=8192+json_memory(value,maximum=bounds.max_resident_bytes)+json_memory(original,maximum=bounds.max_resident_bytes)
    admit_workspace(retained+1,bounds)
    page_bounds=replace(bounds,max_resident_bytes=bounds.max_resident_bytes-retained)
    while True:
        page=page_in_transaction(db,allocation_id=value['allocation_id'],after=after,limit=1,
                                 bounds=page_bounds,check_deadline=check_deadline)
        if revision is None:
            revision=page['inventory_revision'];coverage=page['coverage']
        if page['inventory_revision']!=revision or page['coverage']!=coverage:
            raise DataflowError('FENCED','Child recovery inventory changed its original snapshot')
        # Account frozen page, thawed member, canonical encoder and digest
        # workspace before creating any serialization copy. No page survives
        # into the next original read.
        admit_workspace(6*json_memory(page,maximum=page_bounds.max_resident_bytes),page_bounds)
        for member in page['members']:
            if any(member['owner'][key]!=value[key] for key in member['owner']):
                raise DataflowError('FENCED','Child recovery member belongs to another sender scope')
            if count:digest.update(b',')
            digest.update(document(thaw_json(member),maximum=bounds.max_control_bytes))
            count+=1
        after=page['next_cursor']
        if after is None:
            if count!=page['total_count']:
                raise DataflowError('FENCED','Child recovery inventory is incomplete')
            digest.update(b']')
            return dict(inventory_revision=revision,member_count=count,member_digest=digest.hexdigest(),coverage=coverage)
        page=None
        member=None
