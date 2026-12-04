"""Original child transactions/authorization; physical verification is a port double."""
from dataclasses import replace
from types import SimpleNamespace
import json
import pytest
from demiflow.execution.contracts import worker_process as contract
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.journal import child_process_facts as facts
from demiflow.execution.journal import child_process_authority as lifecycle
from test_module_15_request_lifecycle import _service

pytestmark=pytest.mark.skipif(not hasattr(contract,'ChildProcessBirth'),reason='requires original M16 child contract')
ORIGINAL_VERIFY = lifecycle._verify
OCC='c'*64
from demiflow.execution.contracts.dataflow_codec import runtime_scope_id
SCOPE=runtime_scope_id('a'*64,1)

@pytest.fixture
def original(tmp_path,monkeypatch):
    from demiflow.execution.contracts.dataflow import PartitionWork
    service,journal=_service(tmp_path)
    worker=service._leases['a']
    service._worker_occurrences[('a','boot-a')]=frozenset((OCC,))
    work=PartitionWork('demiflow.partition_work.v1','d'*64,'stage','p0',(),())
    service.register_worker(worker,(OCC,),work=work,assignment_epoch=1)
    from demiflow.resources.contracts import ResourceScope
    scope=ResourceScope(SCOPE,'run',{'provider':'test'},'fence',{'cpu_millis':1000,'memory_bytes':1<<20})
    observation=dict(allocation_id='a',phase='RUNNING',observation='FRESH',observed_at_ms=1,
        cleanup='NONE',observation_revision=1,provider_uid='provider',boot_id='boot-a',evidence_ref=None)
    with journal.execution_guard('fence') as db:
        db.execute('CREATE TABLE resource_scopes(scope_id,run_id,document,state)')
        db.execute('CREATE TABLE resource_allocations(allocation_id,scope_id,phase,cleanup,document)')
        db.execute('INSERT INTO resource_scopes VALUES (?,?,?,?)',(SCOPE,'run',json.dumps(scope.to_dict()),'OPEN'))
        db.execute('INSERT INTO resource_allocations VALUES (?,?,?,?,?)',('a',SCOPE,'RUNNING','NONE',json.dumps(observation)))
    journal.bind_source('fence','action-1-dataflow-sealed',dict(schema='demiflow.dataflow_seal.v3',
        run_id='run',action_id='action-1',plan_id='a'*64))
    verifications=[]
    def verify(*args,**kwargs):
        with journal._connection() as db:
            db.execute('BEGIN IMMEDIATE') # Provider IO must never hold a SQL write lock.
        verifications.append(kwargs)
    monkeypatch.setattr(lifecycle,'_verify',verify)
    yield service,journal,work,verifications
    service.close(deadline_ms=1000)


def event(service,work,kind,intent='child-1',epoch=1,**extra):
    from demiflow.execution.contracts.dataflow import WorkerEvent
    from demiflow.execution.contracts.dataflow_codec import worker_rpc_id
    payload=dict(schema='demiflow.child_process_control.v1',operation_id='operation-'+kind,
                 intent_id=intent,**extra)
    operation=worker_rpc_id(run_id='run',action_id='action-1',attempt=1,fence='fence',
        allocation_id='a',boot_id='boot-a',work_id=work.work_id,assignment_epoch=epoch,kind=kind,payload=payload)
    return WorkerEvent('demiflow.dataflow_event.v4',kind,operation,'run',1,'fence','a','boot-a',0,
                      SCOPE,1,None,payload,work.work_id,epoch)


def intent(service,work,name='child-1'):
    return service.child_process_intent(event(service,work,'child_process_intent',name,occurrence_id=OCC),
                                        intent_id=name,occurrence_id=OCC)


def birth_value(name='child-1'):
    return contract.ChildProcessBirth('demiflow.child_process_birth.v1','run',1,'fence',SCOPE,'a',
        'boot-a','provider','host',name,'machine','host-boot','namespace',
        {'pid':1,'start':'1'},{'pid':2,'start':'2'},{'pid':3,'start':'3'},
        {'device':1,'inode':2},'original-evidence')


def born(service,work,name='child-1'):
    birth=birth_value(name)
    raw=contract.encode_child_process_fact(birth,bounds=service._bounds)
    return service.child_process_birth(event(service,work,'child_process_birth',name,birth=raw),
                                        intent_id=name,birth=birth)


def page(service,journal,**kwargs):
    return journal.request_child_process_page('fence',allocation_id='a',bounds=service._bounds,**kwargs)


def test_noquota_intent_birth_exact_retry_and_immutable_paginated_inventory(original):
    service,journal,work,verified=original
    assert page(service,journal)['total_count']==0 and page(service,journal)['coverage']=='complete_v3'
    assert intent(service,work)==intent(service,work)=={'intent_id':'child-1'}
    first=born(service,work); assert born(service,work)==first
    assert first['request_binding'] is None and first['sender_id'] is not None
    part=page(service,journal,limit=1)
    assert part['total_count']==1 and part['members'][0]['birth'] is not None
    with pytest.raises(TypeError):part['members'][0]['state']='intent'
    assert page(service,journal,after=part['next_cursor'])['next_cursor'] is None
    assert len(verified)==2
    with journal._connection() as db:
        assert json.loads(db.execute('SELECT document FROM runtime_sources WHERE action_id=?',(facts.ORIGIN,)).fetchone()[0])['children']==1


def test_inventory_mutation_invalidates_cursor_and_missing_member_rejects(original):
    service,journal,work,_=original
    intent(service,work);intent(service,work,'child-2')
    cursor=page(service,journal,limit=1)['next_cursor']
    intent(service,work,'child-3')
    with pytest.raises(DataflowError,match='revision'):page(service,journal,after=cursor)
    with journal.execution_guard('fence') as db:
        db.execute('DELETE FROM runtime_sources WHERE action_id=?',(facts.member_key('a','boot-a','child-1'),))
    with pytest.raises(DataflowError,match='incomplete'):page(service,journal)


def test_unknown_physical_birth_preserves_intent_and_cannot_change_birth(original,monkeypatch):
    service,journal,work,_=original
    intent(service,work)
    with monkeypatch.context() as patch:
        patch.setattr(lifecycle,'_verify',lambda *a,**k:(_ for _ in ()).throw(DataflowError('UNKNOWN_EFFECT','unreachable')))
        with pytest.raises(DataflowError,match='unreachable'):born(service,work)
    assert page(service,journal)['members'][0]['birth'] is None
    born(service,work)
    changed=replace(birth_value(),unit={'device':1,'inode':3})
    raw=contract.encode_child_process_fact(changed,bounds=service._bounds)
    with pytest.raises(DataflowError,match='changed'):
        service.child_process_birth(event(service,work,'child_process_birth',birth=raw),intent_id='child-1',birth=changed)


def test_pending_birth_can_retire_only_after_actual_subtree_proof(original):
    service,journal,work,verified=original
    intent(service,work)
    proof=contract.ChildExitProof('demiflow.child_process_exit.v1','child-1','tree_exited','original-evidence',1,
        contract.child_process_birth_digest(birth_value()),True,True,True)
    raw=contract.encode_child_process_fact(proof,bounds=service._bounds)
    cleanup=event(service,work,'child_process_retired',exit_proof=raw)
    service.register_worker(service._leases['a'],(OCC,),work=work,assignment_epoch=1,business_enabled=False)
    service.stop_model_admission('cancelled')
    service.child_process_retired(cleanup,intent_id='child-1',exit_proof=proof)
    service.child_process_retired(cleanup,intent_id='child-1',exit_proof=proof)
    with journal._connection() as db:
        _,member=facts.read_member(db,cleanup,'child-1',service._bounds)
    assert member['state']=='retired' and member['birth'] is None and member['sender_id'] is None
    assert len(verified)==1 and verified[0]['birth'] is None
    published=page(service,journal)['members'][0]
    assert published['birth'] is None and published['exit_proof']['kind']=='tree_exited'
    with pytest.raises(DataflowError):born(service,work)


def test_legacy_coverage_cannot_be_upgraded_by_a_late_registration(original):
    service,journal,work,_=original
    with journal.execution_guard('fence') as db:
        db.execute('DELETE FROM runtime_sources WHERE action_id=?',(facts.coverage_key('a'),))
        db.execute('UPDATE runtime_sources SET document=? WHERE action_id=?',(
            json.dumps(dict(schema='demiflow.request-share-sender-origin.v2',run_id='run',owners=0,complete=True)),facts.ORIGIN))
    service.register_worker(service._leases['a'],(OCC,),work=work,assignment_epoch=1)
    assert page(service,journal)['coverage']=='legacy_unknown'
    with pytest.raises(DataflowError):intent(service,work)


def test_total_limit_precedes_birth_and_atomic_failure_keeps_counts(original,monkeypatch):
    service,journal,work,_=original
    with journal.execution_guard('fence') as db:
        db.execute("UPDATE runtime_identity SET document=json_set(document,'$.limits.max_artifacts',1)")
    intent(service,work)
    with pytest.raises(DataflowError,match='lifetime'):intent(service,work,'child-2')
    assert page(service,journal)['total_count']==1
    with pytest.raises(DataflowError):journal.request_child_process_page('fence',allocation_id='a',bounds=None)


def quotas(service,journal,work):
    from test_runtime_v3_request_shares import authority
    service._request_shares=authority()
    service._action.context.record_request_sender_admission=lambda binding,**kw: journal.record_request_sender(
        'fence',binding,bounds=service._bounds,**kw)
    service.bind_worker_request_scope(service._leases['a'],scope_id=SCOPE,plan_revision=0,
        policy_refs={OCC:('request-policy',)},work_id=work.work_id,assignment_epoch=1)
    return service._request_shares


def test_two_child_senders_lost_notice_fences_only_original_child(original):
    from demiflow.execution.contracts.request_shares import RequestSenderBinding,ShareWait
    from test_runtime_v3_request_shares import request
    service,journal,work,_=original
    shares=quotas(service,journal,work)
    intent(service,work);intent(service,work,'child-2')
    one=RequestSenderBinding(**born(service,work)['request_binding'])
    two=RequestSenderBinding(**born(service,work,'child-2')['request_binding'])
    parent=service._worker_request_scopes[one.holder].binding
    assert len({parent.sender_id,one.sender_id,two.sender_id})==3
    grant,=shares.dispatch_authenticated(one,request(shares,one,1))
    assert isinstance(shares.dispatch_authenticated(two,request(shares,two,1)),ShareWait)
    service.fence_request_share_sender(two)
    assert not shares._senders[two.sender_id].active
    assert shares._senders[parent.sender_id].active and shares._senders[one.sender_id].active
    assert shares._senders[one.sender_id].grants[grant.quota_key].concurrency==1


def test_rebind_cannot_transfer_live_grant_and_retry_reinstalls_same_binding(original,monkeypatch):
    from demiflow.execution.contracts.request_shares import RequestSenderBinding
    from test_runtime_v3_request_shares import request,returned
    service,journal,work,_=original
    shares=quotas(service,journal,work);intent(service,work)
    old=RequestSenderBinding(**born(service,work)['request_binding'])
    grant,=shares.dispatch_authenticated(old,request(shares,old,1))
    next_work=replace(work,work_id='e'*64)
    # Model the existing 03 release-work transaction; this test exercises only
    # M15 child rebind, not the independent 09/03 completion proof protocol.
    with journal.execution_guard('fence') as db:
        db.execute("UPDATE runtime_worker_bindings SET document=json_set(document,'$.work_id',?,'$.assignment_epoch',2)",(next_work.work_id,))
    scope=service._worker_request_scopes[old.holder]
    service._worker_request_scopes[old.holder]=replace(scope,binding=replace(scope.binding,work_id=next_work.work_id,assignment_epoch=2))
    rebind_event=event(service,next_work,'bind_child_request_scope',epoch=2,occurrence_id=OCC)
    def rebind():return service.bind_child_request_scope(rebind_event,intent_id='child-1',occurrence_id=OCC)
    with pytest.raises(DataflowError,match='live shares'):rebind()
    returned(shares,old,2,grant,idle=1)
    install=shares.register_sender
    with monkeypatch.context() as patch:
        patch.setattr(shares,'register_sender',lambda value:(_ for _ in ()).throw(OSError('ACK installation failed')))
        with pytest.raises(OSError):rebind()
    receipt=rebind();current=RequestSenderBinding(**receipt['request_binding'])
    assert current.sender_id==old.sender_id and current.assignment_epoch==2
    assert shares._senders[current.sender_id].binding==current
    with pytest.raises(DataflowError):shares.dispatch_authenticated(old,request(shares,old,3))
    assert shares.dispatch_authenticated(current,request(shares,current,3))


def test_resource_sender_same_transaction_and_v3_zero_coverage(original):
    service,journal,work,_=original
    shares=quotas(service,journal,work)
    assert journal.source_binding(facts.ORIGIN)['owners']==1
    with journal.execution_guard('fence') as db:
        db.execute("UPDATE resource_allocations SET phase='TERMINATED',cleanup='CONFIRMED',document="
            "json_set(document,'$.phase','TERMINATED','$.cleanup','CONFIRMED','$.evidence_ref','original-exit')")
    journal.release_execution('fence')
    # The resource recovery predicate consumes the already-established next
    # attempt; the independent RunContext resume CAS is outside this component.
    with journal._transaction() as db:
        db.execute("UPDATE execution_state SET document=json_set(document,'$.attempt',2)")
    journal.claim_execution(journal.recovery_identity(),'next')
    from demiflow.execution.journal.request_sender_history import prior_senders_exited
    # Parent-only cleanup no longer proves whole-unit recovery, even at zero.
    assert not prior_senders_exited(journal,run_id='run',prior_attempt=1,bounds=service._bounds)
    with journal.execution_guard('next') as db:
        db.execute('DELETE FROM runtime_sources WHERE action_id=?',(facts.coverage_key('a'),))
    assert not prior_senders_exited(journal,run_id='run',prior_attempt=1,bounds=service._bounds)


@pytest.mark.parametrize('lost_birth_ack', [False, True])
def test_actual_m08_guardian_birth_ack_and_subtree_exit_use_original_m15(original,tmp_path,monkeypatch,lost_birth_ack):
    """Real 08 provider/evidence and 15 transactions; only transport is direct."""
    import asyncio, os, sys, time
    from contextlib import contextmanager
    from demiflow.execution.contracts.dataflow import WorkerHostRef
    from demiflow.execution.hosts.child_facts import register_provider
    from demiflow.execution.hosts.managed_http_child import _OwnedProcessControl
    from demiflow.resources.local import LocalResourceProvider
    from demiflow.resources.contracts import spec_hash
    from demiflow.resources.process_observation import allocation_unit
    from demiflow.resources.process_unit import ManagedProcessUnit, _save, process_identity
    service,journal,work,_=original
    monkeypatch.setattr(lifecycle,'_verify',ORIGINAL_VERIFY)
    unit=ManagedProcessUnit(tmp_path/'units')
    fd,physical=unit.acquire_unit(SCOPE,'a','b'*64,deadline=time.monotonic()+3)
    identity={**process_identity(os.getpid()),'unit':physical}
    _save(unit.directory(SCOPE,'a')/'process.json',dict(identity=identity))
    with journal.execution_guard('fence') as db:
        db.execute('ALTER TABLE resource_allocations ADD COLUMN spec_hash TEXT')
        # The physical provider consumes the complete original allocation row,
        # not a reconstructed observation. These are the original host columns.
        for name, default in [('spec', "'{}'"), ('effective', "'{}'"), ('deadline_ms', '1'),
                              ('terminal', '0'), ('desired', "'RUNNING'"),
                              ('observation_revision', '1'), ('observed_at_ms', '1')]:
            db.execute('ALTER TABLE resource_allocations ADD COLUMN '+name+' DEFAULT '+default)
        db.execute("UPDATE resource_allocations SET spec_hash=?,document=json_set(document,'$.provider_uid',?)",
                   ('b'*64,'local-'+spec_hash(identity)[:32]))
    host=WorkerHostRef('local',None,('run',1,'fence','a'*64),SimpleNamespace())
    register_provider(host,LocalResourceProvider(None,unit))
    service._worker_host=host
    run=service._action.context
    run.started=time.monotonic();run.deadline=time.time()+30;run.limits={'timeout_s':30}
    assignment=SimpleNamespace(plan_id='a'*64,attempt=1,run_id='run',fence='fence',
                               bounds=service._bounds,lease=service._leases['a'])
    marker=tmp_path/'business-ran'
    class OriginalJournal:
        def child_process_intent(self,*,intent_id,occurrence_id):
            return service.child_process_intent(event(service,work,'child_process_intent',intent_id,occurrence_id=occurrence_id),
                                                intent_id=intent_id,occurrence_id=occurrence_id)
        def child_process_birth(self,*,intent_id,birth):
            assert not marker.exists()
            if lost_birth_ack:
                raise TimeoutError('original durable birth ACK unknown')
            raw=contract.encode_child_process_fact(birth,bounds=service._bounds)
            reply=service.child_process_birth(event(service,work,'child_process_birth',intent_id,birth=raw),
                                               intent_id=intent_id,birth=birth)
            assert page(service,journal)['members'][0]['birth'] is not None
            return reply
        def child_process_retired(self,*,intent_id,exit_proof):
            raw=contract.encode_child_process_fact(exit_proof,bounds=service._bounds)
            return service.child_process_retired(event(service,work,'child_process_retired',intent_id,exit_proof=raw),
                                                 intent_id=intent_id,exit_proof=exit_proof)
    holds=dict(files=0,memory=0)
    @contextmanager
    def files(n):
        holds['files']+=n
        try: yield
        finally: holds['files']-=n
    @contextmanager
    def memory(n,*,owner):
        holds['memory']+=n
        try: yield
        finally: holds['memory']-=n
    async def execute():
        control=_OwnedProcessControl(constants={},occurrence_id=OCC,check=service._check_model_admission,
            assignment=assignment,journal=OriginalJournal(),file_slots=files,control_memory=memory)
        if lost_birth_ack:
            with pytest.raises(TimeoutError,match='birth ACK unknown'):
                await control.spawn_ipc([sys.executable,'-B','-c',
                    'import pathlib; pathlib.Path(__import__(\"sys\").argv[1]).touch()',str(marker)],
                    cwd=str(tmp_path),env=dict(os.environ),shutdown_timeout_s=2,limit=64,deadline=time.monotonic()+5)
            await control.close(None,shutdown_timeout_s=2)
            member=page(service,journal)['members'][0]
            assert member['birth'] is None and member['exit_proof']['kind']=='tree_exited'
            assert not marker.exists() and holds==dict(files=0,memory=0)
            return
        handle=await control.spawn_ipc([sys.executable,'-B','-c',
            'import sys,pathlib; pathlib.Path(sys.argv[1]).touch(); print(sys.stdin.readline().strip(),flush=True)',str(marker)],
            cwd=str(tmp_path),env=dict(os.environ),shutdown_timeout_s=2,limit=64,deadline=time.monotonic()+5)
        try:
            handle.stdin.write(b'original\n')
            await handle.stdin.drain(deadline=time.monotonic()+2)
            assert await handle.stdout.readline(deadline=time.monotonic()+3)==b'original\n'
            assert await handle.wait(deadline=time.monotonic()+3)==0
        finally:
            await control.close(handle,shutdown_timeout_s=2)
        assert marker.exists() and page(service,journal)['members'][0]['exit_proof'] is not None
        assert holds==dict(files=0,memory=0)
    with allocation_unit(fd):
        try: asyncio.run(execute())
        finally: os.close(fd)


def test_nonzero_global_inventory_matches_all_allocation_counts_in_same_snapshot(original):
    service,journal,work,_=original
    intent(service,work);intent(service,work,'child-2')
    with journal.execution_guard('fence') as db:
        origin=json.loads(db.execute('SELECT document FROM runtime_sources WHERE action_id=?',(facts.ORIGIN,)).fetchone()[0])
        assert facts.complete_inventory_count(db,origin,bounds=service._bounds,check_deadline=lambda:None)==2
        assert not facts.zero_inventory(db,origin,bounds=service._bounds,check_deadline=lambda:None)
        db.execute("UPDATE runtime_sources SET document=json_set(document,'$.total_count',1) WHERE action_id=?",
                   (facts.coverage_key('a'),))
        assert facts.complete_inventory_count(db,origin,bounds=service._bounds,check_deadline=lambda:None) is None


def test_m16_closed_pages_are_canonical_complete_and_share_one_revision(original):
    from demiflow.resources.contracts import validate_child_process_page
    service,journal,work,_=original
    for name in ('z-last','a-first','m-middle'):intent(service,work,name)
    after=None;members=[];revision=None
    while True:
        value=page(service,journal,after=after,limit=1)
        assert validate_child_process_page(value,allocation_id='a',after=after,limit=1,bounds=service._bounds)==value
        if revision is None:revision=value['inventory_revision']
        assert value['inventory_revision']==revision
        members.extend(item['intent_id'] for item in value['members'])
        after=value['next_cursor']
        if after is None:break
    assert members==['a-first','m-middle','z-last']
    assert value['members'] and value['total_count']==len(members)
