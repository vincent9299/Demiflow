"""Physical restore reads cannot inherit general work/state authorization."""
from dataclasses import asdict, replace
import hashlib
import time
from types import SimpleNamespace as NS
import pytest
from demiflow.execution.contracts.dataflow import ArtifactRef, WorkerEvent, PartitionWork, thaw_json
from demiflow.execution.contracts.dataflow_codec import worker_rpc_id, runtime_scope_id
from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_module_15_request_lifecycle import _service


@pytest.fixture
def original(tmp_path):
    from demiflow.execution.contracts.restore_index import encode_restore_index, MEDIA, SCHEMA
    service,journal=_service(tmp_path)
    service._action.context.started=time.monotonic()
    service._action.context.deadline=time.time()+30
    service._action.context.check_stop=lambda: None  # Component context; no run lifecycle is exercised here.
    service._action.context.limits={**journal.recovery_identity()['limits'],'timeout_s':30}
    lease=service._leases['a']
    service.register_worker(lease,(),business_enabled=False,program_loading=True)
    image={}
    image_ref=ArtifactRef('b'*64,10,'store','b'*64,'application/x-demiflow-recovery-image-v3')
    index=dict(schema=SCHEMA,run_id='run',action_id='action-1',
        plan_id='c'*64,plan_revision=0,commit_id='d'*64,image_ref=asdict(image_ref),members=[])
    raw=encode_restore_index(index,bounds=service._bounds)
    ref=ArtifactRef(hashlib.sha256(raw).hexdigest(),len(raw),'store',hashlib.sha256(raw).hexdigest(),MEDIA)
    journal.bind_source('fence','action-1-dataflow-sealed',dict(schema='demiflow.dataflow_seal.v3',
        run_id='run',action_id='action-1',plan_id='c'*64))
    with journal.execution_guard('fence') as db:
        db.execute('INSERT INTO runtime_commits(commit_id,action_id,sequence,status,intent,prepared) VALUES (?,?,?,?,?,?)',
                   ('d'*64,'action-1',1,'acked','{}','{}'))
    calls=[]
    def project(value,*,image_ref,restore_refs):
        assert value is image and restore_refs=={}
        with journal._connection() as db:db.execute('BEGIN IMMEDIATE')
        calls.append(image_ref)
        return index
    arguments=dict(coordinator=NS(project_restore_index=project),image=image,image_ref=image_ref,
                   restore_refs={},index_ref=ref)
    yield service,journal,lease,arguments,calls
    service.close(deadline_ms=1000)


def event(service,binding,**changes):
    payload=dict(purpose='restore_index',restore_index=thaw_json(binding))
    operation=worker_rpc_id(run_id='run',action_id='action-1',attempt=1,fence='fence',allocation_id='a',
        boot_id='boot-a',work_id=None,assignment_epoch=None,kind='check_grant',payload=payload)
    value=WorkerEvent('demiflow.dataflow_event.v3','check_grant',operation,'run',1,'fence','a','boot-a',0,
        runtime_scope_id(binding['plan_id'],1),1,None,payload)
    return replace(value,**{**changes,'payload':thaw_json(value.payload)})


def add_parked_member(index,version):
    """Test-only 13 projection: 16 codec remains real, refs confer no read."""
    index['schema']='demiflow.participant_restore_index.'+version
    index['members']=[dict(participant_id='parked',work_id='e'*64,stage_id='stage',partition_id='p0',
        work_digest='f'*64,restore_ref=asdict(ArtifactRef('1'*64,10,'store','1'*64,
            'application/x-demiflow-cut-contribution-v4')),phase='parked',origin_commit_id='2'*64,
        origin_image_ref=asdict(ArtifactRef('3'*64,10,'store','3'*64,
            'application/x-demiflow-recovery-member-origin-v1' if version=='v3'
            else 'application/x-demiflow-recovery-image-v3')),prior_assignment_epoch=2)]


@pytest.mark.parametrize('version',('v1','v2','v3'))
def test_versioned_binding_media_and_exact_purpose_keep_original_ack(original,version):
    from demiflow.execution.contracts.restore_index import encode_restore_index
    service,journal,lease,args,_=original
    index=args['coordinator'].project_restore_index(args['image'],image_ref=args['image_ref'],restore_refs={})
    add_parked_member(index,version)
    if version=='v1':
        for key in ('phase','origin_commit_id','origin_image_ref','prior_assignment_epoch'):
            index['members'][0].pop(key)
    raw=encode_restore_index(index,bounds=service._bounds)
    ref=ArtifactRef(hashlib.sha256(raw).hexdigest(),len(raw),'store',hashlib.sha256(raw).hexdigest(),
        'application/x-demiflow-participant-restore-index-'+version)
    binding=service.bind_worker_restore_index(lease,**{**args,'index_ref':ref})
    assert binding['schema']=='demiflow.participant_restore_binding.'+version
    assert service.dispatch(event(service,binding)).status=='ok'
    # Merely possessing an origin or business ref cannot reuse index authority.
    changed=thaw_json(binding);changed['index_ref']=index['members'][0]['restore_ref']
    assert service.dispatch(event(service,changed)).status=='error'
    if version=='v3':
        changed=thaw_json(binding);changed['index_ref']=index['members'][0]['origin_image_ref']
        assert service.dispatch(event(service,changed)).status=='error'
        with pytest.raises(DataflowError):
            service.bind_worker_restore_index(lease,**{**args,'index_ref':replace(ref,
                media_type='application/x-demiflow-participant-restore-index-v2')})
    with journal._connection() as db:
        assert db.execute('SELECT commit_id,status FROM runtime_commits').fetchall()==[('d'*64,'acked')]
    service.retire_worker_restore_index(lease,binding=binding)
    assert service.dispatch(event(service,binding)).error_code=='FENCED'


def test_index_read_exact_retry_activation_and_permanent_retirement(original):
    service,journal,lease,args,calls=original
    binding=service.bind_worker_restore_index(lease,**args)
    before=service._worker_binding('a')
    assert service.bind_worker_restore_index(lease,**args)==binding
    assert service._worker_binding('a')==before and len(calls)==2
    assert service.dispatch(event(service,binding)).status=='ok'
    work=PartitionWork('demiflow.partition_work.v1','e'*64,'stage','p0',(),())
    service.register_worker(lease,(),work=work,assignment_epoch=1)
    assert service.dispatch(event(service,binding)).error_code=='FENCED'
    service.register_worker(lease,(),work=work,assignment_epoch=1,business_enabled=False)
    with pytest.raises(DataflowError):service.bind_worker_restore_index(lease,**args)
    # Even before business work, closing loading is irreversible for this birth.


@pytest.mark.parametrize('change',[{'boot_id':'foreign'},{'scope_id':'foreign'}, {'plan_revision':1},
    {'controller_epoch':0},{'operation_id':'f'*64},{'attempt':2},{'fence':'foreign'}])
def test_index_read_rejects_foreign_physical_identity(original,change):
    service,_,lease,args,_=original
    binding=service.bind_worker_restore_index(lease,**args)
    with pytest.raises(DataflowError):
        value=event(service,binding,**change)
        from demiflow.execution.journal.dataflow_authority import _lease_matches
        _lease_matches(service._action,value)
        service._authorize_worker_rpc(value,thaw_json(value.payload))


def test_changed_body_generation_or_any_business_ref_cannot_use_index_purpose(original):
    service,journal,lease,args,_=original
    with pytest.raises(DataflowError,match='13 projection'):
        service.bind_worker_restore_index(lease,**{**args,'index_ref':replace(args['index_ref'],digest='f'*64)})
    assert 'restore_index' not in service._worker_binding('a')
    binding=service.bind_worker_restore_index(lease,**args)
    altered=thaw_json(binding);altered['index_ref']['key']='other'
    assert service.dispatch(event(service,altered)).error_code=='FENCED'
    with journal.execution_guard('fence') as db:
        db.execute("UPDATE runtime_commits SET status='prepared'")
    assert service.dispatch(event(service,binding)).error_code=='FENCED'


def test_closed_loading_does_not_reopen(original):
    service,_,lease,args,_=original
    binding=service.bind_worker_restore_index(lease,**args)
    service.register_worker(lease,(),business_enabled=False)
    with pytest.raises(DataflowError,match='cannot reopen'):
        service.register_worker(lease,(),business_enabled=False,program_loading=True)
    assert service.dispatch(event(service,binding)).error_code=='FENCED'


def test_index_binding_budget_rejects_without_publishing_partial_authority(original):
    from demiflow.execution.contracts.restore_index import restore_index_format_bound
    service,_,lease,args,_=original
    original_bounds=service._bounds
    index=args['coordinator'].project_restore_index(args['image'],image_ref=args['image_ref'],restore_refs={})
    required=restore_index_format_bound(index,bounds=original_bounds)['load_peak_bytes']
    #16's revised copy lifecycle reduced the bound. Test one byte below its
    # actual proof instead of assuming an obsolete fixed 100000-byte floor.
    service._bounds=replace(original_bounds,max_resident_bytes=min(100000,required-1))
    try:
        with pytest.raises(DataflowError,match='BUDGET_EXCEEDED'):
            service.bind_worker_restore_index(lease,**args)
    finally:service._bounds=original_bounds
    assert 'restore_index' not in service._worker_binding('a')


def test_actual_m13_projection_to_m15_authorized_index(tmp_path):
    """Real 13 proof/16 codec/15 SQL; provider fixture supplies immutable carriers."""
    from demiflow.execution.contracts.dataflow import CutContribution, RecoveryImage
    from demiflow.execution.contracts.dataflow_codec import encode_wire
    from demiflow.execution.contracts.restore_index import encode_restore_index, decode_restore_index, MEDIA
    from demiflow.execution.contracts.recovery_contract import identity
    from test_module_13_work_residency import setup
    from test_module_13_input_gap_contracts import bare, FakeStore
    physical,_,cut,previous,_,_,work=setup();store=FakeStore()
    contribution=CutContribution(cut.cut_id,cut.participants[0],'boot',(),{},{},(),(),{},False,
        schema='demiflow.dataflow_cut_contribution.v4',work_id=work.work_id,allocation_id='allocation',assignment_epoch=2)
    image=RecoveryImage(identity('commit2'),cut,(*previous.contributions,contribution),{},(),
        schema='demiflow.dataflow_recovery_image.v5',completed_work=dict(previous.completed_work),
        resume_work_ids=(work.work_id,),material_roots=previous.material_roots,evidence_refs=(),chunk_frontiers={})
    coordinator,_=bare(physical,store);coordinator._last_image=image
    coordinator._last_image_origin=('run',1,'fence')
    service,journal=_service(tmp_path)
    service._action.context.started=time.monotonic()
    service._action.context.deadline=time.time()+30
    service._action.context.check_stop=lambda: None
    service._action.context.limits={**journal.recovery_identity()['limits'],'timeout_s':30}
    # Use the coordinator's actual current action with the original journal.
    coordinator._action=service._action
    service._bounds=physical.bounds
    lease=service._leases['a']
    service.register_worker(lease,(),business_enabled=False,program_loading=True)
    def save(value,kind,media):
        raw=encode_wire(value,type_name=kind,bounds=physical.bounds)
        return store.put(iter((raw,)),max_bytes=len(raw),media_type=media)
    try:
        image_ref=save(image,'RecoveryImage','application/x-demiflow-recovery-image-v3')
        state=save(contribution,'CutContribution','application/x-demiflow-cut-contribution-v4')
        index=coordinator.project_restore_index(image,image_ref=image_ref,restore_refs={work.work_id:state})
        raw=encode_restore_index(index,bounds=physical.bounds)
        ref=store.put(iter((raw,)),max_bytes=len(raw),media_type=MEDIA)
        journal.bind_source('fence','action-1-dataflow-sealed',dict(schema='demiflow.dataflow_seal.v3',
            run_id='run',action_id='action-1',plan_id=physical.plan_id))
        with journal.execution_guard('fence') as db:
            db.execute('INSERT INTO runtime_commits(commit_id,action_id,sequence,status,intent,prepared) VALUES (?,?,?,?,?,?)',
                (image.commit_id,'action-1',1,'acked','{}','{}'))
        binding=service.bind_worker_restore_index(lease,coordinator=coordinator,image=image,image_ref=image_ref,
            restore_refs={work.work_id:state},index_ref=ref)
        command=event(service,binding,plan_revision=physical.plan_revision)
        assert service.dispatch(command).status=='ok'
        decoded=decode_restore_index(b''.join(store.read(ref,max_bytes=ref.size_bytes)),binding=binding,bounds=physical.bounds)
        assert decoded['members'][0]['work_id']==work.work_id
        assert decoded['members'][0]['restore_ref']==asdict(state)
        assert decoded['schema']=='demiflow.participant_restore_index.v3'
        assert decoded['members'][0]['phase']=='resume'
        assert decoded['members'][0]['origin_image_ref']==asdict(image_ref)
        assert decoded['members'][0]['prior_assignment_epoch']==2
    finally:service.close(deadline_ms=1000)


def test_expired_original_deadline_cannot_publish_or_reuse_loading_authority(original):
    service,_,lease,args,calls=original
    binding=service.bind_worker_restore_index(lease,**args)
    count=len(calls)
    service._action.context.deadline=time.time()-1
    with pytest.raises(DataflowError,match='DEADLINE_EXCEEDED'):
        service.bind_worker_restore_index(lease,**args)
    assert len(calls)==count
    assert service.dispatch(event(service,binding)).error_code=='DEADLINE_EXCEEDED'


def test_long_valid_index_key_keeps_original_worker_row_small(original):
    service,_,lease,args,_=original
    args={**args,'index_ref':replace(args['index_ref'],key='index/'+'字'*1000)}
    binding=service.bind_worker_restore_index(lease,**args)
    value=service._worker_binding(lease.allocation_id)
    assert type(value['restore_index']) is str and len(value['restore_index'])==64
    assert service.dispatch(event(service,binding)).status=='ok'


def test_index_io_retirement_retry_and_reauthenticated_replacement(original):
    service,journal,lease,args,calls=original
    binding=service.bind_worker_restore_index(lease,**args)
    replacement={**args,'index_ref':replace(args['index_ref'],key='original-replacement')}
    with pytest.raises(DataflowError,match='IO must retire'):
        service.bind_worker_restore_index(lease,**replacement)
    assert service.dispatch(event(service,binding)).status=='ok'
    service.retire_worker_restore_index(lease,binding=binding)
    closed=service._worker_binding('a')
    service.retire_worker_restore_index(lease,binding=binding)
    assert service._worker_binding('a')==closed
    # Retrying the original authenticated delivery cannot restart its IO purpose.
    assert service.bind_worker_restore_index(lease,**args)==binding
    service.register_worker(lease,(),business_enabled=False,program_loading=True)
    assert service.dispatch(event(service,binding)).error_code=='FENCED'
    before=len(calls)
    changed=service.bind_worker_restore_index(lease,**replacement)
    assert len(calls)==before+1 and changed!=binding
    assert service.dispatch(event(service,changed)).status=='ok'
    assert service.dispatch(event(service,binding)).error_code=='FENCED'
    with pytest.raises(DataflowError,match='original authenticated binding'):
        service.retire_worker_restore_index(lease,binding=binding)
    assert not service._worker_binding('a')['restore_index_closed']
    # Cleanup still closes the exact purpose after deadline/cancellation.
    service._action.context.deadline=time.time()-1
    service.stop_model_admission('cancelled')
    service.retire_worker_restore_index(lease,binding=changed)
    assert service._worker_binding('a')['restore_index_closed']


def test_index_pending_authorization_keeps_original_purpose(original):
    service,_,lease,args,_=original
    binding=service.bind_worker_restore_index(lease,**args)
    original=event(service,binding)
    service._pending_payloads[original.operation_id]=original
    try:
        with pytest.raises(DataflowError,match='RPC has not retired'):
            service.retire_worker_restore_index(lease,binding=binding)
        assert not service._worker_binding('a')['restore_index_closed']
    finally:service._pending_payloads.pop(original.operation_id)
    service.retire_worker_restore_index(lease,binding=binding)


@pytest.mark.parametrize('version',('v2','v3'))
def test_actual_m09_index_client_install_and_m15_io_retirement(original,tmp_path,monkeypatch,version):
    import threading
    from test_module_15_typed_closures import stored,put
    from demiflow.execution.contracts.restore_index import encode_restore_index
    from demiflow.execution.worker.runtime import WorkerJournalClient
    from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
    from demiflow.execution.worker.frame_workspace import FrameWorkspace
    from demiflow.execution.worker.restore_index import release_restore_index
    service,journal,lease,args,_=original
    with stored(tmp_path/'materials') as (_,store,bounds):
        projected=args['coordinator'].project_restore_index(args['image'],image_ref=args['image_ref'],restore_refs={})
        add_parked_member(projected,version)
        ref=put(store,encode_restore_index(projected,bounds=bounds),
            'application/x-demiflow-participant-restore-index-'+version)
        from demiflow.execution.contracts.restore_index import restore_index_binding
        from demiflow.execution.action_driver import restore_index as driver_index
        binding=restore_index_binding(projected,index_ref=ref,bounds=bounds)
        driver=NS(_restore_indexes={binding['commit_id']:dict(binding=binding,held=True,loading=set(),
            image=args['image'],image_ref=args['image_ref'],refs={},index_ref=ref)},
            _checkpoint=args['coordinator'],_services=NS(journal_service=service),
            _control_residency=NS(reserve_retained=lambda *a,**kw:None))
        driver_index.bind_loading(driver,lease,binding)
        calls=[]
        class Channel:
            def request(self,event,*,deadline_ms):
                calls.append(event)
                return service.dispatch_reply(event)
        client=WorkerJournalClient(transport=Channel(),lease=lease,bounds=bounds,action_id='action-1')
        client._grant_doc=dict(run_id='run',attempt=1,fence='fence',scope_id=runtime_scope_id('c'*64,1),controller_epoch=1,plan_revision=0)
        assignment=NS(run_id='run',action_id='action-1',plan_id='c'*64,plan_revision=0,restore_index=binding,bounds=bounds)
        client._grant_assignment=assignment
        executor=object.__new__(DataflowWorkerExecutor)
        executor.assignment=assignment
        executor._instance_services=NS(store=store,bounds=bounds,journal=client,check_stop=lambda:None)
        executor._control_lock=threading.RLock();executor._work_binding=None;executor._state='loaded'
        executor._frame_workspace=FrameWorkspace(bounds.max_resident_bytes,lambda _:None)
        before=executor._frame_workspace.query();reads=[];read_into=store.read_into
        def exact_read(actual,destination):
            assert actual==ref and len(calls)==1
            assert not service._worker_binding('a')['restore_index_closed']
            reads.append(actual);read_into(actual,destination)
        monkeypatch.setattr(store,'read_into',exact_read)
        receipt=executor.restore(restore_index=binding)
        assert receipt==(ref.digest,) and len(reads)==len(calls)==1
        assert binding['schema']=='demiflow.participant_restore_binding.'+version
        assert driver_index.retire_loading(driver,lease,binding)
        assert not driver_index.retire_loading(driver,lease,binding)
        retained=executor._frame_workspace.query()
        assert retained==before-binding['decoded_upper_bytes']
        # Lost installation receipt retries installed metadata without reopening
        # reads, and closing the narrow purpose does not refund resident index.
        assert executor.restore(restore_index=binding)==receipt
        assert executor._frame_workspace.query()==retained and len(reads)==1
        with pytest.raises(DataflowError):client.check_restore_index(binding)
        release_restore_index(executor)
        assert executor._frame_workspace.query()==before


@pytest.mark.parametrize('plan_provider',('component','native_seal'))
def test_parked_contract_through_driver_install_and_retire(tmp_path,monkeypatch,plan_provider):
    """Q13-01 / M09-PHYSICAL-RESTORE-INDEX v3 recovery_members contract double.

    Native ACK identities and all 15/14/03/09 operations are real. The public
    13 member provider injects authenticated images. The component supplies
    original plan identity in component mode. Native mode retains the original
    06 seal integration assertion, independently of component success. Neither
    mode substitutes for full native-state recovery or physical startup.
    """
    import json
    import threading
    from demiflow.execution.checkpoint.commit import CommitCoordinator
    from demiflow.execution.contracts.dataflow import CutContribution, CutRequest, RecoveryImage
    from demiflow.execution.contracts.dataflow_codec import encode_wire, compute_participant_id, compute_whole_work_id
    from demiflow.execution.contracts.recovery_contract import identity, SourcePosition
    from demiflow.execution.contracts.control_memory import owned_control_memory
    from demiflow.execution.contracts.record_codec import admit_workspace
    from demiflow.execution.action_driver import restore_index as driver_index
    from demiflow.execution.worker.runtime import WorkerJournalClient
    from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
    from demiflow.execution.worker.frame_workspace import FrameWorkspace
    from demiflow.execution.worker.restore_index import release_restore_index, require_indexed_work
    from demiflow.execution.storage.gc import material_closure_members
    from test_module_13_native_fixture import _bound_worker
    from test_runtime_v3_d import make_graph,make_physical
    from test_module_13_input_gap_contracts import bare
    with _bound_worker(tmp_path) as (store,service,lease,work,_,_):
        action=service._action;run=action.context
        if plan_provider=='native_seal':
            from test_checkpoint_capture_registration import _coordinator
            owner=_coordinator(store,service,work,partitions=(work.partition_id,'partition-2'))
        else:
            graph=make_graph(action.action_id,kinds=('terminal',))
            physical=make_physical(action.action_id,graph,store,plan_revision=0,
                partitions=(work.partition_id,'partition-2'),bounds=service._bounds)
            physical=replace(physical,stages=(replace(physical.stages[0],stage_id=work.stage_id),))
            from demiflow.execution.contracts.dataflow_codec import compute_physical_digest
            physical=replace(physical,plan_id=compute_physical_digest(physical))
            owner,_=bare(physical,store);owner._action=action;owner._fence=run.fence
            run.journal.bind_source(run.fence,action.action_id+'-dataflow-sealed',
                dict(schema='demiflow.dataflow_seal.v4',run_id=run.ref.run_id,
                    action_id=action.action_id,plan_id=physical.plan_id))
        physical=owner._physical;bounds=physical.bounds
        owner._last_image_origin=(run.ref.run_id,run.attempt,run.fence)
        native=CommitCoordinator(action)
        projected=[]
        def members(self,value,*,bounds,deadline):
            assert self is owner and value is owner._last_image and deadline>time.monotonic()
            return tuple(projected)
        monkeypatch.setattr(type(owner),'recovery_members',members)  # Test-only public seam.
        def ack(sequence,active,inherited=(),roots=()):
            participant=compute_participant_id(active.stage_id,active.partition_id)
            cut=CutRequest(identity(['original-cut',sequence]),sequence,physical.plan_revision,1,(participant,),False,
                schema='demiflow.dataflow_cut_request.v4',work_specs={active.work_id:active},
                work_assignments={active.work_id:(lease.allocation_id,lease.boot_id,sequence)},
                chunk_frontiers={},handoff_completions={})
            contribution=CutContribution(cut.cut_id,participant,lease.boot_id,(),{},{},(),(),{},False,
                schema='demiflow.dataflow_cut_contribution.v4',work_id=active.work_id,
                allocation_id=lease.allocation_id,assignment_epoch=sequence)
            image=RecoveryImage(identity([run.ref.run_id,action.action_id,sequence]),cut,(*inherited,contribution),{},(),
                schema='demiflow.dataflow_recovery_image.v5',completed_work={},resume_work_ids=(active.work_id,),
                material_roots=roots,evidence_refs=(),chunk_frontiers={})
            assert native.commit(sequence,outputs={},position=SourcePosition('original',sequence),
                states={'contract-fixture':{'sequence':sequence}})['status']=='acked'
            owner._last_image=image
            raw=encode_wire(image,type_name='RecoveryImage',bounds=bounds)
            image_ref=store.put(iter((raw,)),max_bytes=len(raw),media_type='application/x-demiflow-recovery-image-v3')
            from types import MappingProxyType
            projected[:]=[MappingProxyType(dict(m,phase='parked')) for m in projected]
            projected.append(MappingProxyType(dict(work=active,participant_id=participant,phase='resume',
                origin_commit_id=image.commit_id,origin_image_ref=image_ref,assignment_epoch=sequence,
                contribution=contribution)))
            projected.sort(key=lambda m:(m['participant_id'],m['work'].work_id))
            return image,contribution
        first,old=ack(1,work)
        old_member,=owner.recovery_members(first,bounds=bounds,deadline=time.monotonic()+20)
        from demiflow.execution.contracts.recovery_member_origin import encode_recovery_member_origin, MEDIA as ORIGIN_MEDIA
        from types import MappingProxyType
        old_image=old_member['origin_image_ref']
        # Only the public 13 member provider is a double: supply the newly
        # frozen minimal-origin contract, never reinterpret a legacy image ref.
        origin=dict(schema='demiflow.recovery_member_origin.v1',run_id=run.ref.run_id,
            action_id=action.action_id,plan_id=physical.plan_id,plan_revision=physical.plan_revision,
            origin_commit_id=first.commit_id,origin_sequence=1,origin_cut_id=first.cut.cut_id,
            origin_image_digest=old_image.digest,participant_id=old_member['participant_id'],
            work=work,assignment_epoch=1,contribution=old)
        origin_raw=encode_recovery_member_origin(origin,bounds=bounds)
        origin_ref=store.put(iter((origin_raw,)),max_bytes=len(origin_raw),media_type=ORIGIN_MEDIA)
        old_member=MappingProxyType(dict(old_member,origin_image_ref=origin_ref))
        projected[:]=[old_member]
        current_work=replace(work,partition_id='partition-2',
            work_id=compute_whole_work_id(action.action_id,physical.plan_revision,work.stage_id,'partition-2'))
        image,_=ack(2,current_work,(old,),(old_member['origin_image_ref'],))
        def retained(value,copies=1):
            admit_workspace(copies*owned_control_memory(value,maximum=bounds.max_resident_bytes),bounds)
        def restore_ref(actual,stage,*,refresh,recovery_member):
            assert actual is recovery_member['work'] and stage.stage_id==actual.stage_id and refresh
            raw=encode_wire(recovery_member['contribution'],type_name='CutContribution',bounds=bounds)
            return store.put(iter((raw,)),max_bytes=len(raw),media_type='application/x-demiflow-cut-contribution-v4')
        driver=NS(_restore_image=image,_restore_indexes={},_bounds=bounds,_physical=physical,_checkpoint=owner,
            _store=store,_action=action,_attempt=lambda:run.attempt,_prepare_work_restore=restore_ref,
            _control_residency=NS(reserve_retained=retained, finish_control_step=lambda: None),
            _services=NS(journal_service=service),_endpoints={})
        binding=driver_index.prepare(driver)
        assert binding['schema']=='demiflow.participant_restore_binding.v3'
        state=driver._restore_indexes[image.commit_id]
        assert {m['phase'] for m in state['index']['members']}=={'parked','resume'}
        roots=set(material_closure_members(run,bounds,(state['index_ref'],)))
        assert {state['index_ref'],state['image_ref'],old_member['origin_image_ref'],*state['refs'].values()} <= roots
        assert old_image not in roots
        loading=replace(lease,allocation_id='loading-instance',boot_id='loading-boot')
        service.register_worker(loading,(),business_enabled=False,program_loading=True)
        driver_index.bind_loading(driver,loading,binding)
        calls=[]
        class Channel:
            def request(self,event,*,deadline_ms):
                calls.append(event)
                return service.dispatch_reply(event)
        client=WorkerJournalClient(transport=Channel(),lease=loading,bounds=bounds,action_id=action.action_id)
        client._grant_doc=dict(run_id=run.ref.run_id,attempt=run.attempt,fence=run.fence,
            scope_id=runtime_scope_id(physical.plan_id,run.attempt),controller_epoch=run.attempt,
            plan_revision=physical.plan_revision)
        assignment=NS(run_id=run.ref.run_id,action_id=action.action_id,plan_id=physical.plan_id,
            plan_revision=physical.plan_revision,restore_index=binding,bounds=bounds)
        client._grant_assignment=assignment
        class IndexOnly:
            def read_into(self,ref,destination):
                assert ref==state['index_ref'] and calls[-1].kind=='check_grant'
                store.read_into(ref,destination)
        executor=object.__new__(DataflowWorkerExecutor)
        executor.assignment=assignment;executor._instance_services=NS(store=IndexOnly(),bounds=bounds,journal=client,check_stop=lambda:None)
        executor._control_lock=threading.RLock();executor._work_binding=None;executor._state='loaded'
        executor._frame_workspace=FrameWorkspace(bounds.max_resident_bytes,lambda _:None)
        assert executor.restore(restore_index=binding)==(state['index_ref'].digest,)
        assert driver_index.retire_loading(driver,loading,binding)
        assert service._worker_binding(loading.allocation_id)['restore_index_closed']
        with pytest.raises(DataflowError):client.check_restore_index(binding)
        require_indexed_work(executor,work,state['refs'][work.work_id])
        require_indexed_work(executor,current_work,state['refs'][current_work.work_id])
        # A live physical endpoint still owns the full original material set.
        driver._endpoints={'loading':NS(execution_view=lambda:NS(assignment=assignment))}
        driver_index.release_unused(driver)
        assert image.commit_id in driver._restore_indexes
        assert run.journal.artifact_owners(old_member['origin_image_ref'],limit=8)[0]
        before=executor._frame_workspace.query()
        release_restore_index(executor)
        assert executor._frame_workspace.query()==before+binding['decoded_upper_bytes']
        driver_index.release_unused(driver,physical_closed=True)
        assert driver._restore_indexes=={}
