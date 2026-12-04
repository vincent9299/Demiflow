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
    from demiflow.execution.contracts.restore_index import encode_restore_index, MEDIA
    service,journal=_service(tmp_path)
    service._action.context.started=time.monotonic()
    service._action.context.deadline=time.time()+30
    service._action.context.limits={**journal.recovery_identity()['limits'],'timeout_s':30}
    lease=service._leases['a']
    service.register_worker(lease,(),business_enabled=False,program_loading=True)
    image={}
    image_ref=ArtifactRef('b'*64,10,'store','b'*64,'application/x-demiflow-recovery-image-v3')
    index=dict(schema='demiflow.participant_restore_index.v1',run_id='run',action_id='action-1',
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
    service,_,lease,args,_=original
    original_bounds=service._bounds
    service._bounds=replace(original_bounds,max_resident_bytes=100000)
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
    service,journal=_service(tmp_path)
    service._action.context.started=time.monotonic()
    service._action.context.deadline=time.time()+30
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


def test_actual_m09_index_client_install_and_m15_io_retirement(original,tmp_path,monkeypatch):
    import threading
    from test_module_15_typed_closures import stored,put
    from demiflow.execution.contracts.restore_index import encode_restore_index,MEDIA
    from demiflow.execution.worker.runtime import WorkerJournalClient
    from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
    from demiflow.execution.worker.frame_workspace import FrameWorkspace
    from demiflow.execution.worker.restore_index import release_restore_index
    service,journal,lease,args,_=original
    with stored(tmp_path/'materials') as (_,store,bounds):
        projected=args['coordinator'].project_restore_index(args['image'],image_ref=args['image_ref'],restore_refs={})
        ref=put(store,encode_restore_index(projected,bounds=bounds),MEDIA)
        binding=service.bind_worker_restore_index(lease,**{**args,'index_ref':ref})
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
        service.retire_worker_restore_index(lease,binding=binding)
        retained=executor._frame_workspace.query()
        assert retained==before-binding['decoded_upper_bytes']
        # Lost installation receipt retries installed metadata without reopening
        # reads, and closing the narrow purpose does not refund resident index.
        assert executor.restore(restore_index=binding)==receipt
        assert executor._frame_workspace.query()==retained and len(reads)==1
        with pytest.raises(DataflowError):client.check_restore_index(binding)
        release_restore_index(executor)
        assert executor._frame_workspace.query()==before
