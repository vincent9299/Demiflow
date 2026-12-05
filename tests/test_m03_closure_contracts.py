"""M03 closure decisions: real driver paths, named public-port doubles only."""
from dataclasses import replace
from types import SimpleNamespace as NS
import time
import pytest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.dataflow import thaw_json


def prepaid_case(kind='execution_share_return'):
    from test_module_07_real_completion_owners import actual_completion_owners
    from demiflow.execution.contracts.dataflow import WorkerEvent
    graph,physical,stage,work,proof,budget,owner,ex,_=actual_completion_owners()
    owner.reserve_completion(work,NS(allocation_id='allocation',boot_id='boot'),
        graph=graph,physical=physical,stage=stage)
    owner.bind_completion(work,owner=('allocation','boot',1))
    # The lane also includes the original independent reply allowance. Occupy
    # that remainder with a real same-budget owner so this remains a strict
    # zero-spare-capacity test even when source completion formats shrink.
    spare=budget.available('completion')
    if spare:
        owner._auxiliary['other-original-completion']=budget.acquire(
            ('other-original-completion',),spare,lane='completion')
    event=WorkerEvent('demiflow.dataflow_event.v4',kind,'a'*64,'run',1,'fence',
        'allocation','boot',physical.plan_revision,'scope',1,None,
        {'occurrence_id':None,'command':{'grant_id':'1','idle_slots':1,'operation_id':'1','quota_epoch':1}},
        work.work_id,1)
    return owner,ex,budget,work,proof,event


def test_confirmed_whole_completion_reuses_original_hold_only_after_every_owner_releases():
    owner,ex,budget,work,proof,event=prepaid_case()
    owner.adopt_completion(work.work_id)
    ref='original-ack-reference'
    from test_runtime_v3_c import make
    ex._pending_completions[work.work_id]=dict(completion=make('WorkCompletion'),ref=ref,
        committed=True,accepted=True,released=True,hold_released=True)
    for field in ('committed','accepted','released','hold_released'):
        ex._pending_completions[work.work_id][field]=False
        assert not owner.retire_confirmed_whole_completion(work.work_id,completion_ref=ref)
        assert budget.usage()['completion']==budget.capacities['completion']
        ex._pending_completions[work.work_id][field]=True
    assert not owner.retire_confirmed_whole_completion(work.work_id,completion_ref='foreign-ack')
    # A real original prepaid return still owns the same reservation even
    # after the natural completion and durable ACK have both arrived.
    assert owner.admit_event(event) and owner.prepare_event(event)
    assert not owner.retire_confirmed_whole_completion(work.work_id,completion_ref=ref)
    assert work.work_id in ex._pending_completions
    owner.finish_event(event)
    assert owner.retire_confirmed_whole_completion(work.work_id,completion_ref=ref)
    assert work.work_id not in ex._pending_completions
    assert budget.available('completion')==proof.peak_bytes
    assert not owner.retire_confirmed_whole_completion(work.work_id,completion_ref=ref)
    owner.close()
    assert not any(budget.usage().values())


@pytest.mark.parametrize('kind',['execution_share_return','request_share_return','request_share_cancel'])
@pytest.mark.parametrize('socket',[False,True])
def test_prepaid_return_uses_real_07_hold_and_real_15_lifetime_without_second_charge(kind,socket):
    from demiflow.execution.journal.dataflow_authority import DriverJournalService
    owner,ex,budget,work,proof,event=prepaid_case(kind)
    assert budget.usage()['completion']==budget.capacities['completion']
    ex._cancelled=True  # Actual cleanup remains admissible after cancellation.
    if socket:
        ingress=owner.acquire(2<<17)
        assert ingress is not None
        owner.accept_decoded_event(event,ingress)
    else:assert owner.admit_event(event)
    assert owner.prepare_event(event)
    service=object.__new__(DriverJournalService)
    service._control_budget=budget;service._control_ingress=owner
    service._bounds=NS(max_pending_events=10);service._request_budget_hold=None
    service._pending_payloads={};service._control_holds={};service._control_failures={}
    service._control_pending_execution=set();service._control_inline_executing=set()
    assert service._reserve_control_locked(event)
    loan=service._control_holds[event.operation_id]
    assert loan.claimed and loan._budget is budget
    assert id(event) not in owner._events
    if socket:assert ingress.released and id(ingress) not in owner._received_values
    assert budget.usage()['completion']==budget.capacities['completion']
    from test_runtime_v3_c import make
    finished=replace(event,kind='work_finished',payload=None,
        payload_ref=make('ArtifactRef',media_type='application/x-demiflow-work-completion-v1'))
    assert not owner.admit_event(finished)
    # Journal submit owns this event now; real driver deliberately does not
    # call finish_event for it. Its receive peak must already be transferred.
    assert not loan.released and budget.usage()['completion']==budget.capacities['completion']
    with pytest.raises(DataflowError,match='Pending completion'):owner.retire_completion(work.work_id)
    with pytest.raises(DataflowError,match='processor still owns'):owner.close()
    assert not loan.grow(proof.peak_bytes)
    service._control_pending_execution.add(event.operation_id)
    service._release_control_locked(event.operation_id)  # Timeout/cancel cannot release an executing handler.
    assert not loan.released
    service._control_pending_execution.clear()
    service._release_control_locked(event.operation_id)
    assert loan.released and budget.usage()['completion']==budget.capacities['completion']
    assert owner.admit_event(finished)
    owner.finish_event(finished)
    owner.retire_completion(work.work_id);owner.close()
    assert not any(budget.usage().values())


def test_prepaid_returns_fence_owner_and_enforce_actual_sibling_coexistence():
    owner,ex,budget,work,proof,event=prepaid_case()
    with pytest.raises(DataflowError,match='original work owner'):
        owner.admit_event(replace(event,boot_id='other',payload=thaw_json(event.payload)))
    assert owner.admit_event(event)
    loan=owner._prepaid_returns[id(event)]
    from demiflow.execution.action_driver.prepaid_return import return_room
    assert loan.grow(return_room(owner,loan.item))
    assert not owner.admit_event(replace(event,operation_id='b'*64,payload=thaw_json(event.payload)))
    owner.discard_event(event)
    assert budget.usage()['completion']==budget.capacities['completion']
    assert owner.admit_event(event)
    owner.discard_event(event);owner.retire_completion(work.work_id);owner.close()
    assert not any(budget.usage().values())


@pytest.mark.parametrize('unknown',[False,True])
def test_frontier_uses_only_original_08_public_port_and_waits_for_poll(unknown):
    from test_m03_followup_contracts import limits_case
    from demiflow.execution.action_driver.work_satisfaction import request_terminal_frontier
    ex,work,endpoint,sent,_,event=limits_case();source=event('a'*64)
    ex._action=NS(action_id='action');ex._limit=1;ex._terminal_frontier_requests={}
    endpoint.worker_identity=(source.allocation_id,source.boot_id)
    calls=[];held=[]
    ex._control_residency=NS(reserve_retained=lambda *a,**kw:held.append(a))
    def request(**kwargs):
        calls.append(kwargs)
        assert not sent and not ex._work_satisfactions
        if unknown and len(calls)==1:raise DataflowError('UNKNOWN_EFFECT','request receipt pending')
    endpoint.request_work_frontier=request
    endpoint.send_business=lambda *a:pytest.fail('03 bypassed formal frontier port')
    if unknown:
        with pytest.raises(DataflowError,match='request receipt pending'):
            request_terminal_frontier(ex,endpoint,work,source.assignment_epoch)
    request_terminal_frontier(ex,endpoint,work,source.assignment_epoch)
    request_terminal_frontier(ex,endpoint,work,source.assignment_epoch)
    assert all(c==calls[0] for c in calls) and len(held)==1
    assert ex._terminal_frontier_requests[work.work_id]['reply'] is None
    assert not ex._work_satisfactions
    with pytest.raises(DataflowError,match='original work or demand'):
        request_terminal_frontier(ex,endpoint,work,source.assignment_epoch+1)


def test_staging_graph_with_loading_facts_is_the_exact_physical_compile_input(monkeypatch):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.hosts import configuration
    class ReachedCompile(Exception):pass
    configuration_value=NS(node_groups={})
    ex=object.__new__(dataflow.DataflowExecution)
    ex._prepared=ex._closed=ex._cancelled=False
    ex._preparation_deadline=time.monotonic()+10
    ex._check_stop=lambda:None
    ex._request=NS(arguments={},kind='take')
    ex._compilation=NS(admit_compiled=None)
    ex._action=NS(action_id='action',compilation_context=lambda:ex._compilation,
        context=NS(execution=configuration_value,journal=NS(source_binding=lambda key:None)))
    ex._bounds=object();ex._services=NS(hosts=());ex._store=object();ex._policy=NS(worker_mode='thread')
    compiled=NS(graph=object(),declarations=())
    staged=NS(program_loads={'original':object()},jobs=(),nodes=())
    ex._compile_execution_controls=lambda:compiled
    ex._bind_source_access=lambda snapshots:None
    monkeypatch.setattr(configuration,'validate_local_read_access',lambda *a:None)
    monkeypatch.setattr(dataflow,'_check_request_transport',lambda *a:None)
    monkeypatch.setattr(dataflow,'stage_dataflow_programs',lambda actual,**kwargs:staged if actual is compiled else pytest.fail('changed compile'))
    monkeypatch.setattr(dataflow,'resolve_execution_constants',lambda graph,**kwargs:None if graph is staged else pytest.fail('changed staged graph'))
    def compile(graph,*args,**kwargs):
        assert graph is staged and kwargs['execution'] is configuration_value
        assert graph.program_loads is staged.program_loads
        raise ReachedCompile
    monkeypatch.setattr(dataflow,'compile_physical_dataflow',compile)
    with pytest.raises(ReachedCompile):ex.prepare()


def test_fit_preserves_original_host_budget_owner_and_absolute_deadline(monkeypatch):
    from demiflow.execution.action_driver import fit
    from demiflow.execution.hosts import training_host
    owner=object.__new__(fit.FitDependencies);calls=[]
    owner.deadline=time.monotonic()+10;owner.check_stop=lambda:None
    owner.action=object();owner.sealed=object();owner.scheduler=object()
    job=NS(occurrence_id='a'*64,configuration=dict(train_schema={},monitor_schemas={},parent=None,
        semantics={'budget':{}},retrain_id=None))
    owner.pins={job.occurrence_id:'pin'}
    original_resources=object()
    owner.services=NS(job_resources=original_resources,policy=NS(control_timeout_ms=123))
    owner.deployment=NS(project_id='project',binding=NS(hosting='EngineManaged'),provider=None)
    monkeypatch.setattr(fit,'FitRequest',lambda *args,**kwargs:object())
    monkeypatch.setattr(fit,'FitRuntime',lambda *args:args[-1])
    def host(**kwargs):
        assert kwargs['deadline']==owner.deadline and kwargs['job_resources'] is original_resources
        assert kwargs['sealed'] is owner.sealed and kwargs['scheduler'] is owner.scheduler
        calls.append(kwargs);return object()
    monkeypatch.setattr(training_host,'ManagedFitHost',host)
    owner._control(job,(),None)
    owner.deadline=time.monotonic()-1
    with pytest.raises(DataflowError,match='original action deadline'):owner._control(job,(),None)
    assert len(calls)==1


@pytest.mark.parametrize('unknown_retain',[False,True])
def test_v3_minimal_origin_stays_opaque_through_real_driver_restore_and_retirement(monkeypatch,unknown_retain):
    """Q13-01: 13 projection/16 v3 codecs/14 closure are public-port doubles.

    Actual 03 writes the v4 work carrier, retains the same index, registers
    loading, observes original installed binding and retires the 15 purpose.
    It never reads the opaque minimal-origin ref as an old RecoveryImage.
    """
    import json
    from demiflow.execution.action_driver import restore_index
    from demiflow.execution.contracts import restore_index as codec
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.execution.contracts.dataflow_codec import artifact_reference_fields
    from test_runtime_v3_action_driver_m03 import _restore_index_case
    ex,work,calls=_restore_index_case()
    old=restore_index.prepare(ex);state=ex._restore_indexes[ex._restore_image.commit_id]
    members=state['members'];template=thaw_json(state['index'])
    origin=replace(state['image_ref'],digest='e'*64,key='minimal-origin',
        media_type='application/x-demiflow-recovery-member-origin-v1')
    restore_index.release_unused(ex,physical_closed=True)
    member=dict(members[0],phase='parked',origin_commit_id='f'*64,origin_image_ref=origin)
    monkeypatch.setattr(type(ex._checkpoint),'recovery_members',lambda self,image,**kwargs:(member,))
    reads=ex._store.read
    def read(ref,**kwargs):
        assert ref!=origin, '03 must not interpret a bare member-origin proof'
        return reads(ref,**kwargs)
    ex._store.read=read
    def project(image,*,image_ref,restore_refs):
        assert image is ex._restore_image and set(restore_refs)=={work.work_id}
        assert restore_refs[work.work_id].media_type=='application/x-demiflow-cut-contribution-v4'
        result=dict(template,schema='demiflow.participant_restore_index.v3',
            image_ref=artifact_reference_fields(image_ref))
        result['members']=[dict(template['members'][0],phase='parked',origin_commit_id='f'*64,
            origin_image_ref=artifact_reference_fields(origin),
            restore_ref=artifact_reference_fields(restore_refs[work.work_id]))]
        return result
    monkeypatch.setattr(type(ex._checkpoint),'project_restore_index',lambda self,image,**kwargs:project(image,**kwargs))
    def encode(index,*,bounds):
        assert index['schema']=='demiflow.participant_restore_index.v3'
        assert index['members'][0]['origin_image_ref']['media_type']==origin.media_type
        assert index['image_ref']['media_type']=='application/x-demiflow-recovery-image-v3'
        return json.dumps(index).encode()
    def binding(index,*,index_ref,bounds):
        assert index_ref.media_type=='application/x-demiflow-participant-restore-index-v3'
        return dict(thaw_json(old),schema='demiflow.participant_restore_binding.v3',
            index_ref=artifact_reference_fields(index_ref),
            encoded_bytes=index_ref.size_bytes)
    monkeypatch.setattr(codec,'MEDIA','application/x-demiflow-participant-restore-index-v3')
    monkeypatch.setattr(codec,'encode_restore_index',encode)
    monkeypatch.setattr(codec,'restore_index_binding',binding)
    retained=[]
    def retain(ref,*,owner):
        retained.append((ref,owner))
        if unknown_retain and len(retained)==1:raise DataflowError('UNKNOWN_EFFECT','closure receipt missing')
        return NS(present=True,charged_bytes=0)
    ex._store.retain_closure=retain
    if unknown_retain:
        with pytest.raises(DataflowError,match='closure receipt missing'):restore_index.prepare(ex)
    actual=restore_index.prepare(ex)
    assert all(item==retained[0] for item in retained)
    state=ex._restore_indexes[ex._restore_image.commit_id]
    assert state['members'][0]['origin_image_ref'] is origin
    lease=NS(allocation_id='allocation',boot_id='boot')
    retired=[]
    ex._services=NS(journal_service=NS(
        bind_worker_restore_index=lambda *args,**kwargs:actual,
        retire_worker_restore_index=lambda *args,**kwargs:retired.append(kwargs['binding'])))
    restore_index.bind_loading(ex,lease,actual)
    assert not retired
    assert restore_index.retire_loading(ex,lease,actual)
    assert retired==[actual] and not restore_index.retire_loading(ex,lease,actual)
    restore_index.release_unused(ex,physical_closed=True)
    assert not ex._restore_indexes


def test_actual_03_to_08_frontier_port_keeps_real_work_identity(monkeypatch):
    """Real 03/08/16; substitute only the endpoint's physical send transport."""
    from test_m03_followup_contracts import limits_case
    from demiflow.execution.action_driver.work_satisfaction import request_terminal_frontier
    from demiflow.execution.hosts.endpoints import LocalHostEndpoint
    ex,work,_,_,_,event=limits_case();source=event('a'*64)
    ex._action=NS(action_id='action');ex._limit=1;ex._terminal_frontier_requests={}
    endpoint=object.__new__(LocalHostEndpoint)
    endpoint._activated=endpoint._work_started=True
    endpoint._cleanup_completed=endpoint._closed_flag=endpoint._stopping=False
    endpoint._work_binding=(work.work_id,source.assignment_epoch)
    endpoint._allocation_id=source.allocation_id;endpoint._boot_id=source.boot_id
    endpoint._lease=NS(expires_at_ms=10)
    endpoint._services=NS(bounds=ex._bounds,clock_ms=lambda:1)
    endpoint._assignment=NS(run_id='run')
    sent=[];endpoint.send_business=sent.append
    request_terminal_frontier(ex,endpoint,work,source.assignment_epoch)
    request_terminal_frontier(ex,endpoint,work,source.assignment_epoch)
    assert sent[0]==sent[1]
    assert sent[0]['work_id']==work.work_id and sent[0]['assignment_epoch']==source.assignment_epoch
    assert ex._terminal_frontier_requests[work.work_id]['reply'] is None
    endpoint._work_started=False
    with pytest.raises(DataflowError,match='original work_started'):
        endpoint.request_work_frontier(work.work_id,source.assignment_epoch,sent[0]['request_id'])
    request_terminal_frontier(ex,endpoint,work,source.assignment_epoch)
    assert len(sent)==2
    endpoint._work_started=True
    request_terminal_frontier(ex,endpoint,work,source.assignment_epoch)
    assert sent==[sent[0]]*3
