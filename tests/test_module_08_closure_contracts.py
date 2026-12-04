"""Closure decisions: actual08 ports; boundary doubles are explicitly named."""
from dataclasses import asdict, replace
from types import SimpleNamespace as NS
import time

import pytest

from demiflow.execution.contracts.dataflow import WorkerEvent, thaw_json, WORK_COMPLETION_MEDIA
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.hosts.endpoints import _EndpointBase
from test_runtime_v3_c import make
from test_runtime_v3_x import make_bounds
from test_module_11_whole_inputs import mixed_whole


def prepared_whole(mixed_whole):
    from test_module_11_whole_registration import setup
    store,physical,work,carriers,payload,exchange,host=setup(mixed_whole)
    host._lease.expires_at_ms=int(time.time()*1000)+60000
    host._services.clock_ms=lambda:int(time.time()*1000)
    host._assignment.bounds=store._bounds
    host._assignment.stages=(make('StageSpec',stage_id=work.stage_id,partitions=(work.partition_id,)),)
    host._assignment.source_splits=()
    registration=exchange.bind_whole_inputs(work,receiver=host,assignment_epoch=1,parked_channels=carriers)
    return store,physical,work,exchange,host,registration


def test_real11_registration_through08_to09_validator_unknown_send_retry_and_started(mixed_whole):
    #11 ledger and08 production dispatch are real; mailbox/start notice is a
    #test-only09 transport boundary, not evidence of a full physical bootstrap.
    from demiflow.execution.worker.whole_inputs import validate_registration
    from demiflow.execution.scheduler.control_budget import ControlBudget
    store,physical,work,exchange,host,registration=prepared_whole(mixed_whole)
    budget=ControlBudget(capacity_bytes=1<<20,completion_bytes=128<<10)
    host._control_residency=NS(acquire=lambda n,**kw:budget.acquire(('whole',work.work_id),n))
    original=host.send_business
    def lost(command):
        original(command)
        from demiflow.execution.contracts.whole_registration import freeze_whole_input_registration
        assert validate_registration(command['whole_inputs'],assignment=host._assignment,
            work=work,epoch=1)==freeze_whole_input_registration(registration,bounds=host._assignment.bounds)
        if len(host.sent)==1:raise TimeoutError('original dispatch reply lost')
    host.send_business=lost
    with pytest.raises(TimeoutError):host.assign_work(work,assignment_epoch=1,whole_inputs=registration)
    held=host._work_inputs_hold
    assert held is not None and not held.released and not host._work_started
    with pytest.raises(DataflowError):
        host.request_work_frontier(work.work_id,1,'a'*64)
    host.assign_work(work,assignment_epoch=1,whole_inputs=registration)
    assert host.sent[0]==host.sent[1] and host._work_inputs_hold is held
    assert set(host.sent[0]) >= {'whole_inputs','work'}
    assert len(exchange._inflight)==3
    event=WorkerEvent('demiflow.dataflow_event.v4','work_started',identity('original-start'),
        'run',1,'fence','allocation-c','boot-c',1,'scope',1,None,
        dict(worker_process_id=123,runner_thread_id=456),work.work_id,1)
    with pytest.raises(DataflowError):host.validate_event_identity(replace(event,boot_id='foreign'))
    assert not host._work_started
    host.validate_event_identity(event)
    exchange.activate_whole_inputs(registration,started_event=event)
    host.assign_work(work,assignment_epoch=1,whole_inputs=registration)
    assert len(host.sent)==2 and not held.released
    host.release_work(work.work_id,assignment_epoch=1,completion_ref=make('ArtifactRef',
        media_type=WORK_COMPLETION_MEDIA))
    assert held.released and not any(budget.usage().values())


@pytest.mark.parametrize('field',['work_id','assignment_epoch','boot_id','allocation_id'])
def test_whole_registration_foreign_binding_rejected_before_dispatch(mixed_whole,field):
    from demiflow.execution.contracts.whole_registration import make_whole_input_registration,freeze_whole_input_registration
    _,_,work,_,host,registration=prepared_whole(mixed_whole)
    raw=thaw_json(freeze_whole_input_registration(registration,bounds=host._assignment.bounds))
    raw[field]=2 if field=='assignment_epoch' else 'f'*64
    raw.pop('registration_id')
    other=make_whole_input_registration(raw,bounds=host._assignment.bounds)
    with pytest.raises(DataflowError):host.assign_work(work,assignment_epoch=1,whole_inputs=other)
    assert not host.sent and host._work_binding is None


def test_frontier_public_port_runs_real09_boundary_and_keeps_actual_event_on_retry():
    from test_module_09_work_frontier import fixture
    from test_module_08_host_resources import _stop_endpoint
    from demiflow.execution.worker.work_frontier import receive_work_frontier,publish_frontiers,release_frontiers
    e,r,cmd,actual,reads,events=fixture()
    host=_stop_endpoint(_EndpointBase,cmd['allocation_id'],None)
    host._allocation_id,host._boot_id=cmd['allocation_id'],cmd['boot_id']
    host._lease=NS(expires_at_ms=int(time.time()*1000)+60000)
    host._services.clock_ms=lambda:int(time.time()*1000)
    host._assignment=e.assignment
    host._services.bounds=r.bounds
    host._work_binding=(cmd['work_id'],cmd['assignment_epoch']);host._work_started=True
    host._work_dispatch=(r._work_binding[0],cmd['assignment_epoch'],None)
    sent=[]
    def send(frames,*,batch):
        for command,_ in frames:
            sent.append(command);receive_work_frontier(r,command)
        if len(sent)==1:
            raise TimeoutError('frontier transport reply unknown')
    host._send_business_frames=send
    def notice(kind,*,payload,work_binding):
        return WorkerEvent('demiflow.dataflow_event.v4',kind,identity([kind,len(events)]),
            cmd['run_id'],e.assignment.attempt,e.assignment.fence,cmd['allocation_id'],cmd['boot_id'],
            e.assignment.plan_revision,host._scope_id,e.assignment.attempt,
            None,thaw_json(payload),cmd['work_id'],cmd['assignment_epoch'])
    e._event=notice
    with pytest.raises(TimeoutError):
        host.request_work_frontier(cmd['work_id'],cmd['assignment_epoch'],cmd['request_id'])
    assert host.execution_view().activity_generation==0
    assert host.request_work_frontier(cmd['work_id'],cmd['assignment_epoch'],cmd['request_id']) is None
    assert not events
    assert publish_frontiers(r)
    event=events[0]
    host.validate_event_identity(event)
    actual['through_route']=9
    host.request_work_frontier(cmd['work_id'],cmd['assignment_epoch'],cmd['request_id'])
    assert sent[0]==sent[1] and events[-1] is event and len(reads)==1
    with pytest.raises(DataflowError):host.request_work_frontier(cmd['work_id'],99,cmd['request_id'])
    host._stopping=True
    with pytest.raises(DataflowError):host.request_work_frontier(cmd['work_id'],cmd['assignment_epoch'],cmd['request_id'])
    release_frontiers(r)


@pytest.mark.parametrize('outcome',['success','timeout','unknown-proof','no-credit'])
def test_environment_loader_keeps_original_window_and_deadline(monkeypatch,outcome):
    #06 sealed loader/proof and10 passive environment names are public boundary
    #doubles.08 selection, admission, arguments and finally-release are real.
    from demiflow.execution.hosts.environment import allocation_environment
    from demiflow.execution.seal import plan
    from demiflow.execution.operator_bindings import deployment,dataflow_model_factory
    bounds=make_bounds();stage=make('StageSpec',occurrences=('c'*64,));node=NS(occurrence_id=stage.occurrences[0],
        kernel=object(),program_ref=make('ArtifactRef'))
    assignment=NS(stages=(stage,),sealed=NS(constants_ref=make('ArtifactRef')),
        action_id='action',plan_id='a'*64,plan_revision=1)
    graph=NS(nodes=(node,));physical=NS(plan_id='a'*64,plan_revision=1)
    pin={'programs':{node.occurrence_id:{'original':'pin'}}}
    calls=[];hold=NS(released=False)
    def release():hold.released=True
    hold.release=release
    monkeypatch.setattr(plan,'load_sealed_dataflow',lambda *a,**k:(graph,physical,pin))
    def proof(g,stages,*,constants_ref,bounds):
        assert g is graph and stages is assignment.stages
        return None if outcome=='unknown-proof' else {'loading_bytes':65536}
    monkeypatch.setattr(plan,'program_loading_bound',proof,raising=False)
    monkeypatch.setattr(deployment,'environment_preflight_allowed',lambda kernel:True)
    monkeypatch.setattr(dataflow_model_factory,'native_environment_names',lambda value:())
    deadline=time.monotonic()+5
    def loader(ref,*,expected_pin,store,bounds,loading_bytes,deadline):
        assert ref is node.program_ref and expected_pin is pin['programs'][node.occurrence_id]
        assert not hold.released
        calls.append((loading_bytes,deadline))
        if outcome=='timeout':raise TimeoutError('same original loader deadline')
        return NS(kind='callable',value=object())
    monkeypatch.setattr(plan,'verify_dataflow_program',loader)
    def credit(size):
        assert size==65536
        return None if outcome=='no-credit' else hold
    if outcome=='success':
        assert allocation_environment(assignment,store=object(),bounds=bounds,
            deadline=deadline,control_memory=credit)=={}
    else:
        with pytest.raises((DataflowError,TimeoutError)):
            allocation_environment(assignment,store=object(),bounds=bounds,
                deadline=deadline,control_memory=credit)
    assert calls==([(65536,deadline)] if outcome in ('success','timeout') else [])
    assert hold.released==(outcome in ('success','timeout'))


@pytest.mark.parametrize('fault',['none','short-allocation','deadline','loader-error','wrong-pin'])
def test_training_loader_uses_original_allocation_and_same_deadline(tmp_path,monkeypatch,fault):
    from demiflow.execution.hosts import training_bootstrap
    from demiflow.resources.capacity import allocation_envelope, inherited_envelope
    from test_module_08_host_resources import _envelope
    envelope=_envelope(tmp_path);bounds=make_bounds()
    window=min(envelope['memory_bytes'],bounds.max_resident_bytes)
    deadline=time.monotonic()+5
    launch=dict(loading_bytes=window+(1 if fault=='short-allocation' else 0),
        loading_deadline=time.monotonic()-1 if fault=='deadline' else deadline)
    job=NS(program_ref=make('ArtifactRef'),occurrence_id='c'*64)
    pins={'programs':{job.occurrence_id:{'original':'pin'}}}
    request=NS(semantics={'trainer_digest':'d'*64})
    called=[];code=NS(digest='f'*64 if fault=='wrong-pin' else 'd'*64)
    def loader(ref,*,expected_pin,store,bounds,cache,loading_bytes,deadline):
        assert inherited_envelope()['memory_bytes']==envelope['memory_bytes']
        called.append((ref,expected_pin,loading_bytes,deadline))
        if fault=='loader-error':raise InterruptedError('original cancellation')
        return code
    monkeypatch.setattr(training_bootstrap,'verify_dataflow_program',loader)
    with allocation_envelope(envelope):
        if fault=='none':
            assert training_bootstrap._load_training_program(launch,job,pins,request,
                store=object(),bounds=bounds,cache=tmp_path/'code') is code
        else:
            with pytest.raises((DataflowError,InterruptedError,ValueError)):
                training_bootstrap._load_training_program(launch,job,pins,request,
                    store=object(),bounds=bounds,cache=tmp_path/'code')
        assert inherited_envelope()['memory_bytes']==envelope['memory_bytes']
    assert len(called)==(0 if fault in ('short-allocation','deadline') else 1)
    if called:assert called[0][2:]==(window,deadline)


from test_module_06_unified_decisions import env as loading_env


def test_actual06_loading_proof_and_loader_are_consumed_by08(loading_env,monkeypatch,tmp_path):
    # The sealed-header read and10's eligibility declaration are test seams.
    # Actual06 staging, pure proof, code verification/reconstruction and real08
    # original-account borrowing are exercised; this is not full Ray startup.
    from demiflow.execution.seal import plan as seal
    from demiflow.execution.hosts import environment,training_bootstrap
    from demiflow.execution.operator_bindings import deployment,dataflow_model_factory
    from demiflow.execution.scheduler.control_budget import ControlBudget
    from demiflow.resources.capacity import allocation_envelope
    from test_runtime_v3_d import compile_programs,current_program_bounds
    from test_module_08_host_resources import _envelope
    env=loading_env;bounds=current_program_bounds(env.action)
    graph=seal.stage_dataflow_programs(compile_programs(env.action,bounds=bounds),
        action=env.action,store=env.store,bounds=bounds)
    constants=seal.resolve_execution_constants(graph,action=env.action,store=env.store,bounds=bounds)
    stages=(make('StageSpec',stage_id='original',occurrences=tuple(n.occurrence_id for n in graph.nodes)),)
    proof=seal.program_loading_bound(graph,stages,constants_ref=constants,bounds=bounds)
    assert proof and proof['loading_bytes']>0
    pins={'programs':{}}
    for node in graph.nodes:
        if node.program_ref is not None:
            manifest=seal._read_json(env.store,node.program_ref,max_bytes=bounds.max_control_bytes,
                media_type=seal.PROGRAM_MEDIA)
            pins['programs'][node.occurrence_id]=manifest['code_identity']
    assignment=NS(sealed=NS(constants_ref=constants),action_id=env.action.action_id,
        plan_id='a'*64,plan_revision=1,stages=stages)
    monkeypatch.setattr(seal,'load_sealed_dataflow',lambda *a,**kw:
        (graph,NS(plan_id=assignment.plan_id,plan_revision=1),pins))
    monkeypatch.setattr(deployment,'environment_preflight_allowed',lambda kernel:True)
    monkeypatch.setattr(dataflow_model_factory,'native_environment_names',lambda value:())
    budget=ControlBudget(capacity_bytes=bounds.max_resident_bytes,completion_bytes=128<<10)
    deadline=time.monotonic()+20
    assert environment.allocation_environment(assignment,store=env.store,bounds=bounds,
        deadline=deadline,control_memory=lambda n:budget.acquire(('original-loading',),n))=={}
    assert not any(budget.usage().values())
    node=next(n for n in graph.nodes if n.kind=='transform' and n.program_ref is not None)
    envelope={**_envelope(tmp_path),'memory_bytes':proof['loading_bytes']}
    with allocation_envelope(envelope):
        loaded=training_bootstrap._load_training_program(
            dict(loading_bytes=proof['loading_bytes'],loading_deadline=deadline),
            node,pins,NS(semantics={'trainer_digest':identity(pins['programs'][node.occurrence_id])}),
            store=env.store,bounds=bounds,cache=None)
        assert loaded.kind=='callable'


def test_recovery_short_original_cursor_credit_refuses_before_any_io():
    from demiflow.execution.hosts.execution_recovery import recover_execution_resources
    from demiflow.resources.contracts import ResourceError
    with pytest.raises(ResourceError,match='available control window'):
        recover_execution_resources(NS(),{},'fence',deadline=time.monotonic()+1,max_bytes=4095,
            file_slots=lambda n:pytest.fail('read after original cursor refusal'),
            control_memory=lambda n:pytest.fail('borrow beyond caller available window'))
