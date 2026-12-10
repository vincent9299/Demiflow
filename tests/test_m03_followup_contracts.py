"""M03 followup callers against current 11/16 contracts and original owners."""
from dataclasses import replace
from types import SimpleNamespace as NS
import time

import pytest

from demiflow.execution.action_driver.dataflow import _physical_slots_cover
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.dataflow import thaw_json


@pytest.mark.parametrize('slots,parts,expected', [
    ([{'a','b'}], {'a','b'}, False),
    ([{'a','b'},{'a'}], {'a','b'}, True),
    ([{'a'},{'a'}], {'a','b'}, False),
    ([{'a','b'},{'b','c'},{'a'}], {'a','b','c'}, True)])
def test_composition_cannot_double_spend_one_original_physical_slot(slots,parts,expected):
    assert _physical_slots_cover(slots,parts) is expected


def test_assignment_carries_all_and_only_selected_composition_stages(monkeypatch):
    from test_runtime_v3_action_driver_m03 import _whole_driver,_whole_stage
    from demiflow.execution.action_driver import dataflow
    first,second,outside=(_whole_stage(name,1,1) for name in ('first','second','outside'))
    stages=(first,second,outside);ex=_whole_driver(stages)
    ex._control_residency.finish_control_step=lambda:None
    ex._graph.nodes=tuple(NS(occurrence_id=stage.occurrences[0],kernel=NS(configuration={})) for stage in stages)
    ex._physical.plan_id='original-plan'
    selected={'stage_ids':('first','second')}
    ex._scheduler=NS(composition_for=lambda lease:selected)
    ex._action.context=NS(ref=NS(run_id='run'),attempt=1,fence='fence')
    ex._services=NS(journal_service=NS(request_bindings=lambda refs:{}),
        diagnostics=(),diagnostic_buffer_bytes=0,exchange_shared_min_bytes=4096)
    ex._phase_capture_cohort=();ex._fit=ex._sealed=ex._native_limits=ex._bounds=None
    monkeypatch.setattr(dataflow,'WorkerAssignment',lambda **kw:NS(**kw))
    lease=NS(partition_ids=first.partitions+second.partitions)
    assignment=ex._assignment(lease,first)
    assert assignment.stages==(first,second) and assignment.lease is lease
    with pytest.raises(DataflowError,match='selected composition'):ex._assignment(lease,outside)
    selected['stage_ids']=('first','missing')
    with pytest.raises(DataflowError,match='sealed stages'):ex._assignment(lease,first)


@pytest.mark.parametrize('states,closed', [([],False),(['acked'],True),
    (['acked','aborted'],True),(['acked','prepared'],False),(['acked','preparing'],False)])
def test_confirmed_read_prefilter_keeps_pending_publication_on_original_execute_path(states,closed):
    from demiflow.execution.action_driver.confirmed import _closed_history
    from test_runtime_v3_c import bounds
    b=bounds();deadline=time.monotonic()+1;calls=[]
    def page(fence,action,*,after_sequence,bounds,deadline):
        assert fence=='fence' and action=='action' and bounds is b
        assert deadline>time.monotonic()
        calls.append(after_sequence)
        return (dict(status=states[after_sequence],sequence=after_sequence+1)
            if after_sequence<len(states) else None)
    action=NS(replaying=True,action_id='action',context=NS(fence='fence',
        journal=NS(native_recovery_commit_page=page)))
    assert _closed_history(action,b,deadline) is closed
    assert calls and calls[0]==0


def limits_case():
    from test_d14_boundary_proof import fixture
    from demiflow.execution.contracts.work_satisfaction import make_work_satisfaction_report
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.execution.exchange.deliveries import DeliveryExchange
    b,store,graph,physical,cut,works,boundaries=fixture()
    work=works['c'];input_node=graph.edges[0].consumer
    limits=('a'*64,'b'*64);terminal='d'*64
    branches=tuple(NS(edge_id='branch'+str(i),producer=input_node,consumer=n,input_port='main')
        for i,n in enumerate((*limits,terminal)))
    nodes=tuple(NS(occurrence_id=n,kernel=NS(kind='LimitOp',configuration={'limit':1})) for n in limits)
    nodes+= (NS(occurrence_id=terminal,kernel=NS(kind='take',configuration={'arguments':{'limit':1}})),)
    stage=NS(stage_id=work.stage_id,partitions=(work.partition_id,),occurrences=(input_node,*limits,terminal))
    assignment=NS(action_id='action',plan_id=physical.plan_id,plan_revision=1,
        stages=(stage,),inputs=physical.exchanges)
    physical=replace(physical,policy=replace(physical.policy,store_id=store.store_id))
    exchange=DeliveryExchange(bounds=b,physical=physical,store=store)
    owner=cut.work_assignments[work.work_id]
    sent=[]
    endpoint=NS(execution_view=lambda:NS(assignment=assignment),send_business=sent.append,flush_business=lambda:None)
    def request_frontier(*,work_id,assignment_epoch,request_id):
        from demiflow.execution.contracts.work_satisfaction import request_work_frontier
        sent.append(request_work_frontier(run_id='run',allocation_id=owner[0],boot_id=owner[1],
            work_id=work_id,assignment_epoch=assignment_epoch,request_id=request_id,bounds=b))
    endpoint.request_work_frontier=request_frontier
    ex=NS(_cancelled=False,_publication_stopping=False,_state='running',_bounds=b,
        _physical=NS(plan_id=physical.plan_id,plan_revision=1,stages=(stage,),exchanges=physical.exchanges),
        _graph=NS(nodes=nodes,edges=(*graph.edges,*branches),sources=(),terminals=(terminal,)),
        _phase_work_assignments={work.work_id:owner},_work_satisfactions={},_exchange=exchange,
        _started_works={work.work_id},_terminal_frontier_requests={},_pending_completions={},
        _control_residency=NS(reserve_retained=lambda *a,**kw:None),_run_id=lambda:'run',
        _by_partition={},_idle=set())
    frontier={k:thaw_json(boundaries[work.work_id][k]) for k in ('inputs','pending_inputs')}
    def event(occurrence):
        report=make_work_satisfaction_report(dict(schema='demiflow.work_satisfaction_report.v2',
            action_id='action',plan_id=physical.plan_id,plan_revision=1,work_id=work.work_id,
            assignment_epoch=owner[2],kind='local_limit',occurrence_id=occurrence,limit=1,accepted_rows=1,
            satisfied_ports=[dict(occurrence_id=occurrence,input_port='main')],boundary_frontier=frontier),bounds=b)
        return NS(run_id='run',payload=report,work_id=work.work_id,allocation_id=owner[0],boot_id=owner[1],assignment_epoch=owner[2])
    return ex,work,endpoint,sent,limits,event


def test_two_limits_keep_original_external_input_open_for_live_sibling():
    from demiflow.execution.action_driver.work_satisfaction import accept_limit
    ex,work,endpoint,sent,limits,event=limits_case()
    first,second=event(limits[0]),event(limits[1])
    accept_limit(ex,first,endpoint,work)
    accept_limit(ex,second,endpoint,work)
    accept_limit(ex,first,endpoint,work)
    assert len(ex._work_satisfactions[work.work_id])==2
    assert sent[0]==sent[2]
    assert all(not value['satisfaction']['affected_inputs'] for value in sent)
    assert {p['occurrence_id'] for value in ex._work_satisfactions[work.work_id].values()
        for p in value['satisfied_ports']}==set(limits)
    assert not ex._exchange.consumers_satisfied(ex._physical.exchanges[0].edge_id,(work.partition_id,))


@pytest.mark.parametrize('live_sibling',[False,True])
def test_fused_source_two_limits_preserve_source_demand_until_last_branch(live_sibling):
    from demiflow.execution.action_driver.work_satisfaction import accept_limit
    from demiflow.execution.contracts.work_satisfaction import make_work_satisfaction_report
    from demiflow.execution.contracts.local_boundary import checkpoint_input_id
    from demiflow.execution.contracts.dataflow import thaw_json
    ex,work,endpoint,sent,limits,event=limits_case()
    source=ex._graph.edges[0].consumer
    ex._graph.edges=ex._graph.edges[1:] if live_sibling else ex._graph.edges[1:-1]
    # Each Limit still feeds a real terminal demand; removing that path would
    # describe dead graph leaves, not a second live consumer of the source.
    terminal=ex._graph.terminals[0]
    ex._graph.edges+=tuple(NS(edge_id='output-'+str(i),producer=limit,consumer=terminal,
        input_port='left' if i==0 else 'right') for i,limit in enumerate(limits))
    ex._graph.sources=(source,)
    work=replace(work,source_split_ids=('e'*64,))
    stream=dict(kind='source',source_id=source,split_id='e'*64,source_version='f'*64)
    port=dict(occurrence_id=source,input_port=None)
    entry=dict(input_id=checkpoint_input_id(work.work_id,port,stream),port=port,stream=stream,
        coverage=dict(kind='source',through=1,complete=[]),state_ids=[],
        cursor=dict(split_id='e'*64,offset={'index':1},next_sequence=1,end_of_input=False,
            lease_ref=None,pending_refs=[]))
    for occurrence in limits:
        original=event(occurrence)
        report=thaw_json(original.payload)
        report['boundary_frontier']=dict(inputs=[entry],pending_inputs=[])
        original.payload=make_work_satisfaction_report(report,bounds=ex._bounds)
        accept_limit(ex,original,endpoint,work)
    assert not sent[0]['satisfaction']['affected_inputs']
    ports=sent[1]['satisfaction']['affected_inputs']
    assert (tuple(ports)==() if live_sibling else tuple(ports)==(port,))


def test_multiple_limit_completion_requires_exact_original_authorization_set(monkeypatch):
    from demiflow.execution.action_driver.work_satisfaction import accept_limit,validate_completion
    from demiflow.execution.contracts import work_satisfaction
    ex,work,endpoint,sent,limits,event=limits_case()
    for occurrence in limits:accept_limit(ex,event(occurrence),endpoint,work)
    values=tuple(value for _,value in sorted(ex._work_satisfactions[work.work_id].items()))
    completion=NS(schema='demiflow.work_completion.v4',completion_reason='source_exhausted',
        action_id='action',plan_id=ex._physical.plan_id,plan_revision=1,work_id=work.work_id,
        assignment_epoch=values[0]['assignment_epoch'],work_satisfactions=values)
    # The closed-field proof now fits the unchanged original 1 MiB fixture.
    # Exercise the real validator, including its independent budget refusal.
    validate_completion(ex,completion)
    original_bounds=ex._bounds
    ex._bounds=replace(original_bounds,max_resident_bytes=1)
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        validate_completion(ex,completion)
    ex._bounds=original_bounds
    validate_completion(ex,completion)
    completion.work_satisfactions=values[:1]
    with pytest.raises(DataflowError,match='authorization set'):validate_completion(ex,completion)


def test_driver_retained_bound_is_pure_complete_or_explicitly_unknown(monkeypatch):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.action_driver.control_residency import driver_control_retained_bound
    from test_d14_boundary_proof import fixture
    b,_,graph,physical,_,_,_=fixture()
    monkeypatch.setattr(dataflow,'DataflowExecution',lambda *a,**kw:pytest.fail('pure query constructed driver'))
    result=driver_control_retained_bound(graph,physical,bounds=b)
    assert result is None or type(result) is int and 0<=result<2**63
    assert driver_control_retained_bound(graph,physical,bounds=b)==result


@pytest.mark.parametrize('limits,batch,block',[(None,None,None),({},0,None),
    ({'batch_rows':128},64,32),({'batch_rows':16},64,32)])
def test_compile_inputs_preserves_original_aggregate_batch_ceiling(limits,batch,block):
    from demiflow.execution.compiler_support.dataflow_compile_inputs import compile_inputs
    from demiflow.execution.contracts.dataflow import ActionExecutionInputs
    from demiflow.planning.dataflow_policy import DEFAULT_LIMITS
    execution=ActionExecutionInputs(limits=limits,batch_rows=batch,block_size=block)
    inputs=compile_inputs(NS(execution=execution))
    cap=(limits or {}).get('batch_rows',DEFAULT_LIMITS['batch_rows'])
    assert inputs.aggregate_batch_rows==min(cap,batch or cap,block or cap)
    assert inputs.defaults.batch_rows==batch and inputs.defaults.block_size==block


def test_chunk_dispatch_consumes_formal_completion_proof_before_io(monkeypatch):
    """09 chunk_completion_bound is the frozen public port, a test-only provider here."""
    from test_runtime_v3_action_driver_m03 import _memory_retirement_case,_metric_driver
    from demiflow.execution.worker import checkpoint_budget
    from demiflow.execution.contracts.control_memory import CompletionFormatBound
    original,_,_,append=_memory_retirement_case()
    work,item=append(0)
    ex,budget=_metric_driver(None,original._bounds)
    stage=next(s for s in original._physical.stages if s.stage_id==work.stage_id)
    owner=original._phase_work_assignments[work.work_id]
    lease=NS(allocation_id=owner[0],boot_id=owner[1]);calls=[]
    proof=CompletionFormatBound(1024,2048,8192,8192)
    def query(graph,physical,*,stage):
        assert graph is ex._graph and physical is original._physical and stage.stage_id==work.stage_id
        calls.append(work.work_id);return proof
    monkeypatch.setattr(checkpoint_budget,'chunk_completion_bound',query,raising=False)
    control=ex._control_residency
    control.reserve_completion(work,lease,graph=ex._graph,physical=original._physical,stage=stage)
    control.bind_completion(work,owner=owner)
    control.check_completion(work,owner=owner,encoded_bytes=1024)
    assert calls==[work.work_id] and budget.usage()['completion']==8192
    with pytest.raises(DataflowError,match='BUDGET_EXCEEDED'):
        control.check_completion(work,owner=owner,encoded_bytes=1025)
    control.retire_completion(work.work_id);control.close()
    assert not sum(budget.usage().values())


def test_completion_pressure_leaves_epoch_and_send_uncreated(monkeypatch):
    from test_runtime_v3_action_driver_m03 import _completion_reservation_case
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    ex,budget,work,owner,lease,inputs=_completion_reservation_case(monkeypatch)
    ex._graph,ex._physical=inputs['graph'],inputs['physical']
    ex._endpoints={lease.allocation_id:object()}
    ex._services=NS(journal_service=object())
    def pending(*a,**kw):
        raise DataflowError('CAPACITY_PENDING','original completion still owns its lane')
    monkeypatch.setattr(ex._control_residency,'reserve_completion',pending)
    assert DataflowExecution._dispatch_work(ex,lease,inputs['stage'],work) is False
    assert not ex._phase_work_assignments and not ex._work_restore_refs
    ex._control_residency.close()
    assert not sum(budget.usage().values())


@pytest.mark.parametrize('cached',[False,True])
def test_parked_member_dispatch_uses_authenticated_old_ack_work(cached):
    from demiflow.execution.action_driver.restore_index import member_work
    from test_d14_boundary_proof import fixture
    b,_,_,_,_,works,_=fixture()
    original=works['c']; candidate=replace(original,input_refs=())
    image=NS(commit_id='current-ack');calls=[]
    members=(dict(work=original,phase='parked',origin_commit_id='old-ack'),)
    def query(value,*,bounds,deadline):
        assert value is image and bounds is b and deadline>time.monotonic()
        calls.append('13');return members
    ex=NS(_restore_image=image,_restore_indexes={},_bounds=b,
        _checkpoint=NS(recovery_members=query),
        _control_residency=NS(reserve_retained=lambda *a,**kw:calls.append('hold')))
    if cached:ex._restore_indexes[image.commit_id]=dict(image=image,members=members)
    assert member_work(ex,candidate) is original
    assert calls==([] if cached else ['13','hold'])
    with pytest.raises(DataflowError,match='sealed coordinates'):
        member_work(ex,replace(candidate,source_split_ids=('foreign-split',)))
    ex._restore_indexes[image.commit_id]=dict(image=NS(commit_id=image.commit_id),members=members)
    with pytest.raises(DataflowError,match='generation'):member_work(ex,candidate)


def test_chunk_restore_uses_parked_member_missing_from_current_cut():
    from test_runtime_v3_action_driver_m03 import _memory_retirement_case
    from demiflow.execution.action_driver.chunk_domains import _restore_domains
    ex,state,_,append=_memory_retirement_case()
    original,_=append(0);domain=original.chunk.domain_id
    state.update(stages=('stage-p',original.stage_id),ready={},active={},completed={},retained={})
    frontier=NS(source_cursors=(original.chunk.start_cursor,),next_split_ordinal=0,next_chunk_ordinal=0,
        released_position=(0,0),head_output_rows=0,finished=False,ready_work=(),completed=(),
        retained_deliveries=(),building_chunks=())
    image=NS(chunk_frontiers={domain:frontier},cut=NS(work_specs={},handoff_completions={}))
    ex._restore_image=image
    seen=[]
    def members(value,*,bounds,deadline):
        assert value is image and bounds is ex._bounds and deadline>time.monotonic()
        seen.append(value);return (dict(work=original,phase='parked',origin_commit_id='prior-ack'),)
    ex._checkpoint=NS(confirmed_chunk_completions=lambda value:{},recovery_members=members)
    _restore_domains(ex,image)
    assert seen==[image] and state['ready'][(0,0)]['work'] is original
    assert state['next_source']==(0,1)


def test_action_take_uses_original_worker_frontier_and_rejects_changed_retry():
    from demiflow.execution.action_driver.work_satisfaction import request_terminal_frontier,accept_terminal_frontier
    from demiflow.execution.contracts.work_satisfaction import work_frontier_payload
    from demiflow.execution.contracts.dataflow import thaw_json
    ex,work,endpoint,sent,_,event=limits_case()
    original=event('a'*64)
    ex._action=NS(action_id='action');ex._limit=ex._terminal_seen=1;ex._stopping=True
    ex._terminal_frontier_requests={};ex._works={work.work_id:work}
    ex._endpoints={original.allocation_id:endpoint}
    endpoint.worker_identity=(original.allocation_id,original.boot_id)
    request_terminal_frontier(ex,endpoint,work,original.assignment_epoch)
    request=sent[-1]
    payload=work_frontier_payload(request_id=request['request_id'],
        boundary_frontier=original.payload['boundary_frontier'],work_id=work.work_id,bounds=ex._bounds)
    reply=NS(**{k:getattr(original,k) for k in ('work_id','allocation_id','boot_id','assignment_epoch')},payload=payload)
    value=accept_terminal_frontier(ex,reply,endpoint)
    assert value['boundary_frontier']==original.payload['boundary_frontier']
    assert value['kind']=='action_take' and value['accepted_rows']==1
    assert value['affected_inputs']
    assert accept_terminal_frontier(ex,reply,endpoint)==value
    bad=NS(**vars(reply));bad.boot_id='foreign'
    with pytest.raises(DataflowError,match='request owner'):accept_terminal_frontier(ex,bad,endpoint)
    changed=thaw_json(payload['boundary_frontier'])
    changed['inputs'][0]['coverage']['blocks'][0]['rows']=[[0,2]]
    bad=NS(**vars(reply));bad.payload=work_frontier_payload(request_id=request['request_id'],
        boundary_frontier=changed,work_id=work.work_id,bounds=ex._bounds)
    with pytest.raises(DataflowError,match='common boundary'):accept_terminal_frontier(ex,bad,endpoint)


@pytest.mark.parametrize('unknown_send',[False,True])
def test_upstream_take_waits_for_all_real_demands_then_reuses_original_frontier(unknown_send):
    from demiflow.execution.action_driver.work_satisfaction import (request_terminal_frontier,
        accept_terminal_frontier,advance_terminal_frontiers)
    from demiflow.execution.contracts.work_satisfaction import work_frontier_payload
    ex,work,endpoint,sent,_,event=limits_case()
    original=event('a'*64);stage=ex._physical.stages[0]
    stage.occurrences=(ex._graph.edges[0].consumer,)
    ex._action=NS(action_id='action');ex._limit=ex._terminal_seen=1;ex._stopping=True
    ex._terminal_frontier_requests={};ex._works={work.work_id:work}
    ex._endpoints={original.allocation_id:endpoint}
    endpoint.worker_identity=(original.allocation_id,original.boot_id)
    demands=set();recorded=[]
    outgoing=ex._graph.edges[1:]
    ex._physical.exchanges+=tuple(NS(edge_id=e.edge_id,consumer_partitions=('other',)) for e in outgoing)
    ex._exchange=NS(consumers_satisfied=lambda edge,parts:edge in demands,
        record_input_satisfied=lambda edge,part:recorded.append((edge,part)),
        close_satisfied_outputs=lambda *args:())
    request_terminal_frontier(ex,endpoint,work,original.assignment_epoch)
    request=sent[-1]
    payload=work_frontier_payload(request_id=request['request_id'],
        boundary_frontier=original.payload['boundary_frontier'],work_id=work.work_id,bounds=ex._bounds)
    reply=NS(**{k:getattr(original,k) for k in ('work_id','allocation_id','boot_id','assignment_epoch')},payload=payload)
    assert accept_terminal_frontier(ex,reply,endpoint) is None
    demands.update(e.edge_id for e in outgoing[:-1])
    advance_terminal_frontiers(ex)
    assert len(sent)==1 and not ex._work_satisfactions
    attempts=[]
    def send(command):
        attempts.append(command)
        if unknown_send and len(attempts)==1:raise DataflowError('UNKNOWN_EFFECT','original authority pending')
        sent.append(command)
    endpoint.send_business=send
    demands.add(outgoing[-1].edge_id)
    if unknown_send:
        with pytest.raises(DataflowError,match='original authority pending'):advance_terminal_frontiers(ex)
        assert not recorded
    advance_terminal_frontiers(ex)
    value=ex._terminal_frontier_requests[work.work_id]['authorized']
    assert thaw_json(value['satisfied_ports']) == [dict(occurrence_id=ex._graph.terminals[0], input_port='main')]
    assert value['affected_inputs']
    assert value['occurrence_id']==ex._graph.terminals[0]
    assert value['boundary_frontier']==payload['boundary_frontier']
    assert ex._terminal_frontier_requests[work.work_id]['event'] is reply
    assert recorded==[(ex._graph.edges[0].edge_id,work.partition_id)]
    assert all(command==attempts[0] for command in attempts)
    advance_terminal_frontiers(ex)
    assert len(attempts)==(2 if unknown_send else 1)


def test_cross_work_local_limit_has_no_current_origin_authority_projection():
    """Decision evidence, NOT a passing cross-work Limit integration test.

    The actual 16/09 contracts reject moving a downstream Limit fact to an
    upstream work. Dropping logical ports also cannot invent local metrics.
    """
    from threading import RLock
    from demiflow.execution.contracts.work_satisfaction import (make_work_satisfaction,
        validate_work_satisfaction_owner)
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.execution.worker.terminal_stop import receive_terminal_stop
    from demiflow.execution.contracts.work_satisfaction import work_satisfied_command
    ex,work,endpoint,sent,limits,event=limits_case()
    original=event(limits[0]);assignment=endpoint.execution_view().assignment
    assignment.stages[0].occurrences=(ex._graph.edges[0].consumer,)
    raw=thaw_json(original.payload);raw['schema']='demiflow.work_satisfaction.v2'
    raw['affected_inputs']=[dict(raw['boundary_frontier']['inputs'][0]['port'])]
    value=make_work_satisfaction(raw,bounds=ex._bounds)
    with pytest.raises(DataflowError,match='another logical occurrence'):
        validate_work_satisfaction_owner(value,assignment=assignment,work=work,
            assignment_epoch=original.assignment_epoch,bounds=ex._bounds)
    raw['satisfied_ports']=[]
    value=make_work_satisfaction(raw,bounds=ex._bounds)
    command=work_satisfied_command(value,run_id='run',allocation_id=original.allocation_id,
        boot_id=original.boot_id,work=work,assignment_epoch=original.assignment_epoch,bounds=ex._bounds)
    assignment.run_id='run';assignment.lease=NS(allocation_id=original.allocation_id,boot_id=original.boot_id)
    binding=(work,original.assignment_epoch)
    runner=NS(_condition=RLock(),_work_binding=binding,bounds=ex._bounds,_metrics={},
        e=NS(_work_binding=binding,assignment=assignment,_graph=ex._graph))
    with pytest.raises(DataflowError,match='actual original accepted rows'):
        receive_terminal_stop(runner,command)


def test_gap_unknown_adoption_retries_same_saved_command_without_synthetic_ack():
    from demiflow.execution.action_driver.gap_handoff import GapHandoff
    saved=NS(kind='checkpoint_gap_saved',payload={'capture_id':'fragment'})
    released=NS(kind='checkpoint_released',payload={'capture_id':'fragment'})
    original_command={'material_capture_id':'fragment','gap_digest':'original'}
    actual_receipt=NS(kind='checkpoint_gap_adopted',payload={'capture_id':'fragment'})
    calls=[];observed=[]
    def contribute(event):
        assert event is saved
        return original_command
    def adopt(command,*,deadline_ms):
        assert command is original_command and deadline_ms>0
        calls.append(command)
        if len(calls)==1:raise DataflowError('UNKNOWN_EFFECT','lost receipt')
        return actual_receipt
    def observe(event):
        assert event is actual_receipt
        observed.append(event)
    endpoint=NS(adopt_checkpoint_gap=adopt,
        acknowledge_checkpoint_release=lambda event:observed.append(event))
    ex=NS(_checkpoint=NS(contribute_gap_saved=contribute,observe_gap_adopted=observe),
        _checkpoint_deadline=time.monotonic()+10,
        _control_residency=NS(reserve_retained=lambda *a,**kw:None))
    handoff=GapHandoff(NS(execution=ex))
    fragment=dict(endpoint=endpoint,adoption=None,adopted=None,released=False)
    handoff.fragments['fragment']=fragment
    assert handoff.observe(saved) and not observed and not handoff.all_released
    assert fragment['adoption'] is original_command and fragment['adopted'] is None
    handoff._adopt(fragment)
    assert fragment['adopted'] is actual_receipt and observed==[actual_receipt]
    assert handoff.observe(saved) and calls==[original_command]*3
    assert handoff.observe(released) and handoff.all_released
    assert observed[-1] is released
    fragment['adoption']=None
    with pytest.raises(DataflowError,match='before its authenticated save'):
        handoff.observe(released)


def test_prepaid_completion_can_arrive_with_no_second_completion_capacity(monkeypatch):
    from test_runtime_v3_action_driver_m03 import _completion_reservation_case
    from test_runtime_v3_c import make
    from demiflow.execution.compiler_support import capabilities
    from demiflow.execution.contracts.control_memory import CompletionFormatBound
    ex,budget,work,owner,lease,inputs=_completion_reservation_case(monkeypatch)
    control=ex._control_residency
    peak=budget.capacities['completion']
    monkeypatch.setattr(capabilities,'whole_completion_bound',
        lambda *a,**kw:CompletionFormatBound(1024,16384,peak,peak))
    control.reserve_completion(work,lease,**inputs)
    control.bind_completion(work,owner=owner)
    event=make('WorkerEvent',schema='demiflow.dataflow_event.v4',kind='work_finished',
        allocation_id=owner[0],boot_id=owner[1],work_id=work.work_id,assignment_epoch=owner[2],
        payload=None,payload_ref=make('ArtifactRef',media_type='application/x-demiflow-work-completion-v1'))
    assert budget.available('completion')==0
    assert control.admit_event(event) and control.prepare_event(event)
    assert control.admit_event(event)
    assert control.admit_event(replace(event,operation_id='d'*64)) is False
    with pytest.raises(DataflowError,match='original work owner'):
        control.admit_event(replace(event,boot_id='foreign'))
    with pytest.raises(DataflowError,match='UNKNOWN_EFFECT'):control.retire_completion(work.work_id)
    control.finish_event(event)
    assert budget.available('completion')==0
    control.retire_completion(work.work_id)
    assert budget.available('completion')==peak
    control.close()
    assert not sum(budget.usage().values())


@pytest.mark.parametrize('unknown_send',[False,True])
def test_whole_dispatch_authorizes_registers_sends_then_activates_exact_receipt(monkeypatch,unknown_send):
    from test_runtime_v3_c import make
    from test_d14_boundary_proof import fixture
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.action_driver.control_residency import DriverControlResidency
    from demiflow.execution.scheduler.control_budget import ControlBudget
    from demiflow.execution.compiler_support import capabilities
    from demiflow.execution.contracts.control_memory import CompletionFormatBound
    from demiflow.execution.contracts.whole_registration import make_whole_input_registration
    b,store,graph,physical,cut,works,_=fixture();work=works['c']
    stage=next(s for s in physical.stages if s.stage_id==work.stage_id)
    owner=cut.work_assignments[work.work_id];calls=[]
    context=NS(ref=NS(run_id='run'),attempt=1,fence='fence',get_request_shares=lambda **kw:None)
    action=NS(context=context,action_id='action')
    lease=NS(allocation_id=owner[0],boot_id=owner[1],stage_id=stage.stage_id,partition_ids=stage.partitions)
    def register(actual,occurrences,*,work,assignment_epoch):
        assert actual is lease and tuple(occurrences)==stage.occurrences and assignment_epoch==owner[2]
        calls.append('15')
    services=make('DriverServices',action=action,journal_service=NS(register_worker=register),
        store=store,bounds=b,policy=physical.policy)
    ex=DataflowExecution(make('ActionRequest',kind='take',arguments={'limit':1},action=action),services=services)
    ex._graph,ex._physical=graph,physical
    budget=ControlBudget(capacity_bytes=1<<20,completion_bytes=1<<18)
    ex._control_residency=DriverControlResidency(ex,budget)
    monkeypatch.setattr(capabilities,'whole_completion_bound',lambda *a,**kw:CompletionFormatBound(1024,2048,8192,8192))
    registration=make_whole_input_registration(dict(schema='demiflow.whole_input_registration.v1',
        run_id='run',action_id='action',plan_id=physical.plan_id,plan_revision=physical.plan_revision,
        allocation_id=owner[0],boot_id=owner[1],work_id=work.work_id,assignment_epoch=owner[2],entries=[]),bounds=b)
    sends=[]
    def send(actual,*,assignment_epoch,restore_ref,whole_inputs):
        assert actual is work and assignment_epoch==owner[2] and restore_ref is None and whole_inputs is registration
        assert calls[-1]=='11-pending' and work.work_id not in ex._started_works
        assert ex._whole_registrations[work.work_id] is registration
        sends.append((actual,assignment_epoch,whole_inputs));calls.append('08-send')
        if unknown_send and len(sends)==1:raise DataflowError('UNKNOWN_EFFECT','original send unconfirmed')
    endpoint=NS(assign_work=send)
    ex._endpoints={lease.allocation_id:endpoint}
    def assign(actual,member,**kwargs):
        assert actual is lease and member is work
        assert work.work_id in ex._control_residency._completion_reservations
        calls.append('07');return owner[2]
    ex._scheduler=NS(assign_work=assign,leases={lease.allocation_id:lease})
    def bind(member,*,receiver,assignment_epoch,parked_channels,processed_prefix):
        assert processed_prefix is None
        assert calls[-1]=='15' and member is work and receiver is endpoint
        assert not parked_channels and assignment_epoch==owner[2]
        calls.append('11-pending');return registration
    activated=[]
    def activate(value,*,started_event):
        assert value is registration
        assert (started_event.allocation_id,started_event.boot_id,started_event.assignment_epoch)==owner
        activated.append(started_event);calls.append('11-active')
    ex._exchange=NS(bind_whole_inputs=bind,activate_whole_inputs=activate)
    if unknown_send:
        with pytest.raises(DataflowError,match='original send unconfirmed'):ex._dispatch_work(lease,stage,work)
        assert ex._phase_work_assignments[work.work_id]==owner and not activated
        held=ex._control_residency._completion_reservations[work.work_id]['hold']
    assert ex._dispatch_work(lease,stage,work)
    if unknown_send:
        assert sends[0]==sends[1] and ex._control_residency._completion_reservations[work.work_id]['hold'] is held
    assert not activated and calls[-3:]==['15','11-pending','08-send']
    started=make('WorkerEvent',schema='demiflow.dataflow_event.v4',kind='work_started',
        allocation_id=owner[0],boot_id=owner[1],work_id=work.work_id,assignment_epoch=owner[2],
        payload=dict(worker_process_id=1,runner_thread_id=2),payload_ref=None)
    with pytest.raises(DataflowError,match='exact work reservation'):
        ex._handle_event(replace(started,assignment_epoch=owner[2]+1))
    assert not activated
    ex._handle_event(started);ex._handle_event(started)
    assert activated==[started,started] and work.work_id in ex._started_works
    ex._control_residency.close()
    assert not sum(budget.usage().values())


@pytest.mark.parametrize('native_version',['v2','v1'])
@pytest.mark.parametrize('drained', [False, True])
def test_complete_gap_keeps_one_registration_and_seals_only_actual_adoption(monkeypatch,native_version,drained):
    """M03-X-dynamic-gap-installation: doubles at 08/11/13 and pending 16 decoder."""
    from copy import deepcopy
    from demiflow.execution.action_driver.gap_handoff import GapHandoff
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.contracts import checkpoint_control
    from demiflow.execution.contracts.dataflow_codec import wire_digest
    from demiflow.execution.contracts.local_boundary import checkpoint_storage_key,checkpoint_logical_unit_id
    from test_d14_boundary_proof import fixture
    b,_,_,physical,cut,works,boundaries=fixture()
    work=works['c'];boundary=boundaries[work.work_id]
    stream=boundary['inputs'][0]['stream']
    required=deepcopy(boundary['inputs'][0]['coverage'])
    required['blocks'][0]['rows']=[[0,2]]
    first=deepcopy(required);first['blocks'][0]['rows']=[[0,1]]
    second=deepcopy(required);second['blocks'][0]['rows']=[[1,2]]
    empty=dict(kind='edge',through_route=0,blocks=[])
    available=[first];registered={};adopted=set();sealed=[];sent=[];installed=[]
    endpoint=NS(request_capture=lambda command:installed.append(command),
        send_business=sent.append,flush_business=lambda:None)
    owner=cut.work_assignments[work.work_id]
    boundary_digest=boundary['gaps'][0]['downstream_boundary']
    def register(cut_id,*,logical_unit,works,assignments,completed,material_only,gap_binding):
        assert cut_id==cut.cut_id and works=={work.work_id:work} and assignments=={work.work_id:owner}
        assert not completed and material_only is True
        role='material_only'
        key=identity(['original-gap-range',gap_binding['start_range']])
        previous=registered.setdefault(key,gap_binding)
        assert previous==gap_binding
        native=dict(schema='demiflow.checkpoint_capture.'+native_version,cut_key=checkpoint_storage_key('action',cut_id),
            cut_id=cut_id,unit_id=checkpoint_logical_unit_id(plan_revision=physical.plan_revision,
                stage_id=work.stage_id,partition_id=work.partition_id),
            plan_revision=physical.plan_revision,role=role,request_digest=identity(['request',gap_binding]),
            works=[dict(work_id=work.work_id,work_digest=wire_digest(work,'PartitionWork',b),
                allocation_id=owner[0],boot_id=owner[1],assignment_epoch=owner[2],allocation_scope_id=None)],
            completed=[],gap=gap_binding)
        return NS(capture_id=key,native_binding=native)
    def decode(command,*,bounds):
        assert bounds is b and command['role']=='material_only'
        assert command['native_binding']['gap']==registered[command['capture_id']]
        assert command['work_id']==work.work_id and command['assignment_epoch']==owner[2]
        assert set(command)=={'schema','kind','work_id','assignment_epoch','capture_id','role','deadline_ms','native_binding'}
    monkeypatch.setattr(checkpoint_control,'decode_checkpoint_capture_command',decode)
    def coverage(*,capture_id,stream,required,bounds):
        assert capture_id=='business' and bounds is b
        if drained and len(available) == 2 and adopted:
            return dict(deliveries=[], registered=empty, uncovered=required)
        return dict(deliveries=[dict(delivery_id='delivery-'+str(i),coverage=value)
            for i,value in enumerate(available)],registered=first if len(available)==1 else required,
            uncovered=second if len(available)==1 else empty)
    def dispatch(delivery_id,*,receiver,work,assignment_epoch):
        assert receiver is endpoint and assignment_epoch==owner[2]
        return ((receiver,dict(kind='original-data',delivery_id=delivery_id)),)
    def seal(cut_id,*,work_id,saver_sets):
        keys={m['capture_id'] for m in saver_sets[0]['members']}
        assert len(available)==2 and keys==set(registered)==adopted
        sealed.append(saver_sets)
    checkpoint=NS(required_gap_coverage=lambda *a,**kw:required,
        register_capture=register,seal_gap_savers=seal)
    ex=NS(_checkpoint=checkpoint,_exchange=NS(gap_coverage=coverage,dispatch_registered=dispatch),
        _bounds=b,_endpoints={owner[0]:endpoint},_checkpoint_deadline=time.monotonic()+10,
        _control_residency=NS(reserve_retained=lambda *a,**kw:None))
    capture=NS(execution=ex,cut=cut,input_boundaries={work.work_id:dict(streams=[dict(stream=stream)])},
        registrations={work.work_id:NS(capture_id='business')},boundary_digests={work.work_id:boundary_digest})
    handoff=GapHandoff(capture)
    def advance():return handoff.saver_sets(work.work_id,'p',physical.exchanges)
    def received(key):
        fragment=handoff.fragments[key]
        command=dict(material_capture_id=key,binding_digest=identity(['binding',key]),gap_digest=identity(['gap',key]))
        receipt=NS(kind='checkpoint_gap_adopted',payload=dict(capture_id=key))
        fragment['adoption']=command
        endpoint.adopt_checkpoint_gap=lambda value,**kw:receipt if value is command else pytest.fail('changed adoption')
        checkpoint.observe_gap_adopted=lambda event:adopted.add(key) if event is receipt else pytest.fail('synthetic ACK')
        handoff._adopt(fragment)
    if native_version=='v1':
        with pytest.raises(DataflowError,match='range-qualified v2'):advance()
        assert not sent and not installed and not sealed
        return
    with pytest.raises(DataflowError,match='CAPACITY_PENDING'):advance()
    first_key,=registered
    assert registered[first_key]['start_range'] == required
    assert not installed and not sent
    with pytest.raises(DataflowError,match='CAPACITY_PENDING'):advance()
    assert len(installed)==1 and not sent and not sealed
    # Missing rows keep the same frozen selection and its first deadline.
    original_command = handoff.fragments[first_key]['command']
    available.append(second)
    with pytest.raises(DataflowError,match='CAPACITY_PENDING'):advance()
    assert len(registered)==len(installed)==1 and len(sent)==1 and not sealed
    assert sent[0]['delivery_id'] == required['blocks'][0]['delivery_id']
    assert handoff.fragments[first_key]['command'] is original_command
    received(first_key)
    result=advance()
    assert result[0]['closed'] and len(result[0]['members'])==1 and len(sealed)==1
    assert advance()==result and len(sealed)==1


@pytest.mark.parametrize('final,error',[(True,False),(False,False),(True,True)])
def test_confirmed_probe_uses_real_driver_and_same_close_service_without_resources(monkeypatch,tmp_path,final,error):
    """Actual 03 services/prepare/close; 06/13/14/15 public ports are doubles."""
    from test_runtime_v3_c import make
    from demiflow.execution.action_driver import confirmed,services
    from demiflow.execution.seal import sealed_plans
    from demiflow.execution.checkpoint import coordinator
    from demiflow.execution.storage import staging,gc
    from demiflow.execution.outputs import terminals
    from demiflow.execution.journal import dataflow_stage_facts
    b=make('Bounds');policy=make('RuntimePolicy');calls=[]
    # The DTO fixture uses the minimum 1 ms timeout. Keep that exact bound
    # while controlling elapsed time for this synchronous port-contract test.
    clock=[time.monotonic()]
    monkeypatch.setattr(time,'monotonic',lambda:clock[0])
    context=NS(directory=tmp_path,fence='fence',attempt=1,ref=NS(run_id='run'),
        limits={'cancel_grace_s':1},check_stop=lambda:None,
        request_material_gc=lambda *a:calls.append('gc-request'),
        register_cleanup_blocker=lambda *a,**kw:calls.append('blocker'))
    def page(fence,action,*,after_sequence,bounds,deadline):
        return dict(sequence=1,status='acked') if not after_sequence else None
    context.journal=NS(native_recovery_commit_page=page)
    action=NS(context=context,action_id='action',replaying=True)
    request=make('ActionRequest',kind='take',arguments={'limit':1},action=action)
    node=make('GraphNode',kind='terminal',kernel=make('KernelSpec',kind='take',
        configuration={'sink_id':'terminal','arguments':{}}))
    graph=make('DataflowGraph',action_id='action',nodes=(node,),sources=(),edges=(),terminals=(node.occurrence_id,))
    physical=make('PhysicalDataflow',dag_id=graph.dag_id,bounds=b,policy=policy)
    store=NS(store_id=policy.store_id,close=lambda:calls.append('store-close'),
        read=lambda ref,**kw:iter((b'{"manifest":{"total_rows":1}}',)))
    control=NS(close=lambda **kw:calls.append('service-close'),physically_stopped=lambda:'service-close' in calls)
    monkeypatch.setattr(services,'DriverArtifactPort',lambda *a,**kw:object())
    monkeypatch.setattr(services,'RunArtifactStore',lambda **kw:store)
    monkeypatch.setattr(services,'DriverJournalService',lambda *a,**kw:control)
    def forbidden(*a,**kw):pytest.fail('confirmed read admitted execution resources')
    monkeypatch.setattr(services,'driver_resources',forbidden)
    monkeypatch.setattr(services,'driver_hosts',forbidden)
    def load(directory,action_id,*,purpose,bounds,deadline):
        assert directory==tmp_path and action_id=='action' and purpose=='confirmed_results'
        assert bounds is b and deadline>time.monotonic()
        return dict(graph=graph,physical=physical,sealed=object())
    monkeypatch.setattr(sealed_plans,'load_execution_plan',load)
    image=NS(cut=NS(final=final),confirmed_sinks={'terminal':make('ArtifactRef')})
    class Coordinator:
        def __init__(self,a,p,*,store,driver_service):
            assert a is action and p is physical and driver_service is control
            calls.append('coordinator')
        def recover(self,*,sinks):
            assert set(sinks)=={'terminal'}
            if error:raise DataflowError('CORRUPT_ARTIFACT','original ACK invalid')
            return image
        def close(self,*,driver_service):
            assert driver_service is control and control.physically_stopped()
            calls.append('coordinator-close');return True
        def inputs_complete(self):return False
        def confirmed_terminal_work(self,value,sink):
            assert value is image and sink=='terminal'
            return ()  # Historical final publication has no new work authority.
    class TerminalReader:
        close_pending=False
        def __init__(self,bounds,exchange,*,batch_commands,store):
            assert bounds==b
        def restore(self,publication,*,store,work_outputs):
            assert publication['manifest']['total_rows']==1 and work_outputs==()
            calls.append('read-original')
        def close(self):calls.append('reader-close')
        def drain_releases(self):calls.append('reader-drain')
    monkeypatch.setattr(coordinator,'DataflowCheckpointCoordinator',Coordinator)
    monkeypatch.setattr(terminals,'TerminalSubscription',TerminalReader)
    monkeypatch.setattr(dataflow_stage_facts,'confirmed_write_receipts',lambda *a,**kw:{})
    monkeypatch.setattr(staging,'recover_staging',lambda *a,**kw:calls.append('staging'))
    monkeypatch.setattr(gc,'collect_published_orphans',lambda *a,**kw:{'blocked':None})
    if error:
        with pytest.raises(DataflowError,match='original ACK invalid'):
            confirmed.prepare_confirmed_execution(request,bounds=b,deadline=time.monotonic()+10)
    else:
        result=confirmed.prepare_confirmed_execution(request,bounds=b,deadline=time.monotonic()+10)
        if final:
            assert result._confirmed_readonly and result._restore_image is image
            assert result._services.resources is None and result._scheduler is None
            clock[0]+=b.timeout_ms/1000+1
            with pytest.raises(DataflowError,match='admitted execution timeout'):result.start()
            clock[0]-=b.timeout_ms/1000+1
            result.start();result.start()
            assert calls.count('read-original')==1 and result._terminal_result.rows==1
            assert result._terminal_result.completion=='terminal_satisfied' and not result._scope_open
            monkeypatch.setattr(result,'_renew_workers',forbidden)
            status=result.pump(deadline_ms=1)
            assert status.state=='succeeded' and status.confirmed_rows==1
            assert calls.count('reader-drain')==1 and result._scheduler is None
            result.close();result.close()
        else:assert result is None
    assert calls.count('service-close')==calls.count('coordinator-close')==calls.count('store-close')==1
