"""09 fixes actual11 input facts; an unknown mailbox retry preserves its event.

Only11 checkpoint_inputs and the physical mailbox are test contract doubles.
09 boundary construction, request/report production and16 codecs stay real.
"""
from types import SimpleNamespace as NS
import pytest
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.work_satisfaction import request_work_frontier
from demiflow.execution.worker.work_frontier import receive_work_frontier, publish_frontiers, release_frontiers
from test_module_09_terminal_authorization import scoped_original


def fixture():
    e,r,_,boundary=scoped_original(local=True)
    from dataclasses import replace
    e.assignment=replace(e.assignment, attempt=1)
    occurrence=boundary['port']['occurrence_id']
    r._source_readers={};r._checkpoint_replay=None;r._checkpoint_prefix=None
    r.services=NS(source_snapshots={})
    actual=dict(boundary['coverage']);reads=[]
    def inputs():
        reads.append(True)
        return [(boundary['port'],boundary['stream'],dict(actual),None)]
    r._finite_input=NS(checkpoint_inputs=inputs)
    e._kernels={};e._input_specs=e._output_specs=()
    e._node_specs={occurrence:NS(kind='transform',kernel=NS(kind='LimitOp',
        configuration={'limit':1},inputs=(NS(name='in'),)))}
    r._local_satisfaction_pending={occurrence}
    events=[]
    e._event_sequence=0  # Keep the actual09 producer and16 strict WorkerEvent constructor.
    def frame_call(function,*args):
        with e._frame_workspace.business_scope():
            return function(*args)
    r._frame_call=frame_call
    e._mailbox=NS(send=events.append)
    command=request_work_frontier(run_id=e.assignment.run_id,allocation_id=e.assignment.lease.allocation_id,
        boot_id=e.assignment.lease.boot_id,work_id=r._work_binding[0].work_id,
        assignment_epoch=r._work_binding[1],request_id='f'*64,bounds=r.bounds)
    return e,r,command,actual,reads,events


def test_active_callback_waits_then_fixes_actual_boundary_and_replays_exact_event():
    e,r,cmd,actual,reads,events=fixture()
    initial=e._frame_workspace.query()
    receive_work_frontier(r,cmd);receive_work_frontier(r,cmd)
    r._active_kernel=object()
    assert not publish_frontiers(r) and not reads and not events
    r._active_kernel=None
    assert publish_frontiers(r) and len(reads)==1
    assert [event.kind for event in events]==['work_frontier','work_satisfaction']
    original=events[0]
    assert original.payload['boundary_frontier']['inputs'][0]['coverage']['through_route']==1
    actual['through_route']=3
    receive_work_frontier(r,cmd)
    assert events[-1] is original and len(reads)==1
    r._inputs_sealed=True
    prior_requests = dict(r._frontier_requests)
    receive_work_frontier(r,dict(thaw_json(cmd),request_id='e'*64))
    assert r._frontier_requests == prior_requests  # Actual completion wins; no new authority.
    assert events[-1] is original
    with pytest.raises(DataflowError,match='physical work'):
        receive_work_frontier(r,dict(thaw_json(cmd),assignment_epoch=99))
    release_frontiers(r)
    assert e._frame_workspace.query()==initial


def test_independent_frontier_waits_only_for_its_source_handoff():
    e,r,cmd,actual,reads,events=fixture()
    source=NS(slot=NS(unit={'scope_kind':'source'}),active=object())
    r._operator_units={'source':source}
    r._active_kernel=object()
    r._active_input_handoff=NS(reader=r._finite_input)
    e._physical=NS(operator_checkpoint={'schema':'demiflow.operator_checkpoint_spec.v5'})
    receive_work_frontier(r,cmd)
    assert not publish_frontiers(r) and not events and not reads
    source.active=None  # Its original output owner now retains that source row.
    assert not publish_frontiers(r)  # Historical plans retain their original boundary proof.
    e._physical=NS(operator_checkpoint={'schema':'demiflow.operator_checkpoint_spec.v6'})
    assert publish_frontiers(r)
    assert events[0].payload['boundary_frontier']['inputs'][0]['coverage']['through_route']==1
    assert len(reads)==1
    release_frontiers(r)


@pytest.mark.parametrize('kind',['work_frontier','work_satisfaction'])
def test_unknown_send_retries_immutable_event_without_losing_local_report(kind):
    e,r,cmd,actual,reads,events=fixture();lost=[]
    def send(event):
        events.append(event)
        if event.kind==kind and not lost:
            lost.append(event);raise TimeoutError('original mailbox reply unknown')
    e._mailbox.send=send
    receive_work_frontier(r,cmd)
    with pytest.raises(TimeoutError):publish_frontiers(r)
    actual['through_route']=2
    publish_frontiers(r)
    assert sum(event is lost[0] for event in events)==2
    assert len(r._local_satisfaction_reports)==1
    assert r._frontier_notices=={}
    release_frontiers(r)


def test_real03_authorizes_real09_report_and09_installs_same_original_proof():
    from demiflow.execution.action_driver.work_satisfaction import accept_limit
    from demiflow.execution.worker.terminal_stop import completion_satisfactions, release_terminal_stop
    e,r,cmd,actual,reads,events=fixture()
    work,epoch=r._work_binding
    occurrence=next(iter(e._node_specs))
    edge=NS(edge_id='b'*64,producer='upstream',consumer=occurrence,input_port='in')
    # The original public11 checkpoint input has this exact edge identity.
    _,stream,_,_=r._finite_input.checkpoint_inputs()[0]
    edge.edge_id=stream['edge_id']
    e._graph=NS(nodes=(NS(occurrence_id=occurrence,kind='transform',
        kernel=e._node_specs[occurrence].kernel),),edges=(edge,),sources=(),terminals=())
    e._event=lambda kind,*,payload,work_binding:NS(kind=kind,payload=payload,
        allocation_id=e.assignment.lease.allocation_id,boot_id=e.assignment.lease.boot_id,
        assignment_epoch=epoch,work_id=work.work_id,run_id=e.assignment.run_id)
    reserve=[];sent=[]
    def send(command):
        sent.append(command);e.receive(command)
    endpoint=NS(execution_view=lambda:NS(assignment=e.assignment),send_business=send,flush_business=lambda:None)
    driver=NS(_bounds=r.bounds,_graph=e._graph,
        _physical=NS(stages=e.assignment.stages,exchanges=(),plan_revision=e.assignment.plan_revision),
        _phase_work_assignments={work.work_id:(e.assignment.lease.allocation_id,e.assignment.lease.boot_id,epoch)},
        _started_works={work.work_id},_terminal_frontier_requests={},
        _work_satisfactions={},_control_residency=NS(reserve_retained=lambda *a,**k:reserve.append(a)),
        _run_id=lambda:e.assignment.run_id,_cancelled=False,_publication_stopping=False,_state='running')
    publish_frontiers(r)
    event=events[0];assert event.kind=='work_satisfaction'
    value=accept_limit(driver,event,endpoint,work)
    assert completion_satisfactions(r)==(value,) and thaw_json(sent[-1]['satisfaction'])==thaw_json(value)
    before=e._frame_workspace.query()
    assert accept_limit(driver,event,endpoint,work)==value
    assert e._frame_workspace.query()==before
    driver._cancelled=True
    with pytest.raises(DataflowError,match='Stopped action'):accept_limit(driver,event,endpoint,work)
    release_terminal_stop(r);release_frontiers(r)
