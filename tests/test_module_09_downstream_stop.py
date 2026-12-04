"""R4 real16 authorization/09 receiver, explicit fixed metadata fixtures.

These component tests do not pretend to be a scheduler/source/GC full run.
"""
from dataclasses import replace
from types import SimpleNamespace as NS
import pytest
from demiflow.execution.contracts.dataflow import PartitionWork, thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id, _project_payload
from demiflow.execution.contracts.work_satisfaction import make_work_satisfaction, work_satisfied_command
from demiflow.execution.contracts.local_boundary import checkpoint_input_id
from demiflow.execution.worker.terminal_stop import receive_terminal_stop, completion_satisfactions, apply_authorized_closes
from test_module_09_terminal_authorization import scoped_original
from test_runtime_v3_c import make


def original(*, branches=1, hops=1):
    e,r,_,boundary=scoped_original(local=False)
    assignment=e.assignment;work,epoch=r._work_binding
    source=boundary['port']['occurrence_id']
    boundary=dict(boundary,state_ids=[])
    root_stage=replace(assignment.stages[0],occurrences=(source,))
    stages=[root_stage];nodes=[NS(occurrence_id=source,kind='source',kernel=NS(kind='range'))]
    edges=[];specs=[];origins=[];rows=[]
    for branch in range(branches):
        producer=source;partition=work.partition_id
        path=[]
        for hop in range(hops):
            occ=f'{10+branch*10+hop:064x}';sid=f'stage-{branch}-{hop}';part=f'p-{branch}-{hop}'
            stage=make('StageSpec',stage_id=sid,occurrences=(occ,),partitions=(part,))
            stages.append(stage)
            is_limit=hop==hops-1
            nodes.append(NS(occurrence_id=occ,kind='transform',kernel=NS(kind='LimitOp' if is_limit else 'MapOp',configuration={'limit':1} if is_limit else {})))
            child=PartitionWork('demiflow.partition_work.v1',compute_whole_work_id(assignment.action_id,assignment.plan_revision,sid,part),sid,part,(),())
            eid=f'{100+branch*10+hop:064x}'
            spec=make('ExchangeSpec',edge_id=eid,producer_partitions=(partition,),consumer_partitions=(part,),routing='forward')
            specs.append(spec);edges.append(NS(edge_id=eid,producer=producer,consumer=occ,input_port='in'))
            stream=dict(kind='edge',edge_id=eid,producer_partition=partition,target_partition=part,route_epoch=spec.route_epoch)
            path.append(dict(stream=stream,consumer_work=_project_payload(child,'PartitionWork',bounds=r.bounds),consumer_assignment_epoch=1,origin_ids=[]))
            producer,partition=occ,part
        port=dict(occurrence_id=occ,input_port='in')
        entry=dict(input_id=checkpoint_input_id(child.work_id,port,stream),port=port,stream=stream,
            coverage=dict(kind='edge',through_route=1,blocks=[]),cursor=None,state_ids=[])
        local=make_work_satisfaction(dict(schema='demiflow.work_satisfaction.v2',action_id=assignment.action_id,
            plan_id=assignment.plan_id,plan_revision=assignment.plan_revision,work_id=child.work_id,assignment_epoch=1,
            kind='local_limit',occurrence_id=occ,limit=1,accepted_rows=1,satisfied_ports=[port],affected_inputs=[port],
            boundary_frontier=dict(inputs=[entry],pending_inputs=[])),bounds=r.bounds)
        origins.append(dict(run_id=assignment.run_id,allocation_id='child-'+str(branch),boot_id='birth-'+str(branch),work=path[-1]['consumer_work'],satisfaction=local))
        for row in path:row['origin_ids']=[local['satisfaction_id']]
        rows.extend(path)
    e.assignment=replace(assignment,stages=(root_stage,),inputs=())
    e._input_specs=()
    e._graph=NS(nodes=tuple(nodes),edges=tuple(edges),terminals=(),action_id=assignment.action_id)
    e._physical=NS(stages=tuple(stages),exchanges=tuple(specs),plan_id=assignment.plan_id,plan_revision=assignment.plan_revision)
    e._kernels={};e._node_specs={source:nodes[0]}
    from demiflow.execution.contracts.work_satisfaction import freeze_boundary_frontier
    frontier=freeze_boundary_frontier(dict(inputs=[boundary],pending_inputs=[]),work_id=work.work_id,bounds=r.bounds)
    r._frontier_requests={'r':(None,NS(payload={'boundary_frontier':frontier}),0)}
    raw=dict(schema='demiflow.work_satisfaction.v3',kind='downstream_satisfied',action_id=assignment.action_id,
        plan_id=assignment.plan_id,plan_revision=assignment.plan_revision,work_id=work.work_id,assignment_epoch=epoch,
        affected_inputs=[boundary['port']],boundary_frontier=dict(inputs=[boundary],pending_inputs=[]),
        origins=sorted(origins,key=lambda o:o['satisfaction']['satisfaction_id']),
        demand_edges=sorted(rows,key=lambda row:tuple(row['stream'][k] for k in ('edge_id','producer_partition','target_partition','route_epoch'))))
    return e,r,raw,boundary


def command(e,r,raw):
    value=make_work_satisfaction(raw,bounds=r.bounds)
    return work_satisfied_command(value,run_id=e.assignment.run_id,allocation_id=e.assignment.lease.allocation_id,
        boot_id=e.assignment.lease.boot_id,work=r._work_binding[0],assignment_epoch=r._work_binding[1],bounds=r.bounds)


@pytest.mark.parametrize('branches,hops',[(1,1),(2,1),(1,2),(2,2)])
def test_complete_original_downstream_paths_need_no_target_limit_counter(branches,hops):
    e,r,raw,boundary=original(branches=branches,hops=hops)
    r._metrics={}  # The source cannot claim the downstream Limit's rows.
    value=command(e,r,raw);receive_terminal_stop(r,value)
    held=e._frame_workspace.query()
    receive_terminal_stop(r,value)
    assert e._frame_workspace.query()==held
    assert len(completion_satisfactions(r))==1 and len(r._authorized_closes)==1
    assert completion_satisfactions(r)[0]['kind']=='downstream_satisfied'
    from demiflow.execution.worker.terminal_stop import validate_satisfaction_boundary
    later=thaw_json(boundary);later['coverage']['through']=2;later['cursor'].update(next_sequence=2,offset={'row':2})
    validate_satisfaction_boundary(r,[later])
    from demiflow.execution.contracts.dataflow_codec import encode_wire,decode_wire
    from demiflow.execution.contracts.local_boundary import COMPLETED_BOUNDARY_MEDIA
    work,epoch=r._work_binding
    done=make('WorkCompletion',schema='demiflow.work_completion.v5',action_id=e.assignment.action_id,
        plan_id=e.assignment.plan_id,plan_revision=e.assignment.plan_revision,work_id=work.work_id,
        stage_id=work.stage_id,partition_id=work.partition_id,assignment_epoch=epoch,source_window_usage=(),
        completion_reason='terminal_satisfied',terminal_stop_digest=None,work_satisfactions=completion_satisfactions(r),
        boundary_ref=make('ArtifactRef',media_type=COMPLETED_BOUNDARY_MEDIA))
    assert decode_wire(encode_wire(done,type_name='WorkCompletion',bounds=r.bounds),type_name='WorkCompletion',bounds=r.bounds)==done


def test_one_closed_branch_never_stops_the_shared_source():
    e,r,raw,_=original(branches=2)
    raw['origins']=raw['origins'][:1]
    sid=raw['origins'][0]['satisfaction']['satisfaction_id']
    raw['demand_edges']=[row for row in raw['demand_edges'] if sid in row['origin_ids']]
    before=e._frame_workspace.query()
    with pytest.raises(DataflowError,match='shared consumer'):receive_terminal_stop(r,command(e,r,raw))
    assert e._frame_workspace.query()==before and not getattr(r,'_terminal_stops',{})


@pytest.mark.parametrize('bad',['route','origin','epoch','frontier','omit-hop'])
def test_wrong_route_origin_epoch_or_actual_frontier_never_grants_permission(bad):
    e,r,raw,_=original(hops=2)
    raw=thaw_json(raw)
    if bad=='route':raw['demand_edges'][0]['stream']['route_epoch']+=1
    elif bad=='origin':raw['origins'][0]['run_id']='foreign'
    elif bad=='epoch':raw['demand_edges'][-1]['consumer_assignment_epoch']+=1
    elif bad=='frontier':r._frontier_requests.clear()
    else:raw['demand_edges']=raw['demand_edges'][1:]
    with pytest.raises(DataflowError):receive_terminal_stop(r,command(e,r,raw))
    assert not getattr(r,'_terminal_stops',{})


def test_inflight_call_defers_explicit_closure_and_cancel_never_becomes_success(monkeypatch):
    from threading import Event
    from demiflow.execution.worker import work_frontier
    e,r,raw,boundary=original();receive_terminal_stop(r,command(e,r,raw))
    r._active_kernel=NS();r._outgoing={boundary['port']['occurrence_id']:e._graph.edges}
    closed=[];r._close_output=closed.append
    apply_authorized_closes(r)
    assert not closed and r._authorized_closes
    r._active_kernel=None
    monkeypatch.setattr(work_frontier,'capture_frontier',lambda owner:raw['boundary_frontier'])
    apply_authorized_closes(r)
    assert closed==[e._graph.edges[0].edge_id] and not r._authorized_closes
    e._cancel_event=Event();e._cancel_event.set()
    with pytest.raises(DataflowError,match='Cancelled'):receive_terminal_stop(r,command(e,r,raw))


def test_installed_downstream_permission_closes_only_target_limit_selected_port():
    """Post-auth business-close fixture; authentication is exercised above."""
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    occurrence='a'*64
    edges=tuple(NS(edge_id=str(i),producer='foreign',consumer=occurrence,input_port=port)
                for i,port in enumerate(('left','right')))
    runner=WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner.e=NS(_node_specs={occurrence:NS(kernel=NS(kind='LimitOp'))})
    runner._terminal_stops={'installed':(dict(satisfaction=dict(schema='demiflow.work_satisfaction.v3',
        affected_inputs=[dict(occurrence_id=occurrence,input_port='left')])),0)}
    runner._incoming={occurrence:edges};runner._relational_regions={};runner._active_finishes={}
    runner._closed_inputs=set();runner.partition='original';sent=[]
    runner._send=lambda kind,payload:sent.append((kind,payload))
    runner._close_inputs(occurrence,ports={'left'})
    assert runner._closed_inputs=={'0'} and len(sent)==1
    assert not getattr(runner,'_local_satisfaction_pending',())
    runner._close_inputs(occurrence,ports={'left'})
    assert len(sent)==1
    runner._close_inputs(occurrence,ports={'right'})
    assert runner._closed_inputs=={'0'} and len(sent)==1


def test_failed_target_cannot_receive_or_complete_success_authority():
    from demiflow.execution.worker.terminal_stop import terminal_stop_for_completion
    e,r,raw,_=original();value=command(e,r,raw)
    receive_terminal_stop(r,value)
    e._state='failed'
    with pytest.raises(DataflowError,match='Failed work'):receive_terminal_stop(r,value)
    with pytest.raises(DataflowError,match='Stopped work'):terminal_stop_for_completion(r,'terminal_satisfied')
