"""Two original local Limit reports preserve independent authority and progress."""
from dataclasses import replace
from types import SimpleNamespace as NS
import pytest
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.work_satisfaction import (
    make_work_satisfaction_report, make_work_satisfaction, work_satisfied_command,
)
from demiflow.execution.worker.terminal_stop import (completion_satisfactions,
    validate_satisfaction_boundary, validate_terminal_completion, release_terminal_stop)
from test_module_09_terminal_authorization import scoped_original
from test_runtime_v3_c import make


def original():
    e,r,old,boundary=scoped_original(local=False)
    work,epoch=r._work_binding
    source=boundary['port']['occurrence_id']
    limits=('1'*64,'2'*64)
    e.assignment=replace(e.assignment, stages=(replace(e.assignment.stages[0],occurrences=(source,*limits)),))
    e._graph=NS(nodes=tuple(NS(occurrence_id=occ,kind='transform',
        kernel=NS(kind='LimitOp',configuration={'limit':1})) for occ in limits),edges=())
    r._metrics={occ:{'rows_output':1} for occ in limits}
    r._local_satisfaction_reports={}
    boundary=dict(boundary,state_ids=[])
    commands=[]
    for index,occ in enumerate(limits):
        report=make_work_satisfaction_report(dict(schema='demiflow.work_satisfaction_report.v2',
            action_id=e.assignment.action_id,plan_id=e.assignment.plan_id,plan_revision=e.assignment.plan_revision,
            work_id=work.work_id,assignment_epoch=epoch,kind='local_limit',occurrence_id=occ,
            limit=1,accepted_rows=1,satisfied_ports=[dict(occurrence_id=occ,input_port='in')],
            boundary_frontier=dict(inputs=[boundary],pending_inputs=[])),bounds=r.bounds)
        r._local_satisfaction_reports[report['satisfaction_id']]=(report,None,0)
        facts=dict(thaw_json(report),schema='demiflow.work_satisfaction.v2',
                   affected_inputs=[] if index==0 else [boundary['port']])
        value=make_work_satisfaction(facts,bounds=r.bounds)
        commands.append(work_satisfied_command(value,run_id=e.assignment.run_id,
            allocation_id=e.assignment.lease.allocation_id,boot_id=e.assignment.lease.boot_id,
            work=work,assignment_epoch=epoch,bounds=r.bounds))
    return e,r,commands,boundary


def test_two_limits_keep_same_original_report_and_actual_later_source_frontier():
    e,r,commands,boundary=original()
    initial=e._frame_workspace.query()
    e.receive(commands[0])
    assert r._completion_reason() is None  # The second original occurrence is still unapproved.
    held=e._frame_workspace.query()
    e.receive(commands[0]);assert e._frame_workspace.query()==held
    e.receive(commands[1])
    facts=completion_satisfactions(r)
    assert len(facts)==2 and facts[0]['satisfaction_id']<facts[1]['satisfaction_id']
    later=thaw_json(boundary);later['coverage']['through']=2
    later['cursor'].update(next_sequence=2,offset={'row':2})
    validate_satisfaction_boundary(r,[later])
    assert facts[0]['boundary_frontier']['inputs'][0]['coverage']['through']==1
    work,epoch=r._work_binding
    from demiflow.execution.contracts.local_boundary import COMPLETED_BOUNDARY_MEDIA
    done=make('WorkCompletion',schema='demiflow.work_completion.v4',action_id=e.assignment.action_id,
        plan_id=e.assignment.plan_id,plan_revision=e.assignment.plan_revision,work_id=work.work_id,
        stage_id=work.stage_id,partition_id=work.partition_id,assignment_epoch=epoch,
        completion_reason='terminal_satisfied',source_window_usage=(),work_satisfactions=facts,
        boundary_ref=make('ArtifactRef',media_type=COMPLETED_BOUNDARY_MEDIA))
    from demiflow.execution.contracts.dataflow_codec import encode_wire,decode_wire
    cold=decode_wire(encode_wire(done,type_name='WorkCompletion',bounds=r.bounds),type_name='WorkCompletion',bounds=r.bounds)
    validate_terminal_completion(r,cold)
    assert cold.work_satisfactions==facts
    bad=thaw_json(later);bad['coverage']['through']=0
    with pytest.raises(DataflowError,match='boundary progress'):
        validate_satisfaction_boundary(r,[bad])
    release_terminal_stop(r);assert e._frame_workspace.query()==initial


def test_report_mismatch_conflicting_and_late_stop_keep_prior_authority():
    e,r,commands,_=original()
    e.receive(commands[0]);held=e._frame_workspace.query()
    changed=thaw_json(commands[0]['satisfaction']);changed['affected_inputs']=commands[1]['satisfaction']['affected_inputs']
    from demiflow.execution.contracts.work_satisfaction import work_satisfaction_digest
    changed.pop('proof_digest')
    other=make_work_satisfaction(changed,bounds=r.bounds)
    command=work_satisfied_command(other,run_id=e.assignment.run_id,allocation_id=e.assignment.lease.allocation_id,
        boot_id=e.assignment.lease.boot_id,work=r._work_binding[0],assignment_epoch=r._work_binding[1],bounds=r.bounds)
    with pytest.raises(DataflowError,match='changed its original authorization'):
        e.receive(command)
    r._inputs_sealed=True
    with pytest.raises(DataflowError,match='completion boundary'):
        e.receive(commands[1])
    assert e._frame_workspace.query()==held and len(completion_satisfactions(r))==1


def test_fused_fork_closes_only_approved_edges_and_stops_source_after_both_limits():
    e,r,commands,boundary=original()
    from demiflow.execution.worker.terminal_stop import apply_authorized_closes
    source=boundary['port']['occurrence_id'];left,right=('1'*64,'2'*64)
    edges=(NS(edge_id='a'*64,producer=source,consumer=left,input_port='in'),
           NS(edge_id='b'*64,producer=source,consumer=right,input_port='in'),
           NS(edge_id='c'*64,producer='external',consumer=left,input_port='other'))
    e._node_specs={node.occurrence_id:node for node in e._graph.nodes}
    e._node_specs[source]=NS(occurrence_id=source,kind='source',kernel=NS(kind='range'))
    e._graph=NS(nodes=tuple(e._node_specs.values()),edges=edges)
    r._incoming={left:(edges[0],edges[2]),right:(edges[1],),source:()}
    r._outgoing={source:edges[:2],left:(),right:()}
    r._relational_regions={};r._active_finishes={};r._exchange={}
    r._finished_splits=set();r._closed_inputs=set();r._closed_outputs=set()
    r.partition=r._work_binding[0].partition_id
    r._flush_delivery_blocks=lambda **kw:None
    finished=set();r._finish_node=finished.add;sent=[]
    r._send=lambda *args:sent.append(args)
    r._close_inputs(left)
    assert not r._closed_inputs and not finished
    e.receive(commands[0]);apply_authorized_closes(r)
    assert r._closed_inputs=={edges[0].edge_id} and source not in finished
    assert not r._source_readers[next(iter(r._source_readers))].end_of_input
    e.receive(commands[1]);apply_authorized_closes(r)
    assert r._closed_inputs=={edges[0].edge_id,edges[1].edge_id}
    assert edges[2].edge_id not in r._closed_inputs and finished=={source}
    assert len(sent)==2
    # Exact command replay cannot emit another input stop or fabricate EOF.
    e.receive(commands[1]);apply_authorized_closes(r)
    assert len(sent)==2 and not r._source_readers[next(iter(r._source_readers))].end_of_input
