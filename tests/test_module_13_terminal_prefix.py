"""13 qualifies original terminal consumption; 12 byte-range port is a named seam."""
from copy import deepcopy
from dataclasses import asdict, replace
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.checkpoint import drained, chunk_consumed
from demiflow.execution.contracts.dataflow import (ArtifactRef, SourceCursor, WorkChunk, PartitionWork,
    WorkCompletion, ChunkFrontier, ChunkPolicy, CutRequest, DrainedDomainOutput, SourceSplit, SourceSnapshot)
from demiflow.execution.contracts.dataflow_codec import compute_chunk_work_id, compute_participant_id
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.terminal_prefix import terminal_satisfaction_digest
from test_d14_boundary_proof import fixture


def setup():
    bounds,store,graph,physical,_,_,_=fixture()
    node=replace(graph.nodes[1],kind='terminal',kernel=replace(graph.nodes[1].kernel,configuration={'sink_id':'sink'}))
    graph=replace(graph,nodes=(graph.nodes[0],node))
    domain=identity('domain');split=identity('split')
    policy=ChunkPolicy('demiflow.chunk-policy.v1',domain,tuple(n.occurrence_id for n in graph.nodes),(split,),2,1024,2,
        'durable_incremental',8192,8192,2048,1024,1024)
    physical=replace(physical,schema='demiflow.physical_dataflow.v7',chunk_policies={domain:policy},
        checkpoint_storage_bytes=8192, splits=(SourceSplit(split,graph.nodes[0].occurrence_id,{}, {'index':0},None,'local'),),
        sources=(SourceSnapshot(graph.nodes[0].occurrence_id,'range',{'count':2},True,'seek',None),),
        exchanges=(replace(physical.exchanges[0],mode='durable_incremental',chunk_domain_id=domain,storage_bytes=0),))
    start=SourceCursor(split,{'index':0},0,False,None,())
    end=replace(start,offset={'index':2},next_sequence=2)
    source=ArtifactRef(identity('input'),2,'run',identity('input'),'application/octet-stream')
    chunk=WorkChunk('demiflow.work_chunk.v1',domain,0,0,source,start,end,2,2,False)
    key=compute_chunk_work_id('action',1,'stage-c','c',domain,0,0)
    work=PartitionWork('demiflow.partition_work.v1',key,'stage-c','c',(),(source,),chunk)
    output=ArtifactRef(identity('work-output'),2,'run',identity('work-output'),'application/x-demiflow-sink-manifest-v3')
    prefix=dict(schema='demiflow.terminal_consumption.v1',action_id='action',plan_id=physical.plan_id,
        plan_revision=1,cut_id=identity('cut'),domain_id=domain,sink_id='sink',terminal_id=node.occurrence_id,
        action_kind='take',limit=1,accepted_rows=1,satisfied=True,ranges=[dict(work_id=key,
            split_ordinal=0,chunk_ordinal=0,last_in_split=False,start=0,end=1,total_rows=2,data_ref=asdict(output))])
    done=WorkCompletion('demiflow.work_completion.v3','run','action',1,'fence',physical.plan_id,1,'stage-c','c',key,
        compute_participant_id('stage-c','c',work_id=key),'allocation','boot',1,(),{}, {},(),(),{'sink':output},
        'terminal_satisfied',chunk=chunk,source_window_usage=(),terminal_stop_digest=terminal_satisfaction_digest(prefix,bounds=bounds))
    frontier=ChunkFrontier('demiflow.chunk_frontier.v1',domain,0,1,(end,),(),{key:done},False,(),1,(0,0),{})
    cut=CutRequest(identity('cut'),1,1,1,(done.participant_id,),False,schema='demiflow.dataflow_cut_request.v5',
        work_specs={key:work},work_assignments={key:('allocation','boot',1)},chunk_frontiers={domain:frontier},
        handoff_completions={key:done})
    owner=NS(_physical=physical,_store=store,_boundary_graph=lambda:graph,_last_image=None,
        _action=NS(action_id='action',declaration={'kind':'take','arguments':{'limit':1}}))
    return owner,cut,{key:done},prefix


def test_partial_terminal_proof_uses_v2_and_same_prefix_for_save_and_cold_read(monkeypatch):
    owner,cut,completions,consumption=setup()
    prefix,facts,starts,ends=drained.qualify_terminal(owner,cut,completions,consumption)
    assert prefix['prior_ack'] is None and not prefix['confirmed_work']
    assert prefix['ranges'][0]['end'] < prefix['ranges'][0]['total_rows']
    ref=ArtifactRef(identity('delta'),2,'run',identity('delta'),'application/x-demiflow-sink-manifest-v3')
    output=DrainedDomainOutput('demiflow.drained_domain_output.v2',cut.cut_id,consumption['domain_id'],'sink',
        starts,ends,ref,1,2,'terminal_satisfied',terminal_prefix=prefix)
    from demiflow.execution.outputs import drained_validation
    calls=[]
    def verify(out, original, **kw):
        assert out is output and original==facts and kw['confirmed_work']=={}
        assert kw['terminal_prefix'] is output.terminal_prefix
        calls.append(kw)
        return frozenset(work.work_id for work,_ in original)
    monkeypatch.setattr(drained_validation,'verify',verify)
    assert drained.validate(owner,output,cut,completions,store=owner._store)==frozenset(completions)
    assert drained.validate(owner,output,cut,completions,store=owner._store,confirmed=True)==frozenset(completions)
    assert len(calls)==2
    # A partial work keeps its actual source/input material; it is never a
    # whole-domain evidence-only compaction, even with another full sink.
    projection=object();digests={}
    pending=NS(drained_outputs=(output,),boundary_digests=digests)
    assert chunk_consumed.compact(owner,pending,projection)==(projection,digests)


@pytest.mark.parametrize('fault',['action','limit','scope','position','head','authorization','root'])
def test_terminal_prefix_cannot_promote_close_or_wrong_original_facts(fault):
    owner,cut,completions,prefix=setup();key=next(iter(completions))
    if fault=='action':owner._action.declaration={'kind':'collect','arguments':{'limit':1}}
    elif fault=='limit':owner._action.declaration['arguments']['limit']=2
    elif fault=='scope':prefix['plan_id']=identity('other-plan')
    elif fault=='position':prefix['ranges'][0]['chunk_ordinal']=1
    elif fault=='head':
        domain=prefix['domain_id'];cut=replace(cut,chunk_frontiers={domain:replace(cut.chunk_frontiers[domain],head_output_rows=0)})
    elif fault=='authorization':completions[key]=replace(completions[key],terminal_stop_digest=identity('unrelated-stop'))
    else:prefix['ranges'][0]['data_ref']['digest']=identity('other-root')
    with pytest.raises(DataflowError):drained.qualify_terminal(owner,cut,completions,prefix)


def test_nonzero_prefix_retains_only_needed_previous_ack_root(monkeypatch):
    from demiflow.execution.contracts.terminal_prefix import terminal_prefix_roots
    owner,cut,completions,consumption=setup()
    key=next(iter(completions));domain=consumption['domain_id']
    consumption.update(limit=2,accepted_rows=2)
    consumption['ranges'][0].update(start=1,end=2,total_rows=3)
    owner._action.declaration['arguments']['limit']=2
    cut=replace(cut,sequence=2,chunk_frontiers={domain:replace(cut.chunk_frontiers[domain],head_output_rows=2)})
    completions[key]=replace(completions[key],
        terminal_stop_digest=terminal_satisfaction_digest(consumption,bounds=owner._physical.bounds))
    prior=ArtifactRef(identity('prior-work-prefix'),1,'run',identity('prior-work-prefix'),
        'application/x-demiflow-sink-manifest-v3')
    unrelated=ArtifactRef(identity('unrelated'),1,'run',identity('unrelated'),'application/octet-stream')
    old=NS(commit_id=identity('old-commit'),cut=NS(cut_id=identity('old-cut'),sequence=1),
        contributions=(NS(work_id=key,sinks={'sink':prior}),),material_roots=(prior,unrelated))
    owner._last_image=old
    prefix,facts,starts,ends=drained.qualify_terminal(owner,cut,completions,consumption)
    roots=terminal_prefix_roots(prefix)
    assert prior in roots and unrelated not in roots and len(roots)==2
    output=DrainedDomainOutput('demiflow.drained_domain_output.v2',cut.cut_id,domain,'sink',
        starts,ends,prior,1,1,'terminal_satisfied',terminal_prefix=prefix)
    from demiflow.execution.outputs import drained_validation
    def verify(out, original, **kw):
        assert kw['confirmed_work']=={key:prior}
        assert kw['terminal_prefix']==prefix
        return frozenset()
    monkeypatch.setattr(drained_validation,'verify',verify)
    drained.validate(owner,output,cut,completions,store=owner._store)
    owner._last_image=None  # cold validation uses the exact embedded prior proof
    drained.validate(owner,output,cut,completions,store=owner._store,confirmed=True)
    owner._last_image=replace_ns=NS(**vars(old));replace_ns.material_roots=(unrelated,)
    with pytest.raises(DataflowError,match='previous ACK material roots'):
        drained.qualify_terminal(owner,cut,completions,consumption)


def test_legacy_terminal_output_stays_readable_without_recovery_authority():
    from demiflow.execution.contracts.dataflow_codec import encode_wire,decode_wire
    owner,cut,completions,consumption=setup()
    _,_,starts,ends=drained.qualify_terminal(owner,cut,completions,consumption)
    ref=next(iter(completions.values())).sinks['sink']
    old=DrainedDomainOutput('demiflow.drained_domain_output.v1',cut.cut_id,consumption['domain_id'],'sink',
        starts,ends,ref,1,2,'terminal_satisfied')
    assert decode_wire(encode_wire(old,type_name='DrainedDomainOutput',bounds=owner._physical.bounds),
        type_name='DrainedDomainOutput',bounds=owner._physical.bounds)==old
    with pytest.raises(DataflowError,match='INCOMPATIBLE_HISTORY'):
        drained.validate(owner,old,cut,completions,store=owner._store,confirmed=True)


def test_final_cut_accepts_proven_partial_stop_without_fabricating_eof(monkeypatch):
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.outputs import drained_validation
    owner,cut,completions,consumption=setup()
    cut=replace(cut,final=True)
    prefix,_,starts,ends=drained.qualify_terminal(owner,cut,completions,consumption)
    ref=next(iter(completions.values())).sinks['sink']
    output=DrainedDomainOutput('demiflow.drained_domain_output.v2',cut.cut_id,consumption['domain_id'],'sink',
        starts,ends,ref,1,2,'terminal_satisfied',terminal_prefix=prefix)
    monkeypatch.setattr(drained_validation,'verify',lambda *a,**kw:frozenset(completions))
    assert drained.validate_outputs(owner,cut,completions,(output,),store=owner._store)=={'sink':frozenset(completions)}
    owner._operator_complete=set()
    image=NS(schema='demiflow.dataflow_recovery_image.v6',cut=cut,
        chunk_frontiers=cut.chunk_frontiers,drained_outputs=(output,),source_vector=tuple(ends.values()))
    DataflowCheckpointCoordinator._validate_whole_residency(owner,image,None,recovering=True)
    assert not next(iter(cut.chunk_frontiers.values())).finished
    assert all(not cursor.end_of_input for cursor in image.source_vector)
    assert not owner._operator_complete
    with pytest.raises(DataflowError,match='exact accepted terminal prefix'):
        drained.validate_outputs(owner,cut,completions,(),store=owner._store)
    active=replace(cut,handoff_completions={})
    with pytest.raises(DataflowError,match='active computation'):
        drained.satisfied_domains(owner,active,(output,))
