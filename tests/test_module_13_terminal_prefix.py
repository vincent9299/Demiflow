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


def prior_image(work_id, ref, *, extra=(), commit='old-commit', cut='old-cut'):
    """Typed previous-ACK seam, with the actual owned metadata shape."""
    from demiflow.execution.contracts.dataflow import RecoveryImage, CutContribution
    request = CutRequest(identity(cut), 1, 1, 1, (), True,
        schema='demiflow.dataflow_cut_request.v4', work_specs={}, work_assignments={},
        chunk_frontiers={}, handoff_completions={})
    contribution = CutContribution(identity('earlier-received-cut'), identity('prior-participant'),
        'boot', (), {}, {}, (), (), {'sink':ref}, False,
        schema='demiflow.dataflow_cut_contribution.v4', work_id=work_id,
        allocation_id='allocation', assignment_epoch=1)
    return RecoveryImage(identity(commit), request, (contribution,), {}, (),
        schema='demiflow.dataflow_recovery_image.v5', material_roots=(ref,*extra))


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
    def verify(out, original, *, confirmed_work, store, bounds, action_id, terminal_prefix):
        assert out is output and original==facts and confirmed_work=={}
        assert terminal_prefix is out.terminal_prefix is output.terminal_prefix
        calls.append((confirmed_work, store, bounds, action_id))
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
    old=prior_image(key,prior,extra=(unrelated,))
    owner._last_image=old
    prefix,facts,starts,ends=drained.qualify_terminal(owner,cut,completions,consumption)
    roots=terminal_prefix_roots(prefix)
    assert prior in roots and unrelated not in roots and len(roots)==2
    output=DrainedDomainOutput('demiflow.drained_domain_output.v2',cut.cut_id,domain,'sink',
        starts,ends,prior,1,1,'terminal_satisfied',terminal_prefix=prefix)
    from demiflow.execution.outputs import drained_validation
    def verify(out, original, **kw):
        assert kw['confirmed_work']=={key:prior}
        assert out.terminal_prefix==prefix
        return frozenset()
    monkeypatch.setattr(drained_validation,'verify',verify)
    drained.validate(owner,output,cut,completions,store=owner._store)
    owner._last_image=None  # cold validation uses the exact embedded prior proof
    drained.validate(owner,output,cut,completions,store=owner._store,confirmed=True)
    owner._last_image=replace(old)
    object.__setattr__(owner._last_image,'material_roots',(unrelated,))  # Deliberately corrupt the authenticated-ACK seam.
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


@pytest.mark.parametrize('change', ['domain', 'sink', 'rows'])
def test_drained_carrier_cannot_change_qualified_terminal_range(change, monkeypatch):
    from demiflow.execution.outputs import drained_validation
    owner,cut,completions,consumption=setup()
    prefix,_,starts,ends=drained.qualify_terminal(owner,cut,completions,consumption)
    ref=next(iter(completions.values())).sinks['sink']
    output=DrainedDomainOutput('demiflow.drained_domain_output.v2',cut.cut_id,consumption['domain_id'],'sink',
        starts,ends,ref,1,2,'terminal_satisfied',terminal_prefix=prefix)
    monkeypatch.setattr(drained_validation,'verify',lambda *a,**kw:pytest.fail('changed range reached byte verifier'))
    changes={'domain':dict(domain_id=identity('other-domain')), 'sink':dict(sink_id='other'), 'rows':dict(row_count=0)}
    # Both DTO rejection and coordinator cross-carrier rejection preserve the
    # original proof; neither lets a changed output reach publication.
    with pytest.raises(DataflowError):
        drained.validate(owner,replace(output,**changes[change]),cut,completions,store=owner._store)


@pytest.mark.parametrize('prior_rows',[0,1])
def test_native_terminal_preparation_and_cold_validation_use_the_same_actual_bytes(tmp_path,prior_rows):
    """Real 12 writer/reader + 13 proof + 14/15 original P; no verify substitute."""
    from contextlib import nullcontext
    from demiflow.execution.contracts.dataflow_codec import _project_payload,encode_wire,decode_wire
    from demiflow.execution.contracts.local_boundary import checkpoint_storage_key
    from demiflow.execution.outputs.terminals import TerminalSubscription
    from demiflow.execution.outputs.manifests import MANIFEST_MEDIA
    from demiflow.execution.storage.reading import read_json_artifact
    from test_module_13_native_fixture import _bound_worker
    from test_checkpoint_capture_registration import _root
    from output_v4_fixtures import write_rows
    with _bound_worker(tmp_path) as (store,service,_,original_work,_,_):
        owner,cut,completions,consumption=setup()
        owner._store=store
        action=service._action.action_id
        owner._action.action_id=action
        owner._action.declaration['arguments']['limit']=prior_rows+1
        old=next(iter(completions.values()));work=next(iter(cut.work_specs.values()))
        key=compute_chunk_work_id(action,cut.plan_revision,work.stage_id,work.partition_id,
            work.chunk.domain_id,0,0)
        work=replace(work,work_id=key)
        bounds=owner._physical.bounds
        ref=write_rows([{'x':0},{'x':1},{'x':2}],action_id=action,sink_id='sink',work=work,store=store,bounds=bounds)
        consumption.update(schema='demiflow.terminal_consumption.v2',action_id=action,accepted_rows=prior_rows+1,limit=prior_rows+1)
        consumption['ranges'][0].update(work_id=key,start=prior_rows,end=prior_rows+1,total_rows=3,data_ref=asdict(ref))
        value=replace(old,action_id=action,work_id=key,
            participant_id=compute_participant_id(work.stage_id,work.partition_id,work_id=key),sinks={'sink':ref},
            terminal_stop_digest=terminal_satisfaction_digest(consumption,bounds=bounds))
        frontier=replace(next(iter(cut.chunk_frontiers.values())),completed={key:value},head_output_rows=prior_rows+1)
        cut=replace(cut,sequence=2 if prior_rows else 1,participants=(value.participant_id,),
            work_specs={key:work},work_assignments={key:('allocation','boot',1)},
            handoff_completions={key:value},chunk_frontiers={frontier.domain_id:frontier})
        if prior_rows:
            old_ref=write_rows([{'x':0}],action_id=action,sink_id='sink',work=work,store=store,bounds=bounds)
            owner._last_image=prior_image(key,old_ref,commit='prior-ack',cut='prior-cut')
        prefix,facts,starts,ends=drained.qualify_terminal(owner,cut,{key:value},consumption)
        root=_root(service,original_work,size=1<<20,suffix='terminal-prefix')
        root['cut_id']=cut.cut_id
        native=service._journal
        storage_key=native.register_checkpoint_storage(service._fence,binding=root,bounds=store._bounds)
        sub=TerminalSubscription(bounds,None,batch_commands=nullcontext,store=store)
        try:
            manifest=read_json_artifact(store,ref,max_bytes=bounds.max_control_bytes,bounds=bounds)
            sub.append_publication(dict(work_id=key,chunk=_project_payload(work.chunk,'WorkChunk',bounds=bounds),
                manifest=manifest),work=work,action_id=action,sink_id='sink')
            sub.read_admitted(max_records=3,deadline_ms=1000)
            sub.mark_consumed(prior_rows+1)
            kwargs=dict(domain_id=frontier.domain_id,sink_id='sink',start_cursors=starts,end_cursors=ends,
                completion='terminal_satisfied',cut_id=cut.cut_id,
                confirmed_work={k:ArtifactRef(**v) for k,v in prefix['confirmed_work'].items()},terminal_prefix=prefix)
            output=sub.prepare_drained_output(**kwargs)
            assert sub.prepare_drained_output(**kwargs) is output
            assert drained.validate(owner,output,cut,{key:value},store=store)=={key}
            cold=decode_wire(encode_wire(output,type_name='DrainedDomainOutput',bounds=bounds),
                type_name='DrainedDomainOutput',bounds=bounds)
            sub.close();owner._last_image=None
            assert drained.validate(owner,cold,cut,{key:value},store=store,confirmed=True)=={key}
            # No surrogate verifier: wrong total extent is rejected by actual
            # 12 after 13 rechecks the original accepted/authorized range.
            changed=deepcopy(consumption);changed['ranges'][0]['total_rows']=4
            from demiflow.execution.contracts.terminal_prefix import qualify_terminal_prefix,terminal_member_proof
            bad_value=replace(value,terminal_stop_digest=terminal_satisfaction_digest(changed,bounds=bounds))
            bad_members={key:terminal_member_proof(work,bad_value,kind='current',bounds=bounds,
                terminal_binding={name:getattr(bad_value,name) for name in ('allocation_id','boot_id','assignment_epoch')})}
            bad_prefix=qualify_terminal_prefix(changed,prior_ack=prefix['prior_ack'],
                confirmed_work=prefix['confirmed_work'],member_proofs=bad_members,bounds=bounds)
            with pytest.raises(DataflowError,match='actual saved material'):
                drained.validate(owner,replace(cold,terminal_prefix=bad_prefix),cut,{key:bad_value},store=store,confirmed=True)
        finally:
            sub.close()
            store.for_checkpoint(storage_key).release_closure(output.data_ref,owner=cut.cut_id) if 'output' in locals() else None
            native.close_checkpoint_storage(service._fence,cut_key=storage_key,bounds=store._bounds)
