"""R4: real 13/16 graph, original cut/epoch, frontier, roots and cold wire checks.

The sealed graph and store are explicit component fixtures, not evidence of
physical 03/09 execution or a real native ACK. Native save/GC/cold is separate.
"""
from copy import deepcopy, copy
from dataclasses import replace, asdict
from types import SimpleNamespace as NS
import json

import pytest

from demiflow.execution.checkpoint import downstream_satisfaction as downstream, satisfaction
from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator as Coordinator
from demiflow.execution.contracts import work_satisfaction as ws, dataflow_codec as codec
from demiflow.execution.contracts.dataflow import PartitionWork, SourceCursor, WorkChunk, ArtifactRef, CutRequest, thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.contracts.local_boundary import checkpoint_input_id
from demiflow.execution.contracts.checkpoint import cursor_json


@pytest.fixture
def r4_provider():
    """Actual 16 producer, with original typed work projected by its public codec."""
    def seal(value, *, bounds):
        def plain(item):
            if type(item) is PartitionWork:
                return json.loads(codec.encode_wire(item,type_name='PartitionWork',bounds=bounds))['payload']
            if hasattr(item,'items'):return {k:plain(v) for k,v in item.items()}
            if isinstance(item,(list,tuple)):return [plain(v) for v in item]
            return item
        value=plain(value)
        value.pop('proof_digest',None)
        value['demand_edges'].sort(key=lambda r:(*(r['stream'][k] for k in
            ('edge_id','producer_partition','target_partition','route_epoch')),
            r['consumer_work']['work_id'],r['consumer_assignment_epoch']))
        return ws.make_work_satisfaction(value,bounds=bounds)
    return seal


@pytest.fixture
def source_stop_format(monkeypatch):
    """R4 source-boundary codec seam while 16 still insists on actual EOF.

    Only the newly allowed directed-stop reason uses this boundary. The full
    v5 facts, non-EOF cursor and original fields run through real 16; no EOF,
    root, assignment, ACK or 13 decision is supplied by this fixture.
    """
    original_encode,original_decode=codec.encode_wire,codec.decode_wire
    source_media='application/vnd.demiflow.completed_source_boundary.v1'
    ordinary_media='application/vnd.demiflow.completed_boundary.v1'
    def encode(value,*,type_name,bounds):
        if type_name!='WorkCompletion' or value.boundary_ref is None or value.boundary_ref.media_type!=source_media or all(c.end_of_input for c in value.sources):
            return original_encode(value,type_name=type_name,bounds=bounds)
        surrogate=replace(value,boundary_ref=replace(value.boundary_ref,media_type=ordinary_media))
        frame=json.loads(original_encode(surrogate,type_name=type_name,bounds=bounds))
        frame['payload']['boundary_ref']['media_type']=source_media
        return json.dumps(frame,separators=(',',':')).encode()
    def decode(raw,*,type_name,bounds):
        frame=json.loads(raw)
        payload=frame['payload'];ref=payload.get('boundary_ref')
        if type_name!='WorkCompletion' or not ref or ref['media_type']!=source_media or all(c['end_of_input'] for c in payload['sources']):
            return original_decode(raw,type_name=type_name,bounds=bounds)
        ref['media_type']=ordinary_media
        value=original_decode(json.dumps(frame).encode(),type_name=type_name,bounds=bounds)
        object.__setattr__(value,'boundary_ref',replace(value.boundary_ref,media_type=source_media))
        return value
    monkeypatch.setattr(codec,'encode_wire',encode)
    monkeypatch.setattr(codec,'decode_wire',decode)


def scenario(seal, *, branches=1, hops=1, chunk=False):
    from test_runtime_v3_c import make
    from test_module_13_input_gap_contracts import FakeStore
    from test_work_completion_contract import completion
    store=FakeStore()
    names=['s']+(['m'] if hops==2 else [])+['c'+str(i) for i in range(branches)]
    limits=names[-branches:]
    nodes=tuple(make('GraphNode',occurrence_id=identity(n),kind='source' if n=='s' else 'transform',
        kernel=make('KernelSpec',kind='LimitOp' if n in limits else 'map',configuration={'limit':1} if n in limits else {})) for n in names)
    links=([('s','m')] if hops==2 else [])+[(names[-branches-1],n) for n in limits]
    edges=tuple(make('GraphEdge',edge_id=identity([a,b]),producer=identity(a),consumer=identity(b),input_port='main') for a,b in links)
    graph=make('DataflowGraph',action_id='action',nodes=nodes,edges=edges,terminals=(nodes[-1].occurrence_id,))
    stages=tuple(make('StageSpec',stage_id='stage-'+n,occurrences=(identity(n),),partitions=(n,)) for n in names)
    specs=tuple(make('ExchangeSpec',edge_id=e.edge_id,channel_id=identity(['channel',a,b]),
        producer_partitions=(a,),consumer_partitions=(b,),routing='forward',route_epoch=1) for (a,b),e in zip(links,edges))
    from test_runtime_v3_d import make_bounds
    bounds=replace(make_bounds(),max_resident_bytes=16*1024**2,max_control_bytes=2*1024**2,max_depth=32)
    physical=make('PhysicalDataflow',stages=stages,exchanges=specs,plan_revision=1,bounds=bounds)
    class FixtureCoordinator(Coordinator):
        pass
    owner=object.__new__(FixtureCoordinator)
    owner._physical,owner._store,owner._last_image,owner._pending=physical,store,None,{}
    owner._boundary_graph=lambda **kw:graph
    owner._action=NS(action_id='action',declaration={'kind':'collect','arguments':{}},
        context=NS(ref=NS(run_id='run'),attempt=1,check_stop=lambda:None))
    owner._fence='fence'; owner._operator_complete=set()
    split=identity('split');cursor=SourceCursor(split,{'index':1},1,False,None,())
    source_ref=store.put(iter((b'input',)),max_bytes=5,media_type='application/octet-stream')
    workchunk=WorkChunk('demiflow.work_chunk.v1',identity('domain'),0,0,source_ref,
        replace(cursor,offset={'index':0},next_sequence=0),cursor,1,5,False) if chunk else None
    works={n:PartitionWork('demiflow.partition_work.v1',
        codec.compute_whole_work_id('action',1,'stage-'+n,n) if not chunk else
        codec.compute_chunk_work_id('action',1,'stage-'+n,n,workchunk.domain_id,0,0),
        'stage-'+n,n,(split,) if n=='s' and not chunk else (), (source_ref,) if chunk else (),workchunk) for n in names}
    port={'occurrence_id':identity('s'),'input_port':None}
    stream={'kind':'source','source_id':identity('s'),'split_id':split,'source_version':identity('source-version')}
    entry=dict(input_id=checkpoint_input_id(works['s'].work_id,port,stream),port=port,stream=stream,
        coverage=dict(kind='source',through=1,complete=[]),cursor=cursor_json(cursor),state_ids=[])
    if chunk:
        # Chunk stop's physical input is its reliable original finite stream.
        ingress=make('GraphEdge',edge_id=identity('ingress'),producer=identity('upstream'),consumer=identity('s'),input_port='main')
        graph=replace(graph,edges=(ingress,*graph.edges))
        spec=replace(specs[0],edge_id=ingress.edge_id,channel_id=identity('ingress-channel'),producer_partitions=('upstream',),consumer_partitions=('s',))
        from demiflow.execution.contracts.dataflow import ChunkPolicy,SourceSplit
        policy=ChunkPolicy('demiflow.chunk-policy.v1',workchunk.domain_id,(identity('upstream'),*(n.occurrence_id for n in nodes)),(split,),
            2,1024,2,'durable_incremental',8192,8192,2048,1024,1024)
        owner._physical=physical=replace(physical,schema='demiflow.physical_dataflow.v7',
            stages=(make('StageSpec',stage_id='stage-upstream',occurrences=(identity('upstream'),),partitions=('upstream',)),*stages),
            splits=(SourceSplit(split,identity('upstream'),{}, {'index':0},None,'local'),),
            exchanges=tuple(replace(e,mode='durable_incremental',chunk_domain_id=policy.domain_id) for e in (spec,*specs)),
            checkpoint_storage_bytes=8192,chunk_policies={policy.domain_id:policy})
        port=dict(occurrence_id=identity('s'),input_port='main')
        stream=dict(kind='edge',edge_id=ingress.edge_id,producer_partition='upstream',target_partition='s',route_epoch=1)
        entry=dict(input_id=checkpoint_input_id(works['s'].work_id,port,stream),port=port,stream=stream,
            coverage=dict(kind='finite',manifest_ref=asdict(source_ref),ranges=[[0,1]]),cursor=None,state_ids=[])
    origins=[]
    for n in limits:
        local=ws.make_work_satisfaction(dict(schema='demiflow.work_satisfaction.v2',kind='local_limit',
            action_id='action',plan_id=physical.plan_id,plan_revision=1,work_id=works[n].work_id,assignment_epoch=3,
            occurrence_id=identity(n),limit=1,accepted_rows=1,satisfied_ports=[dict(occurrence_id=identity(n),input_port='main')],
            affected_inputs=[],boundary_frontier=dict(inputs=[],pending_inputs=[])),bounds=bounds)
        origins.append(dict(run_id='run',allocation_id='allocation-'+n,boot_id='boot-'+n,work=works[n],satisfaction=local))
    origins.sort(key=lambda o:o['satisfaction']['satisfaction_id'])
    rows=[]
    for (a,b),edge in zip(links,edges):
        ids=sorted(o['satisfaction']['satisfaction_id'] for o in origins if b=='m' or o['work']==works[b])
        rows.append(dict(stream=dict(kind='edge',edge_id=edge.edge_id,producer_partition=a,target_partition=b,route_epoch=1),
            consumer_work=works[b],consumer_assignment_epoch=3,origin_ids=ids))
    facts=seal(dict(schema='demiflow.work_satisfaction.v3',kind='downstream_satisfied',action_id='action',plan_id=physical.plan_id,
        plan_revision=1,work_id=works['s'].work_id,assignment_epoch=3,affected_inputs=[port],
        boundary_frontier=dict(inputs=[entry],pending_inputs=[]),origins=origins,demand_edges=rows),bounds=bounds)
    value=completion(schema='demiflow.work_completion.v5',run_id='run',action_id='action',attempt=1,fence='fence',
        plan_id=physical.plan_id,plan_revision=1,stage_id='stage-s',partition_id='s',work_id=works['s'].work_id,
        participant_id=codec.compute_participant_id('stage-s','s',**({'work_id':works['s'].work_id} if chunk else {})),
        allocation_id='allocation-s',boot_id='boot-s',assignment_epoch=3,sources=() if chunk else (cursor,),completion_reason='terminal_satisfied',
        boundary_ref=None if chunk else ArtifactRef(identity("boundary"),1,store.store_id,identity("boundary"),"application/vnd.demiflow.completed_boundary.v1"),chunk=workchunk,source_window_usage=(),work_satisfactions=(facts,))
    cut=CutRequest(identity('r4-cut'),1,1,1,tuple(codec.compute_participant_id(w.stage_id,w.partition_id,
        **({'work_id':w.work_id} if chunk else {})) for w in works.values()),True,
        schema='demiflow.dataflow_cut_request.v5' if chunk else 'demiflow.dataflow_cut_request.v4',
        work_specs={w.work_id:w for w in works.values()},
        work_assignments={w.work_id:('allocation-'+n,'boot-'+n,3) for n,w in works.items()},
        chunk_frontiers={},handoff_completions={})
    return owner,cut,value,graph,facts,entry


@pytest.mark.parametrize('chunk',[False,True],ids=['whole','chunk'])
@pytest.mark.parametrize('branches,hops',[(1,1),(2,1),(2,2)])
def test_original_flat_proof_roundtrip_and_later_real_frontier(r4_provider,chunk,branches,hops):
    owner,cut,value,graph,fact,entry=scenario(r4_provider,branches=branches,hops=hops,chunk=chunk)
    assert owner._validate_completion_owner(cut,value) is value
    assert downstream.validate(owner,value,fact,graph,cut=cut)==fact
    raw=codec.encode_wire(value,type_name='WorkCompletion',bounds=owner._physical.bounds)
    cold=codec.decode_wire(raw,type_name='WorkCompletion',bounds=owner._physical.bounds)
    assert satisfaction.validate(owner,cold)==(fact,)
    later=deepcopy(entry)
    if not chunk:later['coverage']['through']=2
    satisfaction.validate_boundary(owner,cold,dict(inputs=[later],pending_inputs=[]))
    if not chunk:
        assert not value.sources[0].end_of_input
        assert satisfaction.satisfied_source_splits(cold)=={value.sources[0].split_id}
    with pytest.raises(DataflowError):satisfaction.validate(owner,cold,prefix={'not':'an action take'})


@pytest.mark.parametrize('fault',['missing-branch','route','epoch','origin-run','origin-work','limit','unused-origin','missing-frontier','same-cut-epoch','same-cut-birth','failed-completion','rewritten-digest','later-boundary-behind'])
def test_r4_wrong_authority_and_incomplete_demand_never_stop(r4_provider,fault):
    owner,cut,value,graph,fact,entry=scenario(r4_provider,branches=2,hops=2)
    changed=thaw_json(fact)
    if fault=='missing-branch':changed['demand_edges'].pop()
    elif fault=='route':changed['demand_edges'][0]['stream']['route_epoch']+=1
    elif fault=='epoch':changed['demand_edges'][0]['consumer_assignment_epoch']+=1
    elif fault=='origin-run':changed['origins'][0]['run_id']='foreign'
    elif fault=='origin-work':changed['origins'][0]['work']=changed['origins'][1]['work']
    elif fault=='limit':
        graph=replace(graph,nodes=tuple(replace(n,kernel=replace(n.kernel,configuration={'limit':2})) if n.kernel.kind=='LimitOp' else n for n in graph.nodes))
        owner._boundary_graph=lambda **kw:graph
    elif fault=='unused-origin':changed['demand_edges'][0]['origin_ids']=changed['demand_edges'][0]['origin_ids'][:1]
    elif fault=='missing-frontier':changed['boundary_frontier']['inputs']=[]
    elif fault in ('same-cut-epoch','same-cut-birth'):
        key=next(k for k in cut.work_specs if k!=value.work_id)
        a,b,e=cut.work_assignments[key];cut=replace(cut,work_assignments={**cut.work_assignments,key:(a+'bad',b,e) if fault=='same-cut-birth' else (a,b,e+1)})
        # Same-cut birth checks apply to original Limit reporters, not intermediary rows.
        if fault=='same-cut-birth':
            original=downstream.work_value(changed['origins'][0]['work'],bounds=owner._physical.bounds)
            a,b,e=cut.work_assignments[original.work_id];cut=replace(cut,work_assignments={**cut.work_assignments,original.work_id:(a+'bad',b,e)})
    elif fault=='failed-completion':object.__setattr__(value,'completion_reason','cancelled')
    elif fault=='rewritten-digest':changed['assignment_epoch']+=1
    with pytest.raises(DataflowError):
        facts=changed if fault=='rewritten-digest' else r4_provider(changed,bounds=owner._physical.bounds)
        object.__setattr__(value,'work_satisfactions',(facts,))
        owner._validate_completion_owner(cut,value)
        if fault=='later-boundary-behind':
            behind=deepcopy(entry);behind['coverage']['through']=0
            satisfaction.validate_boundary(owner,value,dict(inputs=[behind],pending_inputs=[]))


def test_retired_origins_keep_their_original_epoch_and_same_cut_completion_matches(r4_provider):
    owner,cut,value,graph,fact,entry=scenario(r4_provider)
    origin=downstream.work_value(fact['origins'][0]['work'],bounds=owner._physical.bounds)
    original=fact['origins'][0]
    received=copy(value)
    for key,item in dict(run_id=original['run_id'],allocation_id=original['allocation_id'],boot_id=original['boot_id'],assignment_epoch=3,work_satisfactions=(ws.freeze_work_satisfaction(original['satisfaction'],bounds=owner._physical.bounds),)).items():object.__setattr__(received,key,item)
    downstream.validate(owner,value,fact,graph,cut=cut,completions={origin.work_id:received})
    object.__setattr__(received,'assignment_epoch',4)
    with pytest.raises(DataflowError,match='same-cut completion'):
        downstream.validate(owner,value,fact,graph,cut=cut,completions={origin.work_id:received})
    cut=replace(cut,participants=(value.participant_id,),work_specs={value.work_id:cut.work_specs[value.work_id]},work_assignments={value.work_id:cut.work_assignments[value.work_id]})
    assert downstream.validate(owner,value,fact,graph,cut=cut)==fact


def test_stop_checks_cancellation_and_original_control_budget(r4_provider):
    owner,cut,value,graph,fact,entry=scenario(r4_provider)
    def stop():raise TimeoutError('original deadline')
    owner._action.context.check_stop=stop
    with pytest.raises(TimeoutError,match='original deadline'):downstream.validate(owner,value,fact,graph,cut=cut)
    owner._physical=replace(owner._physical,bounds=replace(owner._physical.bounds,max_resident_bytes=1024))
    with pytest.raises(DataflowError,match='BUDGET_EXCEEDED'):downstream.validate(owner,value,fact,graph,cut=cut)


def current_image(owner,cut,value,*,material=(),frontier=None):
    """Store the original completion; real 13 reads it through the public codec."""
    from demiflow.execution.contracts.dataflow import CutContribution,RecoveryImage,WORK_COMPLETION_MEDIA
    if frontier is not None:
        value=copy(value)
        object.__setattr__(value,'boundary_ref',replace(value.boundary_ref,media_type='application/vnd.demiflow.completed_source_boundary.v1'))
        cut=replace(cut,schema='demiflow.dataflow_cut_request.v5',chunk_frontiers={frontier.domain_id:frontier})
    raw=codec.encode_wire(value,type_name='WorkCompletion',bounds=owner._physical.bounds)
    ref=owner._store.put(iter((raw,)),max_bytes=len(raw),media_type=WORK_COMPLETION_MEDIA)
    local_ref=owner._store.put(iter((b'local-component-carrier',)),max_bytes=24,media_type='application/x-demiflow-local-boundary-v4')
    contribution=CutContribution(cut.cut_id,value.participant_id,value.boot_id,value.sources,{}, {},(),(),{},True,
        schema='demiflow.dataflow_cut_contribution.v7',work_id=value.work_id,allocation_id=value.allocation_id,
        assignment_epoch=value.assignment_epoch,completion_ref=ref,local_boundary_ref=local_ref)
    if frontier is not None:
        # The same R4 source format seam includes16's old v6 EOF-only DTO guard.
        # Preserve the original non-EOF cursor; substitute only the fixed lane.
        local_ref=replace(local_ref,media_type='application/x-demiflow-local-boundary-v3')
        object.__setattr__(contribution,'schema','demiflow.dataflow_cut_contribution.v6')
        object.__setattr__(contribution,'local_boundary_ref',local_ref)
    image=RecoveryImage(identity('current-ack'),cut,(contribution,),{},value.sources,
        schema='demiflow.dataflow_recovery_image.v7' if frontier is None else 'demiflow.dataflow_recovery_image.v6',
        completed_work={value.work_id:ref},resume_work_ids=(),chunk_frontiers={} if frontier is None else {frontier.domain_id:frontier},
        material_roots=(ref,value.boundary_ref,local_ref,*material))
    return image


def test_current_ack_holds_all_retired_origin_material_without_history(r4_provider):
    owner,cut,value,graph,fact,entry=scenario(r4_provider)
    original=downstream.work_value(fact['origins'][0]['work'],bounds=owner._physical.bounds)
    root=owner._store.put(iter((b'original-input',)),max_bytes=14,media_type='application/octet-stream')
    original=replace(original,input_refs=(root,))
    changed=thaw_json(fact)
    changed['origins'][0]['work']=original
    changed['demand_edges'][0]['consumer_work']=original
    facts=r4_provider(changed,bounds=owner._physical.bounds)
    object.__setattr__(value,'work_satisfactions',(facts,))
    cut=replace(cut,participants=(value.participant_id,),work_specs={value.work_id:cut.work_specs[value.work_id]},
        work_assignments={value.work_id:cut.work_assignments[value.work_id]})
    class NoHistory:
        def __getattr__(self,key):pytest.fail('Cold proof must not scan history or create an ACK: '+key)
    owner._action.context.journal=NoHistory()
    image=current_image(owner,cut,value)
    assert downstream.image_material(owner,image,require_roots=False)==(root,)
    with pytest.raises(DataflowError,match='current ACK omits'):
        downstream.image_material(owner,image,require_roots=True)
    image=replace(image,material_roots=(*image.material_roots,root))
    assert downstream.image_material(owner,image,require_roots=True)==(root,)
    assert downstream.image_material(owner,image,require_roots=True)==(root,)  # Exact retry.
    assert not image.source_vector[0].end_of_input


@pytest.mark.parametrize('fault',[None,'active-work','building','missing-source-stop','changed-frontier'])
def test_final_chunk_domain_requires_directed_source_stop_and_actual_drain(r4_provider,source_stop_format,fault):
    from demiflow.execution.contracts.dataflow import ChunkPolicy,ChunkFrontier,SourceSplit
    owner,cut,value,graph,fact,entry=scenario(r4_provider)
    domain=identity('domain');split=value.sources[0].split_id
    policy=ChunkPolicy('demiflow.chunk-policy.v1',domain,tuple(n.occurrence_id for n in graph.nodes),(split,),
        2,1024,2,'durable_incremental',8192,8192,2048,1024,1024)
    owner._physical=replace(owner._physical,schema='demiflow.physical_dataflow.v7',checkpoint_storage_bytes=8192,
        chunk_policies={domain:policy},splits=(SourceSplit(split,identity('s'),{}, {'index':0},None,'local'),),
        exchanges=tuple(replace(e,mode='durable_incremental',chunk_domain_id=domain) for e in owner._physical.exchanges))
    # The domain projection is read-only; its full image/typed-material checks
    # run at the surrounding commit/recovery sites, independently above.
    cut=replace(cut,participants=(value.participant_id,),work_specs={value.work_id:cut.work_specs[value.work_id]},
        work_assignments={value.work_id:cut.work_assignments[value.work_id]})
    frontier=ChunkFrontier('demiflow.chunk_frontier.v1',domain,0,0,value.sources,(),{},False,(),0,(0,0),{})
    image=current_image(owner,cut,value,frontier=frontier)
    # Typed same-cut chunk image preserves the actual unfinished source flags.
    if fault=='active-work':object.__setattr__(image,'completed_work',{})
    elif fault=='building':
        root=owner._store.put(iter((b'tail',)),max_bytes=4,media_type='application/octet-stream')
        chunk=WorkChunk('demiflow.work_chunk.v1',domain,0,0,root,replace(value.sources[0],next_sequence=0,offset={'index':0}),value.sources[0],1,4,False)
        object.__setattr__(image,'chunk_frontiers',{domain:replace(frontier,building_chunks=(chunk,))})
    elif fault=='changed-frontier':
        cursor=replace(value.sources[0],next_sequence=2,offset={'index':2})
        object.__setattr__(image,'chunk_frontiers',{domain:replace(frontier,source_cursors=(cursor,))})
    elif fault=='missing-source-stop':
        # An independently unfinished source must not be covered by this stop.
        other=identity('other-split')
        policy=replace(policy,source_split_ids=(split,other))
        owner._physical=replace(owner._physical,chunk_policies={domain:policy},splits=(*owner._physical.splits,
            SourceSplit(other,identity('s'),{}, {'index':0},None,'local')))
    if fault in ('active-work','building','changed-frontier'):
        with pytest.raises(DataflowError,match='cannot replace|actual domain frontier'):downstream.satisfied_domains(owner,image)
    else:
        assert downstream.satisfied_domains(owner,image)==(frozenset() if fault else {domain})
    assert not frontier.finished and not value.sources[0].end_of_input


def test_original_graph_cycle_cannot_authorize_directed_stop(r4_provider):
    owner,cut,value,graph,fact,entry=scenario(r4_provider,hops=2)
    edge=replace(graph.edges[0],edge_id=identity('cycle'),producer=identity('m'),consumer=identity('s'),input_port='main')
    graph=replace(graph,edges=(*graph.edges,edge))
    owner._boundary_graph=lambda **kw:graph
    owner._physical=replace(owner._physical,exchanges=(*owner._physical.exchanges,
        replace(owner._physical.exchanges[0],edge_id=edge.edge_id,channel_id=identity('cycle-channel'),
            producer_partitions=('m',),consumer_partitions=('s',))))
    changed=thaw_json(fact)
    changed['demand_edges'].append(dict(stream=dict(kind='edge',edge_id=edge.edge_id,
        producer_partition='m',target_partition='s',route_epoch=1),consumer_work=cut.work_specs[value.work_id],
        consumer_assignment_epoch=3,origin_ids=[changed['origins'][0]['satisfaction']['satisfaction_id']]))
    changed=r4_provider(changed,bounds=owner._physical.bounds)
    object.__setattr__(value,'work_satisfactions',(changed,))
    with pytest.raises(DataflowError,match='cycle'):
        owner._validate_completion_owner(cut,value)
