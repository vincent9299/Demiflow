"""R4 post-review: actual M03 paths; explicit contract doubles and latest actual11/16 ports.

The doubles implement frozen public signatures/values. They do not replace
M03's origin authentication, graph coverage, request/retry or completion checks.
Full current-ACK/GC/cold provider integration is reported separately.
"""
from dataclasses import replace
from types import SimpleNamespace as NS
import hashlib,json
import pytest
from demiflow.execution.contracts.dataflow import PartitionWork,thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.action_driver import work_satisfaction as driver
from demiflow.execution.action_driver import downstream_satisfaction as downstream


@pytest.fixture(params=("contract", "actual"))
def codecs(request, monkeypatch):
    """Only the newly frozen 16 v3/v5 operations; actual old v2 grammar stays."""
    if request.param == "actual":
        return  # Latest16 real v3/v5 codecs, with no fixture replacement.
    from demiflow.execution.contracts import work_satisfaction as c
    make,freeze,owner,command,completion=(c.make_work_satisfaction,c.freeze_work_satisfaction,
        c.validate_work_satisfaction_owner,c.work_satisfied_command,c.validate_work_completion_satisfactions)
    def digest(value):
        from demiflow.execution.contracts.dataflow_codec import encode_wire
        return hashlib.sha256(json.dumps(thaw_json(value),sort_keys=True,separators=(',',':'),
            default=lambda work:json.loads(encode_wire(work,type_name='PartitionWork',bounds=__import__('test_runtime_v3_c').bounds()))).encode()).hexdigest()
    def new_make(value,*,bounds):
        if value['schema']!='demiflow.work_satisfaction.v3':return make(value,bounds=bounds)
        v=thaw_json(value)
        v['satisfaction_id']=digest({k:v[k] for k in ('action_id','plan_id','plan_revision','work_id',
            'assignment_epoch','kind','affected_inputs')})
        v['proof_digest']=digest({k:x for k,x in v.items() if k!='proof_digest'})
        return new_freeze(v,bounds=bounds)
    def new_freeze(value,*,bounds=None):
        if value['schema']!='demiflow.work_satisfaction.v3':return freeze(value,bounds=bounds)
        assert set(value)=={'schema','action_id','plan_id','plan_revision','work_id','assignment_epoch',
            'kind','satisfaction_id','affected_inputs','boundary_frontier','origins','demand_edges','proof_digest'}
        assert value['kind']=='downstream_satisfied'
        if value['proof_digest']!=digest({k:x for k,x in value.items() if k!='proof_digest'}):
            raise DataflowError('FENCED','changed v3 proof')
        boundary=c.freeze_boundary_frontier(value['boundary_frontier'],work_id=value['work_id'],bounds=bounds)
        ports={downstream.port_key(entry['port']) for k in ('inputs','pending_inputs') for entry in boundary[k]}
        if not {downstream.port_key(p) for p in value['affected_inputs']}<=ports:
            raise DataflowError('FENCED','missing actual boundary')
        return downstream.frozen(thaw_json(value))
    def new_owner(value,*,assignment,work,assignment_epoch,bounds):
        if value['schema']!='demiflow.work_satisfaction.v3':
            return owner(value,assignment=assignment,work=work,assignment_epoch=assignment_epoch,bounds=bounds)
        v=new_freeze(value,bounds=bounds)
        assert (v['work_id'],v['assignment_epoch'])==(work.work_id,assignment_epoch)
        assert all(v[k]==getattr(assignment,k) for k in ('action_id','plan_id','plan_revision'))
        return v
    def new_command(value,**kw):
        if value['schema']!='demiflow.work_satisfaction.v3':return command(value,**kw)
        return dict(schema='demiflow.terminal_satisfied_control.v4',kind='terminal_satisfied',
            satisfaction=thaw_json(new_freeze(value,bounds=kw['bounds'])),work_id=kw['work'].work_id,
            assignment_epoch=kw['assignment_epoch'])
    def new_completion(value,values,*,bounds):
        if value.schema!='demiflow.work_completion.v5':return completion(value,values,bounds=bounds)
        facts=tuple(new_freeze(v,bounds=bounds) for v in values)
        if value.completion_reason=='terminal_satisfied' and not facts:
            raise DataflowError('FENCED','missing original authorizations')
        for v in facts:
            if any(v[k]!=getattr(value,k) for k in ('action_id','plan_id','plan_revision','work_id','assignment_epoch')):
                raise DataflowError('FENCED','completion changed owner')
        return facts
    monkeypatch.setattr(c,'make_work_satisfaction',new_make)
    monkeypatch.setattr(c,'freeze_work_satisfaction',new_freeze)
    monkeypatch.setattr(c,'validate_work_satisfaction_owner',new_owner)
    monkeypatch.setattr(c,'work_satisfied_command',new_command)
    monkeypatch.setattr(c,'validate_work_completion_satisfactions',new_completion)


class Exchange:
    """11 public demand-port double: only registered consumers can close."""
    def __init__(self,ex):self.ex=ex;self.closed={};self.registered=set();self.old=set()
    def record_input_satisfied(self,edge_id,consumer,*,evidence=None):
        if evidence is None:self.old.add((edge_id,consumer));return
        assert (edge_id,consumer) in self.registered
        old=self.closed.get((edge_id,consumer))
        if old is not None and old!=evidence:raise DataflowError('FENCED','changed original demand')
        self.closed[edge_id,consumer]=evidence
    def output_demand_evidence(self,spec,producer):
        from demiflow.execution.exchange.streams import exchange_stream_targets
        keys=[(spec.edge_id,c) for c in exchange_stream_targets(spec,producer)]
        if any(k not in self.closed for k in keys):return None
        return downstream.frozen(downstream.merge(*(self.closed[k] for k in keys)))
    def consumers_satisfied(self,edge,consumers):return all((edge,c) in self.closed or (edge,c) in self.old for c in consumers)
    def close_satisfied_outputs(self,*args):return ()


def scenario(*,hops=1,branches=1,chunk=False):
    from test_runtime_v3_c import bounds,sha,make
    from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id,compute_chunk_work_id
    from demiflow.execution.contracts.local_boundary import checkpoint_input_id
    names=['source']+['map'+str(i) for i in range(hops-1)]+['limit'+str(i) for i in range(branches)]
    nodes={n:NS(occurrence_id=sha(n),kind='source' if n=='source' else 'transform',kernel=NS(kind='LimitOp' if n.startswith('limit') else 'map',configuration={'limit':1})) for n in names}
    chain=names[:hops];limits=names[hops:];stages={n:NS(stage_id=n,occurrences=(nodes[n].occurrence_id,),partitions=(n,)) for n in names}
    edges=[];specs=[]
    for producer,consumer in [*zip(chain,chain[1:]),*((chain[-1],n) for n in limits)]:
        edge=NS(edge_id=sha(producer+consumer),producer=nodes[producer].occurrence_id,consumer=nodes[consumer].occurrence_id,input_port='main',output_port='main')
        edges.append(edge);specs.append(NS(edge_id=edge.edge_id,routing='forward',producer_partitions=(producer,),consumer_partitions=(consumer,),route_epoch=1))
    # Each Limit has a terminal demand beyond its satisfied input.
    for n in limits:
        edges.append(NS(edge_id=sha(n+'out'),producer=nodes[n].occurrence_id,consumer=sha('terminal'+n),input_port='main',output_port='main'))
        stages[n].occurrences += (sha('terminal'+n),)
    b=bounds();works={}
    for n in names:
        w=PartitionWork('demiflow.partition_work.v1',compute_whole_work_id('action',1,n,n),n,n,
            ('e'*64,) if n=='source' else (),())
        if chunk:
            # Real original chunk DTO; graph/epoch logic does not special-case it.
            part=make('WorkChunk')
            w=replace(w,chunk=part,work_id=compute_chunk_work_id('action',1,n,n,part.domain_id,part.split_ordinal,part.chunk_ordinal))
        works[n]=w
    ex=NS(_graph=NS(action_id='action',nodes=tuple(nodes.values()),edges=tuple(edges),sources=(nodes['source'].occurrence_id,),
        terminals=tuple(sha('terminal'+n) for n in limits)),_physical=NS(plan_id='a'*64,plan_revision=1,stages=tuple(stages.values()),exchanges=tuple(specs)),
        _bounds=b,_run_id=lambda:'run',_action=NS(action_id='action'),_work_satisfactions={},_phase_work_assignments={},
        _works={w.work_id:w for w in works.values()},_endpoints={},_by_partition={},_idle=set(),_started_works={w.work_id for w in works.values()},
        _pending_completions={},_demand_frontier_requests={},_terminal_frontier_requests={},_cancelled=False,_publication_stopping=False,
        _state='running',_limit=None,_terminal_seen=0,_stopping=False)
    held=[];ex._control_residency=NS(reserve_retained=lambda *a,**kw:held.append((a,kw)))
    exchange=ex._exchange=Exchange(ex);ends={};frontiers={}
    for n,w in works.items():
        owner=('allocation-'+n,'boot-'+n,3);ex._phase_work_assignments[w.work_id]=owner
        requests=[];sent=[]
        assignment=NS(run_id='run',action_id='action',plan_id=ex._physical.plan_id,plan_revision=1,stages=(stages[n],),inputs=tuple(specs))
        end=NS(worker_identity=owner[:2],logical_worker_identity=(owner[:2],(w.work_id,3)),
            execution_view=lambda a=assignment:NS(assignment=a),request_work_frontier=lambda **kw:None,
            send_business=sent.append,flush_business=lambda:None,requests=requests,sent=sent)
        end.request_work_frontier=lambda *args, req=requests, **kw:req.append(kw)
        ends[n]=end;ex._endpoints[owner[0]]=end;ex._by_partition[n]=end
        if n=='source':
            port=dict(occurrence_id=nodes[n].occurrence_id,input_port=None)
            stream=dict(kind='source',source_id=port['occurrence_id'],split_id='e'*64,source_version='f'*64)
            coverage=dict(kind='source',through=1,complete=[])
            cursor=dict(split_id='e'*64,offset={'index':1},next_sequence=1,end_of_input=False,lease_ref=None,pending_refs=[])
        else:
            edge=next(e for e in edges if e.consumer==nodes[n].occurrence_id);spec=next(s for s in specs if s.edge_id==edge.edge_id)
            exchange.registered.add((edge.edge_id,n))
            port=dict(occurrence_id=edge.consumer,input_port='main')
            stream=dict(kind='edge',edge_id=edge.edge_id,producer_partition=spec.producer_partitions[0],target_partition=n,route_epoch=1)
            coverage=dict(kind='edge',through_route=1,blocks=[]);cursor=None
        entry=dict(input_id=checkpoint_input_id(w.work_id,port,stream),port=port,stream=stream,coverage=coverage,cursor=cursor,state_ids=[])
        frontiers[n]=dict(inputs=[entry],pending_inputs=[])
    return ex,works,ends,frontiers,nodes,held


def report(case,n,*,epoch=3):
    from demiflow.execution.contracts.work_satisfaction import make_work_satisfaction_report
    ex,works,ends,frontiers,nodes,_=case;w=works[n];end=ends[n]
    payload=make_work_satisfaction_report(dict(schema='demiflow.work_satisfaction_report.v2',action_id='action',
        plan_id=ex._physical.plan_id,plan_revision=1,work_id=w.work_id,assignment_epoch=epoch,kind='local_limit',
        occurrence_id=nodes[n].occurrence_id,limit=1,accepted_rows=1,
        satisfied_ports=[dict(occurrence_id=nodes[n].occurrence_id,input_port='main')],boundary_frontier=frontiers[n]),bounds=ex._bounds)
    event=NS(run_id='run',allocation_id=end.worker_identity[0],boot_id=end.worker_identity[1],work_id=w.work_id,assignment_epoch=epoch,payload=payload)
    return driver.accept_limit(ex,event,end,w)


def reply(case,n,*,request=None,frontier=None):
    from demiflow.execution.contracts.work_satisfaction import work_frontier_payload
    ex,works,ends,frontiers,_,_=case;w=works[n];end=ends[n]
    request=request or end.requests[-1]
    payload=work_frontier_payload(request_id=request['request_id'],boundary_frontier=frontier or frontiers[n],work_id=w.work_id,bounds=ex._bounds)
    event=NS(allocation_id=end.worker_identity[0],boot_id=end.worker_identity[1],work_id=w.work_id,assignment_epoch=3,payload=payload)
    return driver.accept_terminal_frontier(ex,event,end)


@pytest.mark.parametrize('hops',[1,2,3])
@pytest.mark.parametrize('chunk',[False,True])
def test_cross_work_shared_demand_requires_every_branch_and_flattens_multihop(codecs,hops,chunk):
    case=scenario(hops=hops,branches=2,chunk=chunk);ex,works,ends,frontiers,_,_=case
    first=report(case,'limit0')
    assert not any(e.requests for n,e in ends.items() if not n.startswith('limit'))
    second=report(case,'limit1')
    # Original Limit owners may retire before upstream frontiers arrive.
    for n in ('limit0','limit1'):
        ex._started_works.remove(works[n].work_id)
        ex._work_satisfactions.pop(works[n].work_id)
    # Complete downstream to upstream; a map has no local Limit metric.
    for n in [*reversed(['map'+str(i) for i in range(hops-1)]),'source']:
        assert len(ends[n].requests)==1
        value=reply(case,n)
        assert value['kind']=='downstream_satisfied' and 'accepted_rows' not in value
        assert {o['satisfaction']['satisfaction_id'] for o in value['origins']}=={first['satisfaction_id'],second['satisfaction_id']}
        assert all(o['satisfaction']['schema']=='demiflow.work_satisfaction.v2' for o in value['origins'])
        assert value['boundary_frontier']==downstream.frozen(frontiers[n])
        assert reply(case,n)==value
    assert len(value['demand_edges'])==hops+1


def test_unproved_bool_closure_cannot_request_a_frontier(codecs):
    case=scenario();ex,_,ends,_,_,_=case
    for s in ex._physical.exchanges:ex._exchange.record_input_satisfied(s.edge_id,s.consumer_partitions[0])
    driver.advance_terminal_frontiers(ex)
    assert not ends['source'].requests


@pytest.mark.parametrize('failure',['origin_epoch','origin_work','route','missing_branch','cycle'])
def test_driver_rechecks_11_projection_against_graph_and_original_sources(codecs,failure):
    case=scenario(branches=2);ex,works,ends,_,_,_=case
    report(case,'limit0');report(case,'limit1')
    # Take the complete frozen original table and corrupt only the public projection.
    proof=downstream.thaw_json(next(iter(ex._demand_frontier_requests.values()))['evidence'])
    if failure=='origin_epoch':proof['demand_edges'][0]['consumer_assignment_epoch']+=1
    if failure=='origin_work':proof['origins'][0]['work']=replace(proof['origins'][0]['work'],stage_id='source')
    if failure=='route':proof['demand_edges'][0]['stream']['route_epoch']+=1
    if failure=='missing_branch':proof['demand_edges']=proof['demand_edges'][:-1]
    if failure=='cycle':
        # Change the graph into a self-cycle without inventing an origin.
        s=ex._physical.stages[-1];s.occurrences=(s.occurrences[-1],)
    ex._exchange.output_demand_evidence=lambda *a:proof
    ex._demand_frontier_requests.clear()
    with pytest.raises(DataflowError):driver.advance_terminal_frontiers(ex)


def test_unknown_send_retries_same_authorization_and_cancellation_never_authorizes(codecs):
    case=scenario();ex,works,ends,_,_,held=case;report(case,'limit0')
    source=ends['source'];sent=source.sent
    def unknown(command):sent.append(command);raise DataflowError('UNKNOWN_EFFECT','original transport')
    source.send_business=unknown
    with pytest.raises(DataflowError,match='original transport'):reply(case,'source')
    original=sent[-1];before=len(held)
    source.send_business=sent.append
    value=reply(case,'source')
    assert sent[-1]==original and len(held)==before
    assert len(ex._work_satisfactions[works['source'].work_id])==1
    ex._cancelled=True
    with pytest.raises(DataflowError,match='Stopped action'):reply(case,'source')
    assert sent[-1]==original


@pytest.mark.parametrize("chunk", [False, True])
def test_frontier_conflicts_and_v5_complete_set_are_checked(codecs, chunk):
    case=scenario(chunk=chunk);ex,works,ends,frontiers,_,_=case;report(case,'limit0')
    value=reply(case,'source');work=works['source']
    completion=NS(schema='demiflow.work_completion.v5',run_id='run',work_id=work.work_id,assignment_epoch=3,
        action_id='action',plan_id=ex._physical.plan_id,plan_revision=1,completion_reason='terminal_satisfied',work_satisfactions=(value,))
    driver.validate_completion(ex,completion)
    completion.work_satisfactions=()
    with pytest.raises(DataflowError):driver.validate_completion(ex,completion)
    changed=thaw_json(frontiers['source']);changed['inputs'][0]['coverage']['through']=2
    changed['inputs'][0]['cursor'].update(next_sequence=2,offset={'index':2})
    with pytest.raises(DataflowError,match='changed the original common boundary'):reply(case,'source',frontier=changed)


def test_confirmed_channel_projection_survives_original_limit_retirement(codecs):
    case=scenario(hops=2);ex,works,ends,_,_,_=case;report(case,'limit0')
    # 11's frozen state projection is the restored authority boundary. A test
    # double stands for its current-ACK/typed-closure load, never a bare origin.
    closed=ex._exchange.closed
    ex._exchange=Exchange(ex);ex._exchange.closed=closed
    ex._exchange.registered={(s.edge_id,c) for s in ex._physical.exchanges for c in s.consumer_partitions}
    ex._started_works.remove(works['limit0'].work_id);ex._work_satisfactions.clear()
    reply(case,'map0');assert reply(case,'source')['origins']
    # No authenticated channel projection: old booleans cannot recover facts.
    ex._exchange=Exchange(ex);ex._demand_frontier_requests.clear();ex._work_satisfactions.clear()
    for s in ex._physical.exchanges:ex._exchange.old.add((s.edge_id,s.consumer_partitions[0]))
    before=len(ends['source'].requests);driver.advance_terminal_frontiers(ex)
    assert len(ends['source'].requests)==before


def test_disjoint_later_input_gets_new_identity_and_actual_later_frontier(codecs):
    from test_runtime_v3_c import sha
    from demiflow.execution.contracts.local_boundary import checkpoint_input_id
    case=scenario(branches=2);ex,works,ends,frontiers,nodes,_=case
    other=sha('other-source');ex._graph.sources+=(other,)
    source_stage=next(s for s in ex._physical.stages if s.stage_id=='source')
    source_stage.occurrences+=(other,)
    ex._graph.nodes+=(NS(occurrence_id=other,kernel=NS(kind='map',configuration={})),)
    ex._graph.edges[1].producer=other
    work=works['source']=replace(works['source'],source_split_ids=('e'*64,'d'*64))
    ex._works[work.work_id]=work
    entry=thaw_json(frontiers['source']['inputs'][0]);entry['port']['occurrence_id']=other
    entry['stream'].update(source_id=other,split_id='d'*64);entry['cursor']['split_id']='d'*64
    entry['input_id']=checkpoint_input_id(work.work_id,entry['port'],entry['stream'])
    frontiers['source']['inputs'].append(entry)
    frontiers['source']['inputs'].sort(key=lambda e:e['input_id'])
    report(case,'limit0');first=reply(case,'source')
    assert len(first['affected_inputs'])==1
    report(case,'limit1')
    later=thaw_json(frontiers['source'])
    for item in later['inputs']:
        if item['port']['occurrence_id']==other:
            item['coverage']['through']=2;item['cursor'].update(next_sequence=2,offset={'index':2})
    second=reply(case,'source',frontier=later)
    assert first['satisfaction_id']!=second['satisfaction_id']
    assert not {downstream.port_key(p) for p in first['affected_inputs']}&{downstream.port_key(p) for p in second['affected_inputs']}
    assert len(ex._work_satisfactions[work.work_id])==2
    assert first['boundary_frontier']!=second['boundary_frontier']


def test_real_local_event_identity_is_checked_before_demand_recording(codecs):
    case=scenario();ex,works,ends,_,_,_=case
    work=works['limit0'];owner=ex._phase_work_assignments[work.work_id]
    ex._phase_work_assignments[work.work_id]=(owner[0],owner[1],owner[2]+1)
    with pytest.raises(DataflowError,match='original dispatched owner'):report(case,'limit0')
    assert not ex._exchange.closed and not ends['source'].requests


def test_unknown_frontier_request_keeps_identity_and_timeout_preserves_holds(codecs):
    case=scenario();ex,_,ends,_,_,held=case;source=ends['source'];requests=source.requests
    def unknown(**kw):requests.append(kw);raise DataflowError('UNKNOWN_EFFECT','lost frontier receipt')
    source.request_work_frontier=unknown
    with pytest.raises(DataflowError,match='lost frontier receipt'):report(case,'limit0')
    first=requests[0];count=len(held)
    source.request_work_frontier=lambda **kw:requests.append(kw)
    driver.advance_terminal_frontiers(ex)
    assert requests==[first,first] and len(held)==count
    pending=next(iter(ex._demand_frontier_requests.values()))
    ex._cancelled=True;driver.advance_terminal_frontiers(ex)
    assert ex._demand_frontier_requests and pending.get('authorized') is None
    assert not source.sent


@pytest.mark.parametrize('unknown',[False,True])
def test_v5_control_retained_proof_consumes_owner_grammar_and_counts_r4(monkeypatch,unknown):
    from demiflow.execution.action_driver.control_residency import driver_control_retained_bound
    from demiflow.execution.contracts import completion_bounds
    from test_d14_boundary_proof import fixture
    b,_,graph,physical,_,_,_=fixture()
    # The finite/unknown owner result is an explicit boundary double.
    # M03 still computes the actual graph and
    # original work/registry residency and propagates unknown without IO.
    calls=[]
    def bound(limits,*,schema):
        calls.append((limits,schema))
        assert schema=='demiflow.work_completion.v5'
        return None if unknown else completion_bounds.CompletionFormatBound(8192,16384,131072,131072)
    monkeypatch.setattr(completion_bounds,'work_completion_format_bound',bound)
    ordinary=driver_control_retained_bound(graph,physical,bounds=b)
    graph=replace(graph,nodes=(replace(graph.nodes[0],kernel=replace(graph.nodes[0].kernel,kind='LimitOp',configuration={'limit':1})),*graph.nodes[1:]))
    r4=driver_control_retained_bound(graph,physical,bounds=b)
    assert calls
    if unknown:assert ordinary is None and r4 is None
    else:
        assert 0 < ordinary < 2**63
        # Current exact natural-frontier grammar covers this Limit layout.
        # The unknown owner case above must still refuse both projections.
        assert ordinary <= r4 < 2**63


def test_unstarted_local_limit_cannot_mint_a_demand_origin(codecs):
    case=scenario();ex,works,ends,_,_,_=case
    ex._started_works.remove(works['limit0'].work_id)
    with pytest.raises(DataflowError,match='original started work'):report(case,'limit0')
    assert not ex._exchange.closed and not ends['source'].requests


def test_bounded_graph_walk_handles_deep_shared_paths_and_rejects_cycles():
    calls=[]
    def expand(i):
        calls.append(i)
        return ({'origin'},None) if i==2500 else (None,[i+1,i+1])
    assert downstream.walk(0,lambda i:i,expand,lambda parts:set().union(*parts))=={'origin'}
    assert len(calls)==2501
    with pytest.raises(DataflowError,match='circular'):
        downstream.walk(0,lambda i:i,lambda i:(None,[(i+1)%2]),lambda parts:None)


def test_actual_11_typed_demand_and_same_cut_cold_projection(codecs,tmp_path):
    """Real03/11/14 typed work IO;13 ACK is a double,16 is parameterized."""
    from dataclasses import asdict
    from test_runtime_v3_c import make,sha
    from test_runtime_v3_artifact_accounting import store_fixture
    from test_whole_channel_completion import _services,_cut,_completion
    from demiflow.execution.exchange.deliveries import DeliveryExchange
    from demiflow.execution.exchange import dataflow_channels as channels
    from demiflow.execution.contracts.dataflow import CutContribution
    with store_fixture(tmp_path) as (_,store,_):
        case=scenario(hops=2);ex,works,ends,_,_,_=case
        specs=tuple(make('ExchangeSpec',edge_id=s.edge_id,channel_id='channel-'+str(i),
            producer_partitions=s.producer_partitions,consumer_partitions=s.consumer_partitions,
            route_epoch=s.route_epoch,mode='memory_incremental',routing=s.routing) for i,s in enumerate(ex._physical.exchanges))
        stages=tuple(make('StageSpec',stage_id=s.stage_id,occurrences=s.occurrences,partitions=s.partitions) for s in ex._physical.stages)
        ex._physical=make('PhysicalDataflow',plan_id=ex._physical.plan_id,plan_revision=1,stages=stages,exchanges=specs,bounds=ex._bounds)
        ex._physical=replace(ex._physical,policy=replace(ex._physical.policy,store_id=store.store_id))
        ex._store=store
        ex._exchange=DeliveryExchange(bounds=ex._bounds,physical=ex._physical,store=store)
        report(case,'limit0');reply(case,'map0')
        proof=downstream.typed_evidence(ex,ex._exchange.output_demand_evidence(specs[0],'source'))
        assert proof and all(type(o['work']) is PartitionWork for o in proof['origins'])
        state=channels.open_channels(specs,services=_services(store))
        state.record_demand_evidence(proof)
        complete=_completion(ex._physical,{},partition='limit0');cut=_cut(complete)
        refs=channels.snapshot_channels(state,cut=cut,store=store)
        contribution=CutContribution(cut.cut_id,complete.participant_id,'boot',(),{},
            {k:asdict(ref) for k,ref in refs.items()},(),(),{},False,
            schema='demiflow.dataflow_cut_contribution.v4',work_id=works['limit0'].work_id,
            allocation_id='allocation-limit0',assignment_epoch=3)
        image=NS(contributions=(contribution,),material_roots=tuple(refs.values()),cut=cut)
        ex._restore_image=image;ex._checkpoint=NS(is_latest_image=lambda actual:actual is image)
        ex._exchange=DeliveryExchange(bounds=ex._bounds,physical=ex._physical,store=store)
        downstream.restore_demands(ex)
        assert downstream.typed_evidence(ex,ex._exchange.output_demand_evidence(specs[0],'source'))==proof
        ex._demand_frontier_requests.clear();ex._work_satisfactions.clear()
        # The resumed Limit needs current assignment authority, while the
        # original proof which stopped its producer must remain byte-for-byte.
        ex._started_works={works['limit0'].work_id}
        ex._phase_work_assignments[works['limit0'].work_id]=(*ends['limit0'].worker_identity,4)
        fresh=report(case,'limit0',epoch=4)
        assert fresh['assignment_epoch']==4
        assert downstream.typed_evidence(ex,ex._exchange.output_demand_evidence(specs[0],'source'))==proof
        ex._started_works={works['source'].work_id}
        driver.advance_terminal_frontiers(ex)
        assert downstream.typed_evidence(ex,reply(case,'source'))['origins']==proof['origins']
        image.material_roots=()
        with pytest.raises(DataflowError,match='ACK'):downstream.restore_demands(ex)
        image.material_roots=tuple(refs.values());ex._checkpoint.is_latest_image=lambda actual:False
        with pytest.raises(DataflowError,match='current ACK'):downstream.restore_demands(ex)


def test_authorization_does_not_retire_paid_calls_outputs_or_capture(codecs):
    case=scenario();ex,works,ends,frontiers,_,_=case
    original_capture=ex._capture_round=object()
    live_holds={'call':object(),'output':object(),'native':object()}
    ex._test_original_holds=live_holds.copy()
    report(case,'limit0');value=reply(case,'source')
    assert ex._capture_round is original_capture and ex._test_original_holds==live_holds
    assert not ex._pending_completions
    assert value['boundary_frontier']['inputs'][0]['cursor']['end_of_input'] is False
    assert all(command['kind']!='work_finished' for command in ends['source'].sent)


def test_restore_combines_current_cut_before_idempotent_reinstall(codecs,monkeypatch):
    from demiflow.execution.exchange import dataflow_channels
    case=scenario(branches=2);ex,_,_,_,_,_=case
    report(case,'limit0');report(case,'limit1')
    proofs=tuple(ex._exchange.closed.values())
    whole=downstream.frozen(downstream.merge(*proofs))
    ex._exchange.closed={key:whole for key in ex._exchange.closed}
    image=NS(contributions=(0,1),material_roots=('current-ACK-root',))
    ex._store=object();ex._restore_image=image;ex._checkpoint=NS(is_latest_image=lambda actual:actual is image)
    def project(contribution,*,physical,store,bounds,material_roots):
        assert physical is ex._physical and store is ex._store and material_roots==image.material_roots
        return proofs[contribution]
    monkeypatch.setattr(dataflow_channels,'read_cut_demand_evidence',project)
    downstream.restore_demands(ex);downstream.restore_demands(ex)
    assert all(value==whole for value in ex._exchange.closed.values())


def test_original_compiler_keeps_stateful_limit_out_of_independent_chunk_domain():
    """Use actual lowering and placement; a chunk carrier alone proves no plan."""
    from demiflow import data
    from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileAction, CompileInputs
    from demiflow.planning.dataflow_compile import lower_action
    from demiflow.planning.dataflow_place import partition_stages
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    def compiled(dataset):
        request = CompileAction(kind='take_all', source=dataset._source, plan=dataset._plan,
            arguments={'max_rows': 1000000, 'max_bytes': 1024**3}, action_id='r4-chunk-placement')
        policy, bounds = resolve_runtime_policy({}, {}, provider='local')
        graph = lower_action(request, bounds=bounds, inputs=CompileInputs()).graph
        return graph, partition_stages(graph, policy=policy, bounds=bounds), policy, bounds
    from demiflow.planning.dataflow_chunks import _linear_source_domains
    from demiflow.planning.dataflow_place import _independent_row_work
    dataset = data.range(8).select_columns(['id'])
    for limit in (False, True):
        graph, stages, _, _ = compiled(dataset=dataset.limit(1) if limit else dataset)
        source = graph.sources[0]
        snapshots = (NS(source_id=source, finite=True, replay='seek'),)
        splits = (NS(source_id=source, required_domain='original-source-domain'),)
        paths = _linear_source_domains(graph, stages, snapshots, splits,
                                       {source: 'original-source-domain'})
        if limit:
            node = next(n for n in graph.nodes if n.kernel.kind == 'LimitOp')
            assert not _independent_row_work(node)
            assert paths == ()
        else:
            assert len(paths) == 1
            assert paths[0][0] == source and paths[0][-1] in graph.terminals


def test_v5_original_whole_completion_ingress_uses_actual_codec_and_prepaid_owner():
    from test_runtime_v3_action_driver_m03 import test_whole_completion_can_share_original_pending_map_with_inline_chunk
    test_whole_completion_can_share_original_pending_map_with_inline_chunk(schema='demiflow.work_completion.v5')


def test_actual09_accepts_original03_authority_and_rechecks_reported_frontier():
    """Real03/09/16 control and completion codecs; no worker transport/process."""
    from threading import Condition
    from demiflow.execution.worker.terminal_stop import (
        receive_terminal_stop, completion_satisfactions, release_terminal_stop,
        validate_terminal_completion, validate_satisfaction_boundary)
    from demiflow.execution.worker.frame_workspace import FrameWorkspace
    from demiflow.execution.contracts.dataflow_codec import encode_wire, decode_wire
    from demiflow.execution.contracts.local_boundary import COMPLETED_BOUNDARY_MEDIA
    from test_runtime_v3_c import make
    case=scenario(hops=2,branches=2);ex,works,ends,frontiers,nodes,_=case
    report(case,'limit0');report(case,'limit1');value=reply(case,'map0')
    work=works['map0'];end=ends['map0'];command=end.sent[-1]
    assignment=end.execution_view().assignment
    assignment.bounds=ex._bounds
    assignment.lease=NS(allocation_id=end.worker_identity[0],boot_id=end.worker_identity[1])
    input_specs=tuple(s for s in ex._physical.exchanges if work.partition_id in s.consumer_partitions)
    frame=FrameWorkspace(ex._bounds.max_resident_bytes,lambda _:None)
    executor=NS(assignment=assignment,_physical=ex._physical,_graph=ex._graph,
        _work_binding=(work,3),_frame_workspace=frame,_input_specs=input_specs)
    runner=NS(e=executor,bounds=ex._bounds,_work_binding=executor._work_binding,
        _condition=Condition(),_wake_generation=0,_frontier_requests={},_metrics={},
        _closed_inputs=set(),_source_splits=(),_source_readers={})
    initial=frame.query()
    with pytest.raises(DataflowError,match='actual reported frontier'):
        receive_terminal_stop(runner,command)
    assert frame.query()==initial
    fixed_reply=next(item['reply'] for item in ex._demand_frontier_requests.values()
        if item['command']['work_id']==work.work_id)
    runner._frontier_requests={'original':(None,NS(payload=fixed_reply),0)}
    receive_terminal_stop(runner,command)
    held=frame.query();assert held<initial
    receive_terminal_stop(runner,command)
    assert frame.query()==held and runner._wake_generation==1
    facts=completion_satisfactions(runner);assert facts==(value,)
    done=make('WorkCompletion',schema='demiflow.work_completion.v5',run_id='run',action_id='action',
        plan_id=ex._physical.plan_id,plan_revision=1,work_id=work.work_id,stage_id=work.stage_id,
        partition_id=work.partition_id,assignment_epoch=3,allocation_id=end.worker_identity[0],
        boot_id=end.worker_identity[1],completion_reason='terminal_satisfied',source_window_usage=(),
        work_satisfactions=facts,boundary_ref=make('ArtifactRef',media_type=COMPLETED_BOUNDARY_MEDIA))
    cold=decode_wire(encode_wire(done,type_name='WorkCompletion',bounds=ex._bounds),
        type_name='WorkCompletion',bounds=ex._bounds)
    validate_terminal_completion(runner,cold);driver.validate_completion(ex,cold)
    validate_satisfaction_boundary(runner,frontiers['map0']['inputs'])
    release_terminal_stop(runner)
    assert frame.query()==initial
