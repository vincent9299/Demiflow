"""Whole input projection proves original carriers without publishing a body."""
from dataclasses import asdict, replace
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow import PartitionWork, ProducerCompletion, FiniteScope
from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.exchange import dataflow_channels as channels
from demiflow.execution.exchange.deliveries import DeliveryExchange
from test_finite_boundary_proof import finite_fixture, manifest
from test_module_11_delivery_identity import original, payload_for
from test_runtime_v3_artifact_accounting import store_fixture
from test_whole_channel_completion import _put, _read, _frontier, _completion, _cut


def work_for(partition='c'):
    return PartitionWork('demiflow.partition_work.v1',
        compute_whole_work_id('action', 1, 'stage-' + partition, partition),
        'stage-' + partition, partition, (), ())


def test_complete_finite_projection_requires_all_producers_and_fixed_input_order(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        items, _ = finite_fixture(store)
        bounds, _, _, physical, _, works, _ = items
        first = replace(physical.exchanges[0], producer_partitions=('p','q'), routing='broadcast')
        second = replace(first, channel_id='second', edge_id=identity('second-edge'), scope_id='second-scope')
        physical = replace(physical, exchanges=(first, second), scopes=tuple(
            FiniteScope(s.scope_id,s.route_epoch,s.producer_partitions,'input_eoi') for s in (first,second)),
            policy=replace(physical.policy,store_id=store.store_id),
            stages=(replace(physical.stages[0],partitions=('p','q')),physical.stages[1]))
        data = manifest(store,bounds,['c','c'])
        members = tuple(ProducerCompletion(p,first.route_epoch,'succeeded',1,data) for p in ('p','q'))
        refs = [channels.seal_scope(s.scope_id,members,store=store) for s in (first,second)]
        work = works['c']
        ordered = channels.project_whole_input_refs(work,physical=physical,
            channel_refs={'second':refs[1],first.channel_id:refs[0]},store=store,bounds=bounds)
        assert ordered == tuple(refs)
        facts = channels.validate_whole_input_refs(replace(work,input_refs=ordered),physical=physical,store=store,bounds=bounds)
        assert [x[0].channel_id for x in facts] == [first.channel_id,'second']
        assert all(complete and tuple(m.partition_id for m in ms)==('p','q') for _,_,complete,ms in facts)
        assert channels.project_whole_input_refs(work,physical=physical,channel_refs={first.channel_id:refs[0],
            'second':refs[1]},store=store,bounds=bounds)==ordered
        partial = channels.seal_scope(first.scope_id,members[:1],store=store)
        for wrong in ((refs[1],refs[0]), (partial,refs[1]), (refs[0],refs[0]), (refs[0],)):
            with pytest.raises(DataflowError):
                channels.validate_whole_input_refs(replace(work,input_refs=wrong),physical=physical,store=store,bounds=bounds)
        exchange = DeliveryExchange(bounds=bounds,physical=physical,store=store)
        exchange.restore_finite(dict(zip((first.channel_id,second.channel_id),map(asdict,refs))))
        assert exchange.whole_input_refs(work)==ordered


def test_partial_park_uses_original_typed_channel_and_never_proves_finite_eoi(original):
    exchange,spec,store,_,_=original
    physical=exchange._physical; bounds=store._bounds
    assert exchange.whole_input_refs(work_for())==()  # No finite port creates no wait.
    value=payload_for(store,spec)
    state=channels.open_channels((spec,),services=SimpleNamespace(store=store,bounds=bounds,check_stop=lambda:None))
    from test_runtime_v3_x import make_record
    channels._route_record_document(make_record({'value':'one'}),spec=spec,state=state.routing,bounds=bounds)
    channels.reserve_credit(spec.channel_id,'c',rows=1,size_bytes=value['block']['encoded_bytes'],
        operation_id=value['delivery_id'],state=state)
    producer=_completion(physical,{},partition='p')
    refs=channels.snapshot_channels(state,cut=None,store=store,work_id=producer.work_id,
        frontier=_frontier(emitted=(spec.edge_id,),durable={value['delivery_id']:value}))
    completion=_completion(physical,refs,partition='p')
    bound=channels.bind_completion_channels(completion,cut=_cut(completion,route_epoch=spec.route_epoch),
        physical=physical,store=store,bounds=bounds)
    ref=bound[spec.channel_id]
    work=work_for()
    from test_module_11_delivery_identity import route
    route(original,value,parking=True,target=False)
    selected=exchange.whole_input_refs(work,parked_channels={spec.channel_id:ref})
    facts=channels.validate_whole_input_refs(replace(work,input_refs=selected),physical=physical,store=store,bounds=bounds)
    assert len(facts)==1 and facts[0][2] is False and facts[0][3]==(value,)
    assert exchange._inflight[value['delivery_id']].receiver is None and not exchange.finite_seals
    with pytest.raises(DataflowError,match='typed channel custody'): exchange.whole_input_refs(work)
    empty=channels.open_channels((spec,),services=SimpleNamespace(store=store,bounds=bounds,check_stop=lambda:None))
    empty_refs=channels.snapshot_channels(empty,cut=_cut(completion),store=store)
    with pytest.raises(DataflowError,match='omits an original parked delivery'):
        exchange.whole_input_refs(work,parked_channels=empty_refs)
    for wrong in ((ref,ref),(value['block']['artifact'],)):
        with pytest.raises(DataflowError):
            channels.validate_whole_input_refs(replace(work,input_refs=wrong),physical=physical,store=store,bounds=bounds)
    import json
    bad=json.loads(_read(store,ref)); bad['durable_deliveries'][value['delivery_id']]['target_partition']='p'
    other=_put(store,bad,ref.media_type)
    with pytest.raises(DataflowError):
        channels.validate_whole_input_refs(replace(work,input_refs=(other,)),physical=physical,store=store,bounds=bounds)


def test_finite_input_empty_success_is_complete_but_missing_or_corrupt_manifest_is_not(tmp_path):
    with store_fixture(tmp_path) as (_,store,_):
        items,_=finite_fixture(store,total=0,position=0,exact=True)
        bounds,_,_,physical,_,works,_=items; spec=physical.exchanges[0]
        data=manifest(store,bounds,[])
        member=ProducerCompletion('p',spec.route_epoch,'succeeded',-1,data)
        ref=channels.seal_scope(spec.scope_id,(member,),store=store)
        work=replace(works['c'],input_refs=(ref,))
        assert channels.validate_whole_input_refs(work,physical=physical,store=store,bounds=bounds)[0][2]
        forged=replace(member,last_sequence=0)
        other=channels.seal_scope(spec.scope_id,(forged,),store=store)
        with pytest.raises(DataflowError):
            channels.validate_whole_input_refs(replace(work,input_refs=(other,)),physical=physical,store=store,bounds=bounds)
