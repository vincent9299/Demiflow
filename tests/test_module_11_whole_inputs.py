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
from test_whole_channel_completion import _put, _read, _frontier, _completion, _cut, _channel, _physical


def work_for(partition='c'):
    return PartitionWork('demiflow.partition_work.v1',
        compute_whole_work_id('action', 1, 'stage-' + partition, partition),
        'stage-' + partition, partition, (), ())


@pytest.fixture(params=['completion', 'active_cut'])
def mixed_whole(tmp_path, request):
    """Original finite/parked carriers whose sealed order opposes edge sorting."""
    with store_fixture(tmp_path) as (_, store, _):
        first = replace(_channel('first', 'q', 'c', mode='finite_sealed'), edge_id='f' * 64)
        parked = replace(_channel('parked', 'p', 'c'), edge_id='8' * 64)
        last = replace(_channel('last', 'q', 'c', mode='finite_sealed'), edge_id='0' * 64)
        physical = _physical(store, tuple(FiniteScope(s.scope_id, s.route_epoch,
            s.producer_partitions, 'input_eoi') for s in (first, last)), first, parked, last)
        bounds = store._bounds
        data = manifest(store, bounds, ['c'])
        members = (ProducerCompletion('q', first.route_epoch, 'succeeded', 0, data),)
        seals = {s.channel_id: channels.seal_scope(s.scope_id, members, store=store) for s in (first, last)}
        payload = payload_for(store, parked)
        state = channels.open_channels((parked,), services=SimpleNamespace(
            store=store, bounds=bounds, check_stop=lambda: None))
        from test_runtime_v3_x import make_record
        channels._route_record_document(make_record({'value': 'one'}), spec=parked, state=state.routing, bounds=bounds)
        channels.reserve_credit(parked.channel_id, 'c', rows=1, size_bytes=payload['block']['encoded_bytes'],
            operation_id=payload['delivery_id'], state=state)
        producer = _completion(physical, {}, partition='p')
        frontier = _frontier(emitted=(parked.edge_id,), durable={payload['delivery_id']: payload})
        if request.param == 'active_cut':
            bound = channels.snapshot_channels(state, cut=_cut(producer), store=store,
                work_id=producer.work_id, frontier=frontier)
        else:
            refs = channels.snapshot_channels(state, cut=None, store=store,
                work_id=producer.work_id, frontier=frontier)
            completion = _completion(physical, refs, partition='p')
            bound = channels.bind_completion_channels(completion, cut=_cut(completion),
                physical=physical, store=store, bounds=bounds)
        # Deliberately put the mapping in a different order from the physical plan.
        carriers = {last.channel_id: seals[last.channel_id], parked.channel_id: bound[parked.channel_id],
                    first.channel_id: seals[first.channel_id]}
        yield store, physical, work_for(), carriers, payload


def test_mixed_whole_carriers_preserve_sealed_order_and_partial_scope(mixed_whole, monkeypatch):
    store, physical, work, carriers, payload = mixed_whole
    bounds = store._bounds
    def no_write(*args, **kwargs):
        raise AssertionError('input projection cannot create a second material body')
    monkeypatch.setattr(store, 'put', no_write)
    refs = channels.project_whole_input_refs(work, physical=physical, channel_refs=carriers,
        store=store, bounds=bounds)
    assert refs == tuple(carriers[s.channel_id] for s in physical.exchanges)
    fixed = replace(work, input_refs=refs)
    facts = channels.validate_whole_input_refs(fixed, physical=physical, store=store, bounds=bounds)
    assert tuple(spec for spec, *_ in facts) == physical.exchanges
    assert [complete for _, _, complete, _ in facts] == [True, False, True]
    assert facts[1][3] == (payload,)
    assert channels.project_whole_input_refs(fixed, physical=physical, channel_refs=carriers,
        store=store, bounds=bounds) == refs  # Repeated dispatch preparation is observational.
    for invalid in ((refs[2], refs[1], refs[0]), (refs[0], refs[1]),
                    (refs[0], refs[1], refs[1], refs[2])):
        with pytest.raises(DataflowError):
            channels.validate_whole_input_refs(replace(work, input_refs=invalid),
                physical=physical, store=store, bounds=bounds)
    swapped = {**carriers, 'first': refs[2], 'last': refs[0]}
    with pytest.raises(DataflowError):
        channels.project_whole_input_refs(work, physical=physical, channel_refs=swapped, store=store, bounds=bounds)
    # A streaming edge without a saved carrier does not hold up ready finite inputs.
    assert channels.project_whole_input_refs(work, physical=physical,
        channel_refs={k: v for k, v in carriers.items() if k != 'parked'},
        store=store, bounds=bounds) == (refs[0], refs[2])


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


def test_whole_input_carrier_count_is_bounded_by_producer_images_before_read(mixed_whole, monkeypatch):
    store, physical, work, carriers, _ = mixed_whole
    parked = next(spec for spec in physical.exchanges if spec.mode == 'durable_incremental')
    original = carriers[parked.channel_id]
    assert len(parked.producer_partitions) == 1
    # Different refs cannot evade the topology bound by avoiding duplicate
    # reference checks. Refuse before opening either alleged channel image.
    forged = {**carriers, parked.channel_id:(original, replace(original, key=original.key+'-other'))}
    monkeypatch.setattr(store, 'read', lambda *a, **k: pytest.fail('Carrier count must precede IO'))
    with pytest.raises(DataflowError, match='producer image membership'):
        channels.project_whole_input_refs(work, physical=physical, channel_refs=forged,
            store=store, bounds=store._bounds)
