"""Behavioral regressions for the original 2026-12-04 M11 contract IDs."""
from copy import deepcopy
from dataclasses import asdict, replace
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts import local_boundary as contract
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.exchange.gap_capture import GapCapture, select_gap_coverage, verify_saved_gap
from test_module_11_gap_admission import original_material
from test_d11_transports import bounds
from test_d14_gap_capture import CUT, CAPTURE, WORK, BOUNDARY, stream, empty, frame_call
from test_module_11_delivery_identity import original, payload_for, route


def coverage(value, rows):
    block = value['block']
    return dict(kind='edge', through_route=0, blocks=[dict(delivery_id=value['delivery_id'], block_id=block['block_id'],
        first_route_sequence=value['first_route_sequence'], last_route_sequence=value['last_route_sequence'],
        row_count=block['row_count'], rows=rows)])


def binding(selected):
    return dict(**{k:v for k,v in stream().items() if k != 'kind'}, downstream_boundary=BOUNDARY, start_range=selected)


def capture(bounds, **selection):
    return GapCapture(cut_id=CUT, capture_id=CAPTURE, work_id=WORK, assignment_epoch=1,
        stream=stream(), downstream_boundary=BOUNDARY, bounds=bounds, **selection)


def fragment(store, value, selected, bounds):
    saved = capture(bounds, selected=selected)
    try:
        saved.adopt(value, None)
        saved.persist(store=store, owner='original-P', frame_call=frame_call)
        return thaw_json(saved.snapshot())
    finally:
        saved.close()


def install_frontier(target, value, bounds):
    block = coverage(value, [[0, value['block']['row_count']]])['blocks'][0]
    output = dict(output_id='0'*64, occurrence_id='producer', partition_id='p', output_port='main',
        start_output=0, end_output=block['row_count'], rows=block['row_count'], input_slices=[],
        blocks=[dict(stream=stream(), block=block)])
    output['output_id'] = contract.checkpoint_output_id(output, work_id='9'*64, bounds=bounds)
    target.set_frontier(dict(work_id='9'*64, outputs=[output]))


def test_selected_fragment_is_exact_not_complement_and_does_not_wait_for_other_rows(bounds):
    store, value = original_material(bounds, rows=10)
    all_rows = coverage(value, [[0, 10]])
    selected = select_gap_coverage(all_rows, required=all_rows, processed=coverage(value, [[0, 2]]),
        pending=coverage(value, [[5, 10]]), bounds=bounds)
    assert thaw_json(selected)['blocks'][0]['rows'] == [[2, 5]]
    gap = fragment(store, value, selected, bounds)
    assert gap['coverage'] == thaw_json(selected)
    assert gap['recovery']['materials'][0]['block_row_start'] == 2
    spec = SimpleNamespace(edge_id=stream()['edge_id'], route_epoch=1, mode='durable_incremental',
        producer_partitions=('p',), consumer_partitions=('c',), routing='forward')
    refs = verify_saved_gap(gap, gap_binding=binding(selected), physical=SimpleNamespace(exchanges=(spec,),bounds=bounds),store=store,bounds=bounds)
    assert asdict(refs[0]) == value['block']['artifact']
    with pytest.raises(DataflowError):
        verify_saved_gap(gap,gap_binding=binding(all_rows),physical=SimpleNamespace(exchanges=(spec,),bounds=bounds),store=store,bounds=bounds)
    corrupt = deepcopy(gap)
    corrupt['recovery']['materials'][0]['data_ref']['digest'] = '0'*64
    with pytest.raises(DataflowError):
        verify_saved_gap(corrupt,gap_binding=binding(selected),physical=SimpleNamespace(exchanges=(spec,),bounds=bounds),store=store,bounds=bounds)


def test_same_cut_fragments_merge_exact_slices_idempotently_and_preserve_missing_rows(bounds):
    store, value = original_material(bounds, rows=10)
    processed, pending = coverage(value, [[0,2]]), coverage(value, [[8,10]])
    business = capture(bounds, processed=processed, pending=pending)
    install_frontier(business,value,bounds)
    first, second = coverage(value, [[2,5]]), coverage(value, [[5,8]])
    one, two = fragment(store,value,first,bounds), fragment(store,value,second,bounds)
    try:
        business.adopt_saved_fragment(one,gap_binding=binding(first))
        business.adopt_saved_fragment(deepcopy(one),gap_binding=binding(first))
        with pytest.raises(DataflowError,match='every selected'):
            business.snapshot()
        before = business.retained_bytes
        conflict=deepcopy(one); conflict['recovery']['materials'][0]['data_ref']['digest']='0'*64
        with pytest.raises(DataflowError,match='overlaps different'):
            business.adopt_saved_fragment(conflict,gap_binding=binding(first))
        assert business.retained_bytes == before
        business.adopt_saved_fragment(two,gap_binding=binding(second))
        saved=thaw_json(business.snapshot())
        assert saved['coverage']['blocks'][0]['rows']==[[2,8]]
        assert sum(m['frame_end']-m['frame_start'] for m in saved['recovery']['materials'])==6
        wrong=deepcopy(two); wrong['downstream_boundary']='0'*64
        with pytest.raises(DataflowError): business.adopt_saved_fragment(wrong,gap_binding=binding(second))
        assert thaw_json(business.snapshot())==saved
    finally: business.close()


def test_partial_consumption_precedes_admission_and_does_not_refund_or_release(original):
    exchange,spec,store,producer,consumer=original
    value=payload_for(store,spec)
    value['block']['row_count']=3
    value['last_route_sequence']=2
    route(original,value)
    work,epoch=consumer.logical_worker_identity[1]
    def ack(rows,admitted=False,released=False):
        return exchange.acknowledge(value['delivery_id'],consumer,work_id=work,assignment_epoch=epoch,
            producer_partition='p',consumed_rows=rows,admitted=admitted,released=released)
    ack(1); ack(1); ack(2)
    assert exchange.snapshot_acks()[0]==2 and not producer.sent
    for args in [(1,False,False),(4,False,False),(2,False,True)]:
        with pytest.raises(DataflowError): ack(*args)
    ack(3,True,False)
    assert len(producer.sent)==1 and value['delivery_id'] in exchange._inflight
    ack(3,True,True)
    assert exchange.snapshot_acks()[0]==3 and len(producer.sent)==1


def test_original_worker_cumulative_ack_interoperates_with_exchange(original):
    from demiflow.execution.worker.transport import _ConsumerRelease
    exchange,spec,store,p,c=original
    value=payload_for(store,spec);value['block']['row_count']=3;value['last_route_sequence']=2
    route(original,value)
    work,epoch=c.logical_worker_identity[1]
    class Manager:
        def send_ack(self,owner,payload):
            assert owner==(work,epoch) and payload['phase']=='consumer'
            exchange.acknowledge(payload['delivery_id'],c,work_id=work,assignment_epoch=epoch,
                **{name:payload[name] for name in ('producer_partition','consumed_rows','admitted','released')})
    manager=Manager()
    ack=_ConsumerRelease(manager,owner=(work,epoch),delivery=value['delivery_id'],producer_partition='p',rows=3)
    ack.progress(1);ack.progress(2)
    assert exchange.snapshot_acks()[0]==2 and not p.sent
    ack.admit(3)
    assert len(p.sent)==1 and value['delivery_id'] in exchange._inflight
    ack.release()
    assert value['delivery_id'] not in exchange._inflight and len(p.sent)==1


class PublicEndpoint:
    """Only the frozen public snapshot and control method, no host internals."""
    def __init__(self, original):
        self.value=original.binding_snapshot(); self.sent=[]; self.reads=0
    def input_dispatch_ready(self, command):
        return True

    def binding_snapshot(self):
        self.reads+=1
        return self.value
    def send_business(self, value): self.sent.append(value)


def test_public_binding_is_read_once_and_late_ack_keeps_old_owner(original):
    exchange,spec,store,p,c=original
    p,c=PublicEndpoint(p),PublicEndpoint(c)
    value=payload_for(store,spec)
    exchange.route(value,spec,p,{'c':c},parking=False,bounds=store._bounds)
    assert p.reads==c.reads==1
    old=c.value.work
    c.value=c.value._replace(work=(identity('new-work'),2,'c'))
    exchange.acknowledge(value['delivery_id'],c,work_id=old[0],assignment_epoch=old[1],
        producer_partition='p',consumed_rows=1,admitted=True,released=True)
    assert len(p.sent)==1 and p.sent[0]['work_id']==p.value.work[0]
    c.value=c.value._replace(worker_identity=('new-allocation','new-boot'),installed_transport=None)
    with pytest.raises(DataflowError):
        exchange.acknowledge(value['delivery_id'],c,work_id=old[0],assignment_epoch=old[1],
            producer_partition='p',consumed_rows=1,admitted=True,released=True)


@pytest.mark.parametrize('fault',['uninstalled','sent-not-started','wrong-partition'])
def test_park_requires_installed_exact_started_public_binding(original,fault):
    exchange,spec,store,p,c=original
    c=PublicEndpoint(c)
    if fault=='uninstalled': c.value=c.value._replace(installed_transport=None)
    elif fault=='sent-not-started': c.value=c.value._replace(work_started=False)
    else: c.value=c.value._replace(work=(*c.value.work[:2],'p'))
    with pytest.raises(DataflowError): exchange.bind_parked_consumer(c,('c',))
    assert not c.sent


def test_selected_gap_failure_is_atomic_and_future_block_never_enters_selection(bounds):
    store,value=original_material(bounds,rows=10)
    selected=coverage(value,[[2,5]])
    saved=fragment(store,value,selected,bounds)
    current=capture(bounds)
    current.bind_capture_admission(lambda size: (_ for _ in ()).throw(DataflowError('CAPACITY_PENDING','full')))
    before=current.retained_bytes
    try:
        with pytest.raises(DataflowError,match='full'):
            current.adopt_saved_fragment(saved,gap_binding=binding(selected))
        assert current.retained_bytes==before
        with pytest.raises(DataflowError): current.snapshot()
    finally: current.close()
    future=deepcopy(selected);future['blocks'][0]['delivery_id']='a'*64
    actual=select_gap_coverage(selected,required=future,processed=empty(),pending=empty(),bounds=bounds)
    assert not actual['blocks']
    with pytest.raises(DataflowError): capture(bounds,selected=selected,processed=selected)


def test_direct_registration_accepts_only_original_reserved_unstarted_receiver(original):
    from demiflow.execution.exchange.deliveries import DeliveryExchange
    from demiflow.execution.contracts.dataflow import TransferBlock
    from demiflow.execution.contracts.transport import transfer_document
    from demiflow.execution.exchange.dataflow_transport import PeerBuffers
    from test_d11_transports import record
    exchange,spec,store,p,c=original
    p,c=PublicEndpoint(p),PublicEndpoint(c)
    from test_module_11_source_completion import original_source
    physical=original_source()[-1]['physical']
    domain=next(iter(physical.chunk_policies))
    spec=replace(spec,mode='memory_incremental',storage_bytes=0,chunk_domain_id=domain)
    physical=replace(physical,exchanges=(spec,),bounds=store._bounds,
        policy=replace(physical.policy,store_id=store.store_id))
    exchange=DeliveryExchange(bounds=store._bounds,physical=physical,store=store)
    reserved=c.value.work[:2]
    c.value=c.value._replace(work=None,work_started=False)
    peer=PeerBuffers(bounds=store._bounds,endpoint=p.value.installed_transport,serve=False)
    row=record({'value':'direct'})
    try:
        locator=peer.put((row,),format='records',row_count=1,encoded_bytes=row.encoded_bytes,
            carriers=('local_channel',),deadline_ms=1000)
        block=TransferBlock('demiflow.transfer_block.v1',identity('direct-block'),1,row.encoded_bytes,None,locator)
        value=dict(delivery_id=identity('direct-delivery'),edge_id=spec.edge_id,producer_partition='p',target_partition='c',
            route_epoch=spec.route_epoch,first_route_sequence=0,last_route_sequence=0,
            block=transfer_document(block,bounds=store._bounds))
        exchange.route(value,spec,p,{'c':c},parking=False,bounds=store._bounds,dispatch=False,
            producer_work=p.value.work[:2],receiver_work=reserved,chunk_position=(domain,0,0))
        assert p.reads==c.reads==1 and not c.sent
        assert exchange._inflight[value['delivery_id']].receiver_identity==(c.value.worker_identity,reserved)
        with pytest.raises(DataflowError): exchange.bind_parked_consumer(c,('c',))
    finally: peer.close(cancelled=True)


@pytest.mark.parametrize('fragment_first',[True,False])
def test_same_block_remote_slice_and_local_capture_preserve_original_remaining_rows(bounds,fragment_first):
    store,value=original_material(bounds,rows=10)
    selected=coverage(value,[[2,5]])
    saved=fragment(store,value,selected,bounds)
    current=capture(bounds,processed=coverage(value,[[0,2]]),pending=coverage(value,[[8,10]]))
    install_frontier(current,value,bounds)
    try:
        if fragment_first: current.adopt_saved_fragment(saved,gap_binding=binding(selected))
        current.adopt(value,None,rows=[[5,8]])
        if not fragment_first: current.adopt_saved_fragment(saved,gap_binding=binding(selected))
        current.persist(store=store,owner='original-P',frame_call=frame_call)
        result=thaw_json(current.snapshot())
        assert result['coverage']['blocks'][0]['rows']==[[2,8]]
        assert sum(m['frame_end']-m['frame_start'] for m in result['recovery']['materials'])==6
    finally: current.close()


def test_prior_ack_adoption_does_not_acquire_same_cut_fragment_permissions(bounds):
    store,value=original_material(bounds,rows=10)
    selected=coverage(value,[[2,5]])
    saved=fragment(store,value,selected,bounds)
    current=capture(bounds)
    try:
        current.adopt_saved_gap(saved)
        with pytest.raises(DataflowError,match='physical retransmission'):
            current.adopt(value,None,rows=[[5,8]])
        with pytest.raises(DataflowError):
            current.adopt_saved_gap(fragment(store,value,coverage(value,[[5,8]]),bounds))
    finally: current.close()


def test_selected_memory_fragment_writes_only_original_middle_rows_and_holds_body_until_close(bounds):
    from demiflow.execution.contracts.dataflow import ArtifactRef, TransferBlock
    from demiflow.execution.contracts.record_codec import iter_record_frames
    from demiflow.execution.contracts.transport import transfer_document
    from demiflow.execution.exchange.dataflow_transport import read_peer
    from test_d11_transports import pair, record
    store,value=original_material(bounds,rows=10)
    a,b=pair(bounds,shared=True);current=None
    try:
        rows=tuple(record({'n':n}) for n in range(10))
        locator=a.put(rows,format='records',row_count=10,encoded_bytes=sum(r.encoded_bytes for r in rows),
            carriers=('local_channel',),deadline_ms=500)
        value['block']=transfer_document(TransferBlock('demiflow.transfer_block.v1','1'*64,10,
            sum(r.encoded_bytes for r in rows),None,locator),bounds=bounds)
        selected=coverage(value,[[2,5]])
        released=[]
        hold=read_peer(locator,bounds=bounds,receiver=b.endpoint,transport=b,deadline_ms=500,
                       on_released=lambda:released.append(True))
        current=capture(bounds,selected=selected);current.adopt(value,hold)
        current.persist(store=store,owner='original-P',frame_call=frame_call)
        gap=thaw_json(current.snapshot());material=gap['recovery']['materials'][0]
        assert (material['block_row_start'],material['frame_start'],material['frame_end'])==(2,0,3)
        ref=ArtifactRef(**material['data_ref'])
        saved=list(iter_record_frames(store.read(ref,max_bytes=ref.size_bytes),bounds,
            max_bytes=ref.size_bytes,max_rows=10))
        assert [r.inline['n'] for r in saved]==[2,3,4]
        assert b.retained_bytes>0
        current.close();current=None;b.drain_releases()
        assert b.retained_bytes==0 and released==[True]
        a.release(locator['key'])
    finally:
        if current is not None: current.close()
        b.close(cancelled=True);a.close(cancelled=True)


def test_early_fragment_cannot_expand_the_later_original_frontier(bounds):
    store,value=original_material(bounds,rows=10)
    selected=coverage(value,[[2,5]])
    saved=fragment(store,value,selected,bounds)
    current=capture(bounds)
    try:
        current.adopt_saved_fragment(saved,gap_binding=binding(selected))
        narrower=dict(inputs=[],outputs=[dict(stream=stream(),coverage=coverage(value,[[3,4]]))],
            prefix=dict(inputs=[],outputs=[],output_positions=[]))
        with pytest.raises(DataflowError,match='frontier rows'): current.set_completed_frontier(narrower)
        with pytest.raises(DataflowError): current.snapshot()
        install_frontier(current,value,bounds)
        with pytest.raises(DataflowError): current.snapshot()  # Other original rows are still missing.
    finally: current.close()


@pytest.mark.parametrize('selected',[False,True])
def test_late_frontier_after_original_capture_close_is_fenced(bounds,selected):
    _,value=original_material(bounds,rows=10)
    current=capture(bounds,**({'selected':coverage(value,[[2,5]])} if selected else {}))
    current.close()
    with pytest.raises(DataflowError) as raised: install_frontier(current,value,bounds)
    assert raised.value.code=='FENCED' and current.retained_bytes==0
