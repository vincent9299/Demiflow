"""Original-work three-phase delivery and per-target EOI intersections."""
from dataclasses import asdict
from types import SimpleNamespace
import pytest
from demiflow.execution.contracts.dataflow import TransportEndpoint, TransferBlock, ArtifactRef
from demiflow.execution.contracts.transport import transfer_document, endpoint_document, validate_terminal_payload
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.exchange.deliveries import DeliveryExchange
from demiflow.planning.dataflow_policy import resolve_runtime_policy


def endpoint(name):
    calls=[]
    result=SimpleNamespace(logical_worker_identity=((name,'boot-'+name),('a'*64 if name=='p' else 'b'*64,1)),send_business=calls.append,calls=calls)
    result._transport_endpoint=TransportEndpoint(name,None,'boot-'+name,'host','process',None,('tcp',),('record_frames',))
    return result


def payload(*, terminal=False, rows=2):
    physical=TransportEndpoint('p',None,'boot-p','host','process',None,('tcp',),('record_frames',))
    locator=dict(schema='demiflow.peer.v2',producer=endpoint_document(physical),key='1'*32,
        format='record_frames',bytes=30,body_bytes=30,sha256='2'*64,layout=None,offers=['tcp'],
        tcp=dict(host='127.0.0.1',port=10000,token='token'),local=None,max_batch_records=32)
    block=TransferBlock('demiflow.transfer_block.v1','c'*64,rows,20,None,locator)
    return dict(delivery_id='d'*64,producer_partition='p',target_partition=None if terminal else 'c',
        edge_id=None if terminal else 'e'*64,route_epoch=0 if terminal else 1,block=transfer_document(block),
        first_route_sequence=0,last_route_sequence=rows-1 if terminal else 2)


def test_credit_admission_eoi_and_actual_release_survive_work_reuse():
    bounds=resolve_runtime_policy({}, {},provider='local')[1]
    exchange=DeliveryExchange();p,c=endpoint('p'),endpoint('c')
    spec=SimpleNamespace(edge_id='e'*64,route_epoch=1,producer_partitions=('p',),consumer_partitions=('c',),mode='memory_incremental')
    value=payload();key=value['delivery_id']
    exchange.route(value,spec,p,{'c':c},parking=False,bounds=bounds)
    eoi=dict(scope='edge',edge_id='e'*64,producer_partition='p',target_partition='c',route_epoch=1,last_route_sequence=2)
    assert not tuple(exchange.relay_edge_eoi(eoi,spec,{'c':c},parking=False))
    assert not exchange.acknowledge(key,c,work_id='b'*64,assignment_epoch=1,producer_partition='p',consumed_rows=1,admitted=False,released=False)
    assert not p.calls
    notices=exchange.acknowledge(key,c,work_id='b'*64,assignment_epoch=1,producer_partition='p',consumed_rows=2,admitted=True,released=False)
    assert len(notices)==1 and notices[0][0] is c
    assert [x['phase'] for x in p.calls]==['input_admitted']
    with pytest.raises(DataflowError,match='reader release'):
        exchange.confirm_release(key,p,work_id='a'*64,assignment_epoch=1,producer_partition='p')
    p.logical_worker_identity=(('p','boot-p'),('new-work',7))
    c.logical_worker_identity=(('c','boot-c'),('new-work',8))
    exchange.acknowledge(key,c,work_id='b'*64,assignment_epoch=1,producer_partition='p',consumed_rows=2,admitted=True,released=True)
    assert p.calls[-1]['phase']=='release_body' and p.calls[-1]['work_id']=='a'*64
    exchange.confirm_release(key,p,work_id='a'*64,assignment_epoch=1,producer_partition='p')
    assert not exchange._inflight
    assert exchange.snapshot_acks()[0]==2
    assert not exchange.acknowledge(key,c,work_id='b'*64,assignment_epoch=1,producer_partition='p',consumed_rows=2,admitted=True,released=True)


def test_terminal_legal_stop_accounts_prefix_but_returns_whole_admitted_credit():
    exchange=DeliveryExchange();p=endpoint('p');controller=('controller','action','boot-controller','process')
    value=payload(terminal=True,rows=5)
    exchange.terminal(value['delivery_id'],p,payload=value,work_id='a'*64,assignment_epoch=1,receiver=controller)
    exchange.acknowledge(value['delivery_id'],controller,producer_partition='p',consumed_rows=2,admitted=True,released=False)
    assert exchange.snapshot_acks()[0]==2 and p.calls[-1]['phase']=='input_admitted'
    with pytest.raises(DataflowError,match='monotonic'):
        exchange.acknowledge(value['delivery_id'],controller,producer_partition='p',consumed_rows=1,admitted=True,released=True)
    exchange.acknowledge(value['delivery_id'],controller,producer_partition='p',consumed_rows=2,admitted=True,released=True)
    exchange.confirm_release(value['delivery_id'],p,work_id='a'*64,assignment_epoch=1,producer_partition='p')


def test_arrow_terminal_remains_exact_original_artifact_variant():
    ref=ArtifactRef('1'*64,10,'store','1'*64,'application/test')
    value=dict(delivery_id='d'*64,producer_partition='p',result_batch=asdict(ref),rows=4,sequence=2,schema_ref=asdict(ref))
    assert validate_terminal_payload(value) is None
    with pytest.raises(DataflowError):validate_terminal_payload(dict(value,peer={}))
    p=endpoint('p');exchange=DeliveryExchange();controller=('controller','action','boot-controller','process')
    exchange.terminal(value['delivery_id'],p,payload=value,work_id='a'*64,assignment_epoch=1,receiver=controller)
    exchange.acknowledge(value['delivery_id'],controller,producer_partition='p',consumed_rows=4,admitted=True,released=True)
    assert not exchange._inflight and exchange.snapshot_acks()[0]==4


def test_restored_issued_tail_does_not_invent_eoi_or_consumption():
    exchange = DeliveryExchange()
    spec = SimpleNamespace(edge_id='e'*64, route_epoch=1, producer_partitions=('p',),
                           consumer_partitions=('c', 'empty'), mode='durable_incremental')
    exchange.restore_target_progress(spec, 'p', {'c': 3})
    assert not exchange.edge_eoi and not exchange._target_eoi
    assert not exchange._inflight and not exchange.satisfied_inputs
    eoi = dict(scope='edge', edge_id=spec.edge_id, producer_partition='p',
               target_partition='c', route_epoch=1, last_route_sequence=3)
    for wrong in (None, 2, 4):
        with pytest.raises(DataflowError, match='issued target'):
            tuple(exchange.relay_edge_eoi(dict(eoi, last_route_sequence=wrong), spec, {}, parking=True))
    assert not tuple(exchange.relay_edge_eoi(eoi, spec, {}, parking=True))
    assert not exchange.edge_eoi  # The other original target still needs its own EOI.
    tuple(exchange.relay_edge_eoi(dict(eoi, target_partition='empty', last_route_sequence=None),
                                 spec, {}, parking=True))
    assert exchange.edge_eoi == {(spec.edge_id, 'p')}
    exchange.restore_target_progress(spec, 'p', {'c': 2})
    assert exchange._target_last[(spec.edge_id, 'p', 'c')] == 3
    with pytest.raises(DataflowError, match='completed tail'):
        exchange.restore_target_progress(spec, 'p', {'c': 4})
    for producer, tails in [('other', {'c': 3}), ('p', {'foreign': 3}), ('p', {'c': True})]:
        with pytest.raises(DataflowError, match='original channel'):
            exchange.restore_target_progress(spec, producer, tails)
