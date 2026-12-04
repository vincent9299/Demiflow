"""The original spool proof may admit a complete input larger than its P."""
from dataclasses import replace
from types import SimpleNamespace as NS
import pytest

from demiflow.execution.contracts.dataflow import Record
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.contracts.record_codec import _encode_payload, retained_record_bytes
from demiflow.execution.contracts import state_codec
from demiflow.execution.kernels.operator import _SpoolPort, finite_spool_storage_proof, finite_spool_input_bound
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_x import make_bounds


def facts():
    bounds=make_bounds(max_row_bytes=65536,max_batch_bytes=262144,
        max_resident_bytes=512<<20,max_spill_bytes=256<<20)
    return dict(rows=512,record_bytes=40000,material_bytes=100000,segment_rows=4,
                memory_bytes=8<<20,bounds=bounds)


def test_complete_input_larger_than_ram_has_immutable_storage_and_codec_proof():
    args=facts()
    proof=finite_spool_storage_proof(**args)
    assert proof is not None
    complete=finite_spool_input_bound(**{k:v for k,v in args.items() if k!='memory_bytes'})
    assert complete>args['memory_bytes']
    assert proof['resident_bytes']>args['memory_bytes']
    assert proof['segment_count']==args['rows']
    assert proof['storage_bytes']==args['rows']*args['record_bytes']+4*args['record_bytes']
    with pytest.raises(TypeError):proof['storage_bytes']=0
    assert finite_spool_storage_proof(**dict(args,bounds=replace(args['bounds'],
        max_spill_bytes=proof['storage_bytes']-1))) is None
    assert finite_spool_storage_proof(**dict(args,bounds=replace(args['bounds'],
        max_resident_bytes=proof['resident_bytes']-1))) is None
    assert finite_spool_storage_proof(**dict(args,memory_bytes=1024)) is None
    assert finite_spool_storage_proof(**dict(args,material_bytes=None)) is None


def test_actual_segments_replay_within_complete_format_and_retained_window(tmp_path):
    args=facts();proof=finite_spool_storage_proof(**args)
    with store_fixture(tmp_path,ceiling=proof['storage_bytes']) as (_,store,_):
        bounds=replace(args['bounds'],max_resident_bytes=proof['resident_bytes'])
        from test_module_09_contract_doubles import spill_services
        svc=spill_services(store,bounds,proof['storage_bytes'])
        port=_SpoolPort('input',svc,args['segment_rows'],memory_bytes=args['memory_bytes'],allow_spill=True)
        for i in range(args['rows']):
            row={'x':'x'*16000}
            raw=_encode_payload(row,max_bytes=bounds.max_row_bytes)
            record=Record(identity(['spill',i]),{},None,row,len(raw),i)
            assert retained_record_bytes(record,bounds)<=args['material_bytes']
            assert len(state_codec.record_fragment(record,max_bytes=bounds.max_batch_bytes))+len(
                state_codec.RECORD_LIST_PREFIX)+len(state_codec.RECORD_LIST_SUFFIX)<=args['record_bytes']
            port.push(record)
            assert port.retained_resident_bytes<=args['memory_bytes']
        port.finish()
        assert any(type(ref) is not tuple for ref in port._refs)
        assert len(port._refs)<=proof['segment_count']
        assert sum(ref.size_bytes for ref in port._refs if type(ref) is not tuple)<=proof['storage_bytes']
        assert [record.sequence for record in port.records()]==list(range(args['rows']))
        port.release()


def test_spool_unknown_retains_original_segment_and_retry_slot(tmp_path):
    from test_module_09_contract_doubles import spill_services
    args=facts();proof=finite_spool_storage_proof(**args)
    with store_fixture(tmp_path,ceiling=proof['storage_bytes']) as (_,store,_):
        svc=spill_services(store,args['bounds'],proof['storage_bytes'])
        ports=[_SpoolPort(name,svc,4,memory_bytes=args['memory_bytes'],allow_spill=True)
               for name in ('left','right')]
        for index,port in enumerate(ports):
            row={'x':'value'}; raw=_encode_payload(row,max_bytes=svc.bounds.max_row_bytes)
            port.push(Record(identity(['port',index]),{},None,row,len(raw),index))
        svc.store.fail_after_write=True
        with pytest.raises(TimeoutError,match='reply lost'):ports[0]._flush(persist=True)
        original=ports[0]._refs[0]
        assert type(original) is tuple and ports[0].count==1
        charge=svc.store.charged
        ports[0]._flush(persist=True)
        assert svc.store.charged==charge and len(svc.store.operations)==1
        ports[1]._flush(persist=True)
        assert len(svc.store.operations)==2
        assert ports[0]._services.store is ports[1]._services.store
        assert [r.sequence for p in ports for r in p.records()]==[0,1]
        for port in ports:port.release()
