"""Current sealed distributions and exact legacy completion formats."""
from dataclasses import asdict, replace
import json
import pytest
from demiflow.execution.contracts.dataflow import TransferBlock
from demiflow.execution.contracts.record_codec import encode_frame, RECORD_FRAMES_MEDIA_TYPE, STATE_MEDIA_TYPE
from demiflow.execution.contracts.transport import transfer_document
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.exchange import dataflow_channels as exchange
from test_whole_channel_completion import _channel,_physical,_services,_completion,_frontier,_cut,_read,_put
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_x import make_record


def test_durable_frames_complete_wrap_and_restore_with_explicit_versions(tmp_path):
    with store_fixture(tmp_path) as (_,store,_):
        spec=_channel('outgoing','p1','p2')
        physical=_physical(store,(),spec);state=exchange.open_channels((spec,),services=_services(store))
        record=make_record({'value':3},sequence=0)
        (routed,),wire=exchange._route_record_document(record,spec=spec,state=state.routing,bounds=physical.bounds)
        key=identity(['producer-delivery-v3','p1',routed.delivery_id])
        exchange.reserve_credit(spec.channel_id,'p2',rows=1,size_bytes=record.encoded_bytes,operation_id=key,state=state)
        raw=encode_frame(record,physical.bounds)
        ref=store.put(iter((raw,)),max_bytes=len(raw),media_type=RECORD_FRAMES_MEDIA_TYPE)
        block=TransferBlock('demiflow.transfer_block.v1',key,1,record.encoded_bytes,ref,None)
        payload=dict(delivery_id=key,producer_partition='p1',target_partition='p2',edge_id=spec.edge_id,
            route_epoch=spec.route_epoch,block=transfer_document(block, bounds=store._bounds),first_route_sequence=0,last_route_sequence=0)
        work=_completion(physical,{})
        refs=exchange.snapshot_channels(state,cut=None,store=store,work_id=work.work_id,
            frontier=dict(_frontier(emitted=(spec.edge_id,),durable={key:payload}),transport_tails={spec.edge_id:{'p2':0}}))
        assert refs[spec.channel_id].media_type==exchange.CHANNEL_COMPLETION_MEDIA_V4
        completion=_completion(physical,refs)
        docs=exchange.read_completion_frontiers(completion,physical=physical,store=store,bounds=physical.bounds)
        assert docs[spec.channel_id]['schema']=='demiflow.channel_completion.v4'
        assert exchange.channel_material_refs(docs[spec.channel_id],media_type=exchange.CHANNEL_COMPLETION_MEDIA_V4)==(ref,)
        wrapped=exchange.bind_completion_channels(completion,cut=_cut(completion),physical=physical,store=store,bounds=physical.bounds)
        assert wrapped[spec.channel_id].media_type==exchange.CHANNEL_STATE_MEDIA_V6
        value=json.loads(_read(store,wrapped[spec.channel_id]))
        assert value['schema']=='demiflow.channel_state.v6'
        assert exchange.channel_material_refs(value,media_type=exchange.CHANNEL_STATE_MEDIA_V6)==(ref,)
        restored=exchange.restore_channels((spec,),wrapped,services=_services(store))
        assert restored.outstanding_leases()==state.outstanding_leases()
        with pytest.raises(DataflowError):exchange.channel_material_refs(value,media_type=STATE_MEDIA_TYPE)
        # Old confirmed completion data remains on its original v1/v3 meanings.
        old_ref=store.put(iter((wire,)),max_bytes=len(wire),media_type='application/x-demiflow-record-v3')
        old=dict(payload);old.pop('block');old.pop('first_route_sequence');old.pop('last_route_sequence')
        old.update(record_id=record.record_id,sequence=0,route_sequence=0,ref=asdict(old_ref))
        legacy=dict(docs[spec.channel_id],schema='demiflow.channel_completion.v1',durable_deliveries={key:old})
        legacy.pop('transport_tails')
        legacy.pop('exact_coverage')
        legacy['channel_state']=dict(legacy['channel_state'],schema='demiflow.channel_state.v3')
        legacy['channel_state'].pop('distribution')
        saved=_put(store,legacy,exchange.LEGACY_CHANNEL_COMPLETION_MEDIA)
        old_completion=_completion(physical,{spec.channel_id:saved})
        assert exchange.read_completion_frontiers(old_completion,physical=physical,store=store,bounds=physical.bounds)[spec.channel_id]==legacy
        old_wrapped=exchange.bind_completion_channels(old_completion,cut=_cut(old_completion),physical=physical,store=store,bounds=physical.bounds)
        assert old_wrapped[spec.channel_id].media_type==STATE_MEDIA_TYPE
        mixed=dict(legacy,schema='demiflow.channel_completion.v2')
        with pytest.raises(DataflowError):exchange.channel_material_refs(mixed,media_type=exchange.CHANNEL_COMPLETION_MEDIA)
