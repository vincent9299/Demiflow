"""Material-only saver receipts close the original purpose, never new work."""
from contextlib import contextmanager
from dataclasses import replace
import pytest
from demiflow.execution.contracts.dataflow import WorkerEvent,TransferBlock,thaw_json
from demiflow.execution.contracts.dataflow_codec import runtime_scope_id
from demiflow.execution.contracts.local_boundary import checkpoint_gap_capture_key
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from test_module_13_native_fixture import _bound_worker
from test_checkpoint_capture_registration import _root,_capture
from test_d14_gap_capture import capture,FakeStore,stream,frontier,BOUNDARY,frame_call
from test_d11_transports import record


@contextmanager
def original(tmp_path):
    from demiflow.execution.contracts.record_codec import encode_frame,RECORD_FRAMES_MEDIA_TYPE
    with _bound_worker(tmp_path,partitions=('c',)) as (_,service,lease,work,_,store):
        journal,fence,bounds=service._journal,service._fence,service._bounds
        raw=b''.join(encode_frame(record({'n':i}),bounds) for i in range(2))
        fs=FakeStore();ref=fs.put(iter((raw,)),max_bytes=len(raw),media_type=RECORD_FRAMES_MEDIA_TYPE)
        from demiflow.execution.contracts.transport import transfer_document
        value=dict(delivery_id='f'*64,producer_partition='p',target_partition='c',edge_id=stream()['edge_id'],
            route_epoch=1,block=transfer_document(TransferBlock('demiflow.transfer_block.v1','1'*64,2,len(raw),ref,None),bounds=bounds),
            first_route_sequence=0,last_route_sequence=2)
        saver=capture(bounds);saver.adopt(value,None);saver.persist(store=fs,owner='original',frame_call=frame_call)
        saver.set_frontier(frontier(value));gap=thaw_json(saver.snapshot());saver.close()
        root=_root(service,work)
        cut=journal.register_checkpoint_storage(fence,binding=root,bounds=bounds)
        binding=_capture(root,service,lease,work)
        binding.update(role='material_only',gap=dict(**{k:v for k,v in stream().items() if k!='kind'},
            downstream_boundary=BOUNDARY,start_range=gap['coverage']))
        key=checkpoint_gap_capture_key(cut,plan_revision=0,stage_id=work.stage_id,partition_id=work.partition_id,
            **{k:v for k,v in binding['gap'].items() if k!='start_range'},work_id=work.work_id,
            allocation_id=lease.allocation_id,boot_id=lease.boot_id,assignment_epoch=3)
        journal.register_checkpoint_capture(fence,cut_key=cut,capture_key=key,binding=binding,bounds=bounds)
        event=WorkerEvent('demiflow.dataflow_event.v4','checkpoint_gap_saved',identity('saved'),
            root['run_id'],root['attempt'],fence,lease.allocation_id,lease.boot_id,0,
            runtime_scope_id(root['plan_id'],root['attempt']),root['attempt'],None,
            dict(cut_id=root['cut_id'],capture_id=key,boundary_digest=BOUNDARY,gap=gap),work.work_id,3)
        journal.close_checkpoint_storage(fence,cut_key=cut,bounds=bounds)
        yield journal,fence,bounds,cut,key,event,root,store


def test_saved_gap_retires_only_complete_original_mapping(tmp_path):
    with original(tmp_path) as (journal,fence,bounds,cut,key,event,_,_):
        assert not journal.retire_checkpoint_storage(fence,cut_key=cut,bounds=bounds,contributions={})
        assert journal.source_binding(key) is not None
        assert journal.retire_checkpoint_storage(fence,cut_key=cut,bounds=bounds,contributions={},gap_receipts={key:event})
        assert journal.source_binding(key) is None and journal.source_binding(cut) is None


@pytest.mark.parametrize('changed',('boot_id','scope_id','boundary_digest'))
def test_foreign_original_receipt_keeps_purpose(tmp_path,changed):
    with original(tmp_path) as (journal,fence,bounds,cut,key,event,_,_):
        bad=replace(event,payload={**thaw_json(event.payload),'boundary_digest':'f'*64}) if changed=='boundary_digest' else replace(event,payload=thaw_json(event.payload),**{changed:'foreign'})
        with pytest.raises(DataflowError,match='FENCED'):
            journal.retire_checkpoint_storage(fence,cut_key=cut,bounds=bounds,gap_receipts={key:bad})
        assert journal.source_binding(key) is not None


def test_real_candidate_material_hold_still_blocks_saved_gap_retirement(tmp_path):
    with original(tmp_path) as (journal,fence,bounds,cut,key,event,root,store):
        ref=store.put(iter((b'original candidate',)),max_bytes=128,media_type='application/octet-stream')
        journal.bind_artifact_owner(fence,ref,owner=root['cut_id'],operation_id=identity('hold'))
        assert not journal.retire_checkpoint_storage(fence,cut_key=cut,bounds=bounds,gap_receipts={key:event})
        journal.release_artifact_owner(fence,ref,owner=root['cut_id'],operation_id=identity('release'))
        assert journal.retire_checkpoint_storage(fence,cut_key=cut,bounds=bounds,gap_receipts={key:event})
