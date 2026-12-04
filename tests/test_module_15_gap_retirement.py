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


def saved_gap(bounds, rows=None):
    from demiflow.execution.contracts.record_codec import encode_frame,RECORD_FRAMES_MEDIA_TYPE
    from demiflow.execution.contracts.local_boundary import checkpoint_output_id
    raw=b''.join(encode_frame(record({'n':i}),bounds) for i in range(2))
    fs=FakeStore();ref=fs.put(iter((raw,)),max_bytes=len(raw),media_type=RECORD_FRAMES_MEDIA_TYPE)
    from demiflow.execution.contracts.transport import transfer_document
    value=dict(delivery_id='f'*64,producer_partition='p',target_partition='c',edge_id=stream()['edge_id'],
        route_epoch=1,block=transfer_document(TransferBlock('demiflow.transfer_block.v1','1'*64,2,len(raw),ref,None),bounds=bounds),
        first_route_sequence=0,last_route_sequence=2)
    saver=capture(bounds);saver.adopt(value,None,rows=rows);saver.persist(store=fs,owner='original',frame_call=frame_call)
    front=frontier(value)
    if rows is not None:
        output=front['outputs'][0];output['blocks'][0]['block']['rows']=rows
        output['output_id']=checkpoint_output_id(output,work_id=front['work_id'],bounds=bounds)
    saver.set_frontier(front);gap=thaw_json(saver.snapshot());saver.close()
    return gap


def capture_key(binding, root, *, legacy=False):
    unit=next(u for u in root['logical_units'] if u['unit_id']==binding['unit_id'])
    work,=binding['works']
    return checkpoint_gap_capture_key(binding['cut_key'],plan_revision=binding['plan_revision'],
        stage_id=unit['stage_id'],partition_id=unit['partition_id'],
        **{k:v for k,v in binding['gap'].items() if k!='start_range'},
        **{k:work[k] for k in ('work_id','allocation_id','boot_id','assignment_epoch')},
        **({} if legacy else {'start_range':binding['gap']['start_range']}))


@contextmanager
def original(tmp_path, *, close=True, rows=None, legacy=False, configure=None):
    with _bound_worker(tmp_path,partitions=('c',)) as (_,service,lease,work,_,store):
        journal,fence,bounds=service._journal,service._fence,service._bounds
        gap=saved_gap(bounds,rows)
        root=_root(service,work)
        if configure is not None:configure(journal,fence,bounds,root)
        cut=journal.register_checkpoint_storage(fence,binding=root,bounds=bounds)
        binding=_capture(root,service,lease,work)
        binding.update(schema='demiflow.checkpoint_capture.v2',role='material_only',gap=dict(**{k:v for k,v in stream().items() if k!='kind'},
            downstream_boundary=BOUNDARY,start_range=gap['coverage']))
        if legacy:binding['schema']='demiflow.checkpoint_capture.v1'
        key=capture_key(binding,root,legacy=legacy)
        if legacy:
            # Persist an original historical row. New admission must not create v1.
            from demiflow.execution.contracts.recovery_contract import document
            with journal.execution_guard(fence) as db:
                db.execute('INSERT INTO runtime_sources(action_id,document,checkpoint_cut_key) VALUES (?,?,?)',
                    (key,document(binding).decode(),cut))
        else:
            journal.register_checkpoint_capture(fence,cut_key=cut,capture_key=key,binding=binding,bounds=bounds)
        event=WorkerEvent('demiflow.dataflow_event.v4','checkpoint_gap_saved',identity('saved'),
            root['run_id'],root['attempt'],fence,lease.allocation_id,lease.boot_id,0,
            runtime_scope_id(root['plan_id'],root['attempt']),root['attempt'],None,
            dict(cut_id=root['cut_id'],capture_id=key,boundary_digest=BOUNDARY,gap=gap),work.work_id,3)
        if close:journal.close_checkpoint_storage(fence,cut_key=cut,bounds=bounds)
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


def test_disjoint_v2_segments_retry_and_all_original_receipts_required(tmp_path):
    """M03-X-dynamic-gap-installation: real 16/11 save and 15 SQL boundaries."""
    with original(tmp_path,close=False,rows=[[0,1]]) as (journal,fence,bounds,cut,key,event,root,_):
        first=journal.source_binding(key)
        other=thaw_json(first);gap=saved_gap(bounds,[[1,2]])
        other['gap']['start_range']=gap['coverage'];second=capture_key(other,root)
        assert second!=key and capture_key(first,root)==key
        for value,identifier in ((first,key),(other,second),(other,second),(first,key)):
            journal.register_checkpoint_capture(fence,cut_key=cut,capture_key=identifier,binding=value,bounds=bounds)
        with pytest.raises(DataflowError,match='FENCED'):
            journal.register_checkpoint_capture(fence,cut_key=cut,capture_key=key,binding=other,bounds=bounds)
        with pytest.raises(DataflowError,match='Immutable checkpoint capture'):
            journal.register_checkpoint_capture(fence,cut_key=cut,capture_key=key,
                binding={**first,'request_digest':identity('changed')},bounds=bounds)
        assert journal.source_binding(key)==first and journal.source_binding(second)==other
        journal.close_checkpoint_storage(fence,cut_key=cut,bounds=bounds)
        saved=replace(event,operation_id=identity('second saved'),
            payload={**thaw_json(event.payload),'capture_id':second,'gap':gap})
        assert not journal.retire_checkpoint_storage(fence,cut_key=cut,bounds=bounds,gap_receipts={second:saved})
        assert journal.source_binding(key)==first
        # A real saved body from the other range cannot retire this registration.
        swapped=replace(saved,payload={**thaw_json(saved.payload),'capture_id':key})
        with pytest.raises(DataflowError,match='FENCED'):
            journal.retire_checkpoint_storage(fence,cut_key=cut,bounds=bounds,gap_receipts={key:swapped,second:saved})
        assert journal.retire_checkpoint_storage(fence,cut_key=cut,bounds=bounds,gap_receipts={second:saved,key:event})
        assert journal.source_binding(cut) is None and journal.source_binding(second) is None


@pytest.mark.parametrize('range_value',[None,{},dict(kind='edge',through_route=0,blocks=[])])
def test_new_v2_missing_or_empty_range_never_falls_back_to_v1(tmp_path,range_value):
    with original(tmp_path,close=False) as (journal,fence,bounds,cut,key,_,root,_):
        value=journal.source_binding(key);legacy=capture_key(value,root,legacy=True)
        value['gap']['start_range']=range_value
        with pytest.raises(DataflowError):
            journal.register_checkpoint_capture(fence,cut_key=cut,capture_key=legacy,binding=value,bounds=bounds)
        assert journal.source_binding(legacy) is None


def test_v1_hash_history_replay_and_saved_receipt_without_new_v1_admission(tmp_path):
    with original(tmp_path,close=False,legacy=True) as (journal,fence,bounds,cut,key,event,root,_):
        value=journal.source_binding(key);work,=value['works'];gap=value['gap']
        # Exact historical v1 preimage, independent of the new implementation.
        assert key==identity(['checkpoint-gap-capture-v1',cut,value['unit_id'],gap['edge_id'],
            gap['producer_partition'],gap['target_partition'],gap['route_epoch'],gap['downstream_boundary'],
            work['work_id'],work['allocation_id'],work['boot_id'],work['assignment_epoch']])
        journal.register_checkpoint_capture(fence,cut_key=cut,capture_key=key,binding=value,bounds=bounds)
        altered=thaw_json(value);altered['gap']['downstream_boundary']='7'*64
        newer=capture_key(altered,root,legacy=True)
        with pytest.raises(DataflowError,match='INCOMPATIBLE_HISTORY'):
            journal.register_checkpoint_capture(fence,cut_key=cut,capture_key=newer,binding=altered,bounds=bounds)
        assert journal.source_binding(newer) is None and journal.source_binding(key)==value
        journal.close_checkpoint_storage(fence,cut_key=cut,bounds=bounds)
        assert journal.retire_checkpoint_storage(fence,cut_key=cut,bounds=bounds,gap_receipts={key:event})


@pytest.mark.parametrize('legacy',[False,True])
def test_range_authentication_before_physical_cleanup_and_unknown_exit_retains(tmp_path,monkeypatch,legacy):
    """Real 15 public cleanup; test-only 06 plan and 08 exit query providers.

    No saver receipt is fabricated. Unknown physical exit keeps the purpose,
    exact exit permits cleanup, and a corrupted range is fenced before 08.
    """
    from types import SimpleNamespace as NS
    from demiflow.execution.seal import sealed_plans
    from demiflow.execution.hosts.run_state import RunResourceState
    from demiflow.execution.contracts.recovery_contract import document
    def configure(journal,fence,bounds,root):
        root.update(schema='demiflow.checkpoint_storage.v2',reserved_bytes=None,plan_id=root['physical_digest'])
        physical=NS(schema='demiflow.physical_dataflow.v8',plan_id=root['plan_id'],plan_revision=0,
            checkpoint_storage_bytes=None,bounds=bounds,
            stages=tuple(NS(stage_id=u['stage_id'],partitions=(u['partition_id'],)) for u in root['logical_units']))
        facts=dict(schema='demiflow.dataflow_seal.v4',run_id=root['run_id'],action_id=root['action_id'],plan_id=root['plan_id'])
        journal.bind_source(fence,root['action_id']+'-dataflow-sealed',facts)
        def load(directory,action_id,**kwargs):
            assert directory==journal.directory and action_id==root['action_id']
            return dict(physical=physical,facts=facts)
        monkeypatch.setattr(sealed_plans,'load_execution_plan',load)
    with original(tmp_path,legacy=legacy,configure=configure) as (journal,fence,bounds,cut,key,_,root,_):
        value=journal.source_binding(key);owner,=value['works'];calls=[];exited=False
        def confirmed(self,**kw):
            assert self.journal is journal and kw.pop('_db') is not None
            assert kw==dict(run_id=root['run_id'],fence=fence,allocation_id=owner['allocation_id'],
                boot_id=owner['boot_id'],registered_boot=owner['boot_id'])
            calls.append(kw);return exited
        monkeypatch.setattr(RunResourceState,'confirmed_work_exit',confirmed)
        def cleanup():
            return journal.cleanup_checkpoint_storage(fence,root['action_id'],
                physical_digest=root['physical_digest'],closed_cut_ids=(root['cut_id'],))
        before=journal.storage_usage()
        result=cleanup();assert not result['retired'] and 'physical exit' in result['blocked'][0][1]
        assert journal.source_binding(key)==value
        if not legacy:
            altered=thaw_json(value);altered['gap']['start_range']['blocks'][0]['rows']=[[1,2]]
            with journal.execution_guard(fence) as db:
                db.execute('UPDATE runtime_sources SET document=? WHERE action_id=?',(document(altered).decode(),key))
            count=len(calls)
            with pytest.raises(DataflowError,match='FENCED'):cleanup()
            assert len(calls)==count and journal.source_binding(cut)==root
            with journal.execution_guard(fence) as db:
                db.execute('UPDATE runtime_sources SET document=? WHERE action_id=?',(document(value).decode(),key))
        exited=True
        assert cleanup()=={'retired':(root['cut_id'],),'blocked':()}
        assert journal.storage_usage()==before and journal.source_binding(key) is None
        assert cleanup()=={'retired':(),'blocked':()}
