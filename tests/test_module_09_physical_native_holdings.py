"""Native admission preserves physical roots across real owner/work lifetimes."""
from dataclasses import replace
import pytest
import pyarrow as pa
from demiflow.execution.contracts.buffer_layout import NativeHoldingSnapshot, native_buffer_holding_facts
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.frame_workspace import FrameWorkspace
from test_runtime_v3_s import make_bounds


def setup():
    bounds=make_bounds(max_resident_bytes=8*1024**2)
    wake=[]
    frame=FrameWorkspace(bounds.max_resident_bytes,wake.append)
    for owner in ('source-work1','output-work2','capture-old'):
        frame.register_native_owner(owner,bounds=bounds)
    batch=pa.record_batch([pa.array(range(1024))],names=['x'])
    return bounds,frame,wake,batch


def test_ordinary_calls_need_no_native_owner_but_later_native_input_keeps_full_parent():
    from demiflow.execution.kernels.concurrent_calls import _CallHoldings
    from demiflow.execution.worker.arrow_output import _native_batch_records
    from demiflow.execution.contracts.dataflow import Record
    from test_runtime_v3_k import rec
    bounds = make_bounds(max_resident_bytes=8 << 20)
    wake = []
    frame = FrameWorkspace(bounds.max_resident_bytes, wake.append)
    calls = _CallHoldings(bounds, bounds.max_resident_bytes, frame)
    ordinary = rec({'id': 1})
    for _ in range(3):
        calls.replace(('input', 0), (ordinary,))
        assert calls.physical_size > ordinary.encoded_bytes
        calls.replace(('input', 0), ())
    assert not frame._native.owners and not wake and calls.physical_size == 0
    batch = pa.record_batch([pa.array(range(1024))], names=['x'])
    rows = _native_batch_records(batch.slice(100, 1), owner=batch, bounds=bounds,
        admit=lambda _: None, make_record=lambda i, row, size: Record('f' * 64, {}, None, row, size, i))
    calls.replace(('input', 0), rows)
    assert frame._native.body_bytes == batch.get_total_buffer_size()
    calls.replace(('input', 0), (ordinary,))
    assert frame._native.body_bytes == 0 and calls.physical_size > ordinary.encoded_bytes
    calls.replace(('input', 0), ())
    assert calls.physical_size == 0


def test_parent_union_across_work_and_capture_and_last_release():
    bounds,frame,wake,batch=setup()
    left=native_buffer_holding_facts(batch.slice(0,1),bounds=bounds)
    right=native_buffer_holding_facts(batch.slice(999,1),bounds=bounds)
    assert left.parent_spans==right.parent_spans
    frame.update_native_holdings('source-work1',NativeHoldingSnapshot(1,(('source',left),), non_native_retained_bytes=0))
    one=frame.native_bytes
    frame.update_native_holdings('output-work2',NativeHoldingSnapshot(1,(('output',right),), non_native_retained_bytes=0))
    assert frame._native.body_bytes==left.backing_bytes
    assert frame.native_bytes-one==right.layout_bytes+1024
    frame.update_native_holdings('capture-old',NativeHoldingSnapshot(3,(('saved',left),), non_native_retained_bytes=0))
    assert frame._native.body_bytes==left.backing_bytes
    frame.update_native_holdings('source-work1',NativeHoldingSnapshot(2,(), non_native_retained_bytes=0))
    frame.retire_native_owner('source-work1')
    frame.update_native_holdings('output-work2',NativeHoldingSnapshot(2,(), non_native_retained_bytes=0))
    frame.retire_native_owner('output-work2')
    assert frame._native.body_bytes==left.backing_bytes
    frame.update_native_holdings('capture-old',NativeHoldingSnapshot(4,(), non_native_retained_bytes=0))
    frame.retire_native_owner('capture-old')
    assert frame.native_bytes==0 and frame.query()==frame.limit
    assert 'native' in wake


def test_call_native_addition_reports_once_and_replacement_keeps_coexisting_roots(monkeypatch):
    from demiflow.execution.kernels.concurrent_calls import _CallHoldings
    from demiflow.execution.worker.arrow_output import _native_batch_records
    from demiflow.execution.contracts.dataflow import Record

    bounds, frame, _, batch = setup()
    other = pa.record_batch([pa.array(range(2048))], names=['x'])
    def rows(value):
        return _native_batch_records(value.slice(0, 2), owner=value, bounds=bounds,
            admit=lambda _: None, make_record=lambda i, row, size: Record('f' * 64, {}, None, row, size, i))
    left, right = rows(batch), rows(other)
    calls = _CallHoldings(bounds, bounds.max_resident_bytes, frame)
    report, account = [], frame.account_native
    def observe(provider, snapshot, **kwargs):
        result = account(provider, snapshot, **kwargs)
        report.append((frame._native.body_bytes, dict(calls.roots)))
        return result
    monkeypatch.setattr(frame, 'account_native', observe)
    key = ('input', 0)
    calls.replace(key, left[:1])
    assert report == [(batch.get_total_buffer_size(), {})]
    report.clear()
    calls.replace(key, left[1:])
    assert report == [(batch.get_total_buffer_size(), {key: left[:1]})]
    report.clear()
    calls.replace(key, right[:1])
    assert report == [
        (batch.get_total_buffer_size() + other.get_total_buffer_size(), {key: left[1:]}),
        (other.get_total_buffer_size(), {key: right[:1]}),
    ]
    report.clear()
    calls.replace(key, ())
    assert report == [(0, {})]


def test_call_native_replacement_cannot_spend_the_still_live_old_parent():
    from demiflow.execution.kernels.concurrent_calls import _CallHoldings
    from demiflow.execution.worker.arrow_output import _native_batch_records
    from demiflow.execution.contracts.dataflow import Record

    bounds, frame, _, batch = setup()
    other = pa.record_batch([pa.array(range(1024))], names=['x'])
    def rows(value):
        return _native_batch_records(value.slice(0, 1), owner=value, bounds=bounds,
            admit=lambda _: None, make_record=lambda i, row, size: Record('f' * 64, {}, None, row, size, i))
    left, right = rows(batch), rows(other)
    calls = _CallHoldings(bounds, bounds.max_resident_bytes, frame)
    key = ('input', 0)
    calls.replace(key, left)
    revision = calls.index.native_revision
    frame.limit = frame._used() + other.get_total_buffer_size() // 2
    with pytest.raises(DataflowError, match='physical workspace'):
        calls.replace(key, right)
    assert calls.roots == {key: left}
    assert calls.index.native_revision == revision
    assert frame._native.body_bytes == batch.get_total_buffer_size()
    calls.replace(key, ())
    assert frame._native.body_bytes == 0


def test_codec_union_preserves_registered_and_temporary_identity_proofs():
    bounds, frame, _, batch = setup()
    registered = native_buffer_holding_facts(batch.slice(0, 1), bounds=bounds)
    additional = native_buffer_holding_facts(batch.slice(900, 1), bounds=bounds)
    frame.update_native_holdings('source-work1', NativeHoldingSnapshot(
        1, (('live', registered),), non_native_retained_bytes=17))
    original = frame.native_bytes
    index = frame._native
    assert index.composed_size(iter(())) == original
    assert index.composed_size(iter((registered, registered))) == original
    expected = original + additional.layout_bytes + 512
    assert index.composed_size(iter((registered, additional, additional))) == expected
    assert frame.native_bytes == original and len(index.blocks) == 1
    for basis in (
            (replace(registered, layout_bytes=registered.layout_bytes + 1),),
            (additional, replace(additional, layout_bytes=additional.layout_bytes + 1))):
        with pytest.raises(DataflowError, match='original native identity'):
            index.composed_size(iter(basis))
        assert frame.native_bytes == original and len(index.blocks) == 1
    frame.update_native_holdings('source-work1', NativeHoldingSnapshot(
        2, (), non_native_retained_bytes=0))
    assert index.body_bytes == index.layout_bytes == 0


def test_copy_is_charged_and_bad_revision_does_not_change_owner():
    bounds,frame,_,batch=setup()
    original=native_buffer_holding_facts(batch,bounds=bounds)
    copied=native_buffer_holding_facts(pa.record_batch([pa.array(batch.column(0).to_pylist())],names=['x']),bounds=bounds)
    first=NativeHoldingSnapshot(2,(('live',original),), non_native_retained_bytes=0)
    frame.update_native_holdings('source-work1',first)
    held=frame.native_bytes
    frame.update_native_holdings('source-work1',first)
    assert frame.native_bytes==held
    for owner,value in [('unknown',first),('source-work1',NativeHoldingSnapshot(1,(), non_native_retained_bytes=0)),
                        ('source-work1',NativeHoldingSnapshot(2,(), non_native_retained_bytes=0)),
                        ('source-work1',NativeHoldingSnapshot(2,(('live',copied),), non_native_retained_bytes=0))]:
        with pytest.raises(DataflowError,match='owner|revision|hold_id'):
            frame.update_native_holdings(owner,value)
        assert frame.native_bytes==held
    with pytest.raises(DataflowError,match='last actual release'):
        frame.retire_native_owner('source-work1')
    frame.update_native_holdings('output-work2',NativeHoldingSnapshot(1,(('copy',copied),), non_native_retained_bytes=0))
    assert frame._native.body_bytes==original.backing_bytes+copied.backing_bytes


def test_one_byte_short_rejects_before_exposure_and_retry_keeps_revision():
    bounds,frame,_,batch=setup()
    facts=native_buffer_holding_facts(batch,bounds=bounds)
    snapshot=NativeHoldingSnapshot(1,(('proposed',facts),), non_native_retained_bytes=0)
    proposed=frame._native.prepare('source-work1',snapshot)
    needed=frame._used()+proposed[-1]
    frame.limit=needed-1
    with pytest.raises(DataflowError,match='physical workspace'):
        frame.update_native_holdings('source-work1',snapshot)
    assert frame._native.owners['source-work1'][:2]==(-1,{})
    frame.limit=needed
    frame.update_native_holdings('source-work1',snapshot)
    assert frame._native.owners['source-work1'][0]==1


@pytest.mark.parametrize('codec_basis', [False, True])
def test_metadata_revision_keeps_native_roots_and_refuses_one_byte_short(codec_basis):
    bounds, frame, _, batch = setup()
    facts = native_buffer_holding_facts(batch.slice(0, 1), bounds=bounds)
    held = (('live', facts),)
    frame.update_native_holdings('source-work1', NativeHoldingSnapshot(
        1, held, non_native_retained_bytes=64))
    native = frame.native_bytes
    with frame.business_scope():
        if codec_basis:
            extra = native_buffer_holding_facts(batch.slice(900, 1), bounds=bounds)
            included = extra.backing_bytes + extra.layout_bytes
            frame.claim('business', included + 17, native_basis=(
                {'facts': extra, 'included_bytes': included},))
        used = frame._used()
        snapshot = NativeHoldingSnapshot(2, held, non_native_retained_bytes=4096)
        proposal = frame._native.prepare('source-work1', snapshot)
        needed = used + proposal[-1]
        frame.limit = needed - 1
        with pytest.raises(DataflowError, match='physical workspace'):
            frame.update_native_holdings('source-work1', snapshot)
        assert frame._native.owners['source-work1'][0] == 1
        assert frame.native_bytes == native and frame._used() == used
        frame.limit = needed
        frame.update_native_holdings('source-work1', snapshot)
        assert frame.native_bytes == native + 4096 - 64
        assert frame._used() == used + 4096 - 64
        assert frame._native.body_bytes == batch.get_total_buffer_size()
        frame.update_native_holdings('source-work1', NativeHoldingSnapshot(
            3, held, non_native_retained_bytes=0))
        assert frame.native_bytes == native - 64 and frame._used() == used - 64
    frame.update_native_holdings('source-work1', NativeHoldingSnapshot(
        4, (), non_native_retained_bytes=0))
    assert frame._native.body_bytes == 0


def test_original14_capture_uses_same_physical_parent_account_until_last_exit():
    from functools import partial
    from demiflow.execution.storage.segments import RecordBlocks
    from demiflow.execution.storage.block_capture import capture_record_blocks
    from test_module_14_public_contracts import MemoryStore
    import gc
    bounds,frame,wake,batch=setup()
    live=RecordBlocks(MemoryStore(),bounds,'p',check_stop=None)
    # Original bounded writer callback; neither a test private-holder walk nor
    # a replacement14 capture implementation participates in accounting.
    live.bind_frame_accounting(lambda fn,*a,**kw:fn(*a,**{k:v for k,v in kw.items()
        if not k.startswith('_frame_')}), metadata_accounted=False)
    live.bind_native_accounting(partial(frame.account_native,bounds=bounds),bounds=bounds)
    live.append_arrow_batch(batch.slice(1,2),durable=False)
    captured=capture_record_blocks(live,bounds=bounds)
    assert frame._native.body_bytes==batch.get_total_buffer_size()
    assert frame.provider_extra_bytes(live)<live.retained_bytes
    assert frame.provider_extra_bytes(captured)<captured.retained_bytes
    live.close()
    assert frame._native.body_bytes==batch.get_total_buffer_size()
    captured.close()
    assert frame._native.body_bytes==frame._native.layout_bytes==0
    del captured,live
    gc.collect()
    assert not frame._native_providers


def test_last_actual_release_can_fund_removal_at_full_window():
    bounds,frame,_,batch=setup()
    facts=native_buffer_holding_facts(batch,bounds=bounds)
    frame.update_native_holdings('source-work1',NativeHoldingSnapshot(1,(('live',facts),), non_native_retained_bytes=0))
    frame.limit=frame._used()
    frame.update_native_holdings('source-work1',NativeHoldingSnapshot(2,(), non_native_retained_bytes=0))
    assert frame._native.body_bytes==0


def test_generic_batch_and_call_roots_share_parent_and_keep_callback_output_live():
    from demiflow.execution.worker.arrow_output import _native_batch_records
    from demiflow.execution.contracts.dataflow import Record
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.kernels.operator import _SpoolHolding
    from demiflow.execution.kernels.concurrent_calls import _CallHoldings
    bounds,frame,_,batch=setup()
    records=_native_batch_records(batch.slice(0,2),owner=batch,bounds=bounds,admit=lambda _:None,
        make_record=lambda i,row,size:Record(identity(['native',i]),{},None,row,size,i))
    left=_SpoolHolding(bounds,frame)
    for record in records:
        _,update=left.prepare(record);left.commit(update)
    calls=_CallHoldings(bounds,bounds.max_resident_bytes,frame)
    calls.replace(('input',0),records)
    calls.replace(('output',0),records[:1],actual_output=True)
    assert frame._native.body_bytes==batch.get_total_buffer_size()
    assert left.physical_size==left.size-left.block_bytes-left.backing_bytes
    assert calls.physical_size<calls.size
    left.clear()
    calls.replace(('input',0),())
    assert frame._native.body_bytes==batch.get_total_buffer_size()
    calls.replace(('output',0),())
    assert frame._native.body_bytes==0


def test_generic_hold_rejection_never_installs_unadmitted_body():
    from demiflow.execution.worker.arrow_output import _native_batch_records
    from demiflow.execution.contracts.dataflow import Record
    from demiflow.execution.kernels.operator import _SpoolHolding
    bounds,frame,_,batch=setup()
    records=_native_batch_records(batch.slice(0,1),owner=batch,bounds=bounds,admit=lambda _:None,
        make_record=lambda i,row,size:Record('f'*64,{},None,row,size,i))
    holding=_SpoolHolding(bounds,frame)
    _,update=holding.prepare(records[0])
    frame.limit=frame._used()+511
    with pytest.raises(DataflowError,match='physical workspace'):
        holding.commit(update)
    assert holding.blocks=={} and holding.rows==0 and not frame._native_providers


def test_actual_callback_output_violation_is_retained_until_original_exit():
    from demiflow.execution.worker.arrow_output import _native_batch_records
    from demiflow.execution.contracts.dataflow import Record
    from demiflow.execution.kernels.concurrent_calls import _CallHoldings
    bounds,frame,_,batch=setup()
    records=_native_batch_records(batch.slice(0,1),owner=batch,bounds=bounds,admit=lambda _:None,
        make_record=lambda i,row,size:Record('f'*64,{},None,row,size,i))
    calls=_CallHoldings(bounds,bounds.max_resident_bytes,frame)
    frame.limit=frame._used()+4096
    with pytest.raises(DataflowError,match='Actual invocation output'):
        calls.replace(('producer',0),records,actual_output=True)
    assert calls.roots[('producer',0)]==records
    assert frame._native.body_bytes==batch.get_total_buffer_size()
    calls.replace(('producer',0),())
    assert frame._native.body_bytes==0 and not calls.roots


def test_uninstalled_local_candidate_keeps_root_until_candidate_really_exits():
    import gc,weakref
    from demiflow.execution.worker.arrow_output import _native_batch_records
    from demiflow.execution.contracts.dataflow import Record
    from demiflow.execution.kernels.operator import _SpoolHolding
    bounds,frame,_,batch=setup()
    records=_native_batch_records(batch.slice(0,1),owner=batch,bounds=bounds,admit=lambda _:None,
        make_record=lambda i,row,size:Record('f'*64,{},None,row,size,i))
    candidate=_SpoolHolding(bounds,frame)
    _,update=candidate.prepare(records[0]);candidate.commit(update)
    assert frame._native.body_bytes==batch.get_total_buffer_size()
    pin=weakref.ref(candidate)
    del candidate
    gc.collect()
    assert pin() is None and frame._native.body_bytes==0 and not frame._native_providers


def native_records(batch, bounds):
    from demiflow.execution.worker.arrow_output import _native_batch_records
    from demiflow.execution.contracts.dataflow import Record
    from demiflow.execution.contracts.recovery_contract import identity
    return _native_batch_records(batch.slice(0,2),owner=batch,bounds=bounds,admit=lambda _:None,
        make_record=lambda i,row,size:Record(identity(['output',i]),{},None,row,size,i))


def test_delivery_output_keeps_original_hold_through_failed_publish_and_handoff():
    from types import SimpleNamespace as NS
    from demiflow.execution.worker.delivery_blocks import DeliveryBlocks
    from demiflow.execution.kernels.operator import _SpoolHolding
    bounds,frame,_,batch=setup()
    rows=native_records(batch,bounds)
    peer_hold=_SpoolHolding(bounds,frame)
    runner=NS(bounds=bounds,e=NS(_frame_workspace=frame,_channels=NS(
        reader_credit=lambda *args:dict(rows_left=8,bytes_left=bounds.max_batch_bytes))),
        _frame_call=lambda fn,*args,**kwargs:fn(*args,**kwargs))
    edge=NS(edge_id='e',consumer='c')
    spec=NS(route_epoch=1,credit_rows=8,credit_bytes=bounds.max_batch_bytes,channel_id='ch')
    blocks=DeliveryBlocks(runner,{})
    for i,row in enumerate(rows):
        blocks.append(row,edge=edge,spec=spec,target='p',delivery=str(i),sequence=i,release=None)
    assert frame._native.body_bytes==batch.get_total_buffer_size()
    assert blocks.retained_bytes < blocks._holding.size + 4096
    def fail(*args,**kwargs):raise ConnectionError('original publication outcome unknown')
    runner._publish_records=fail
    with pytest.raises(ConnectionError):blocks.flush(reason='eoi')
    assert len(blocks.pending)==1 and blocks._holding.rows==2
    assert frame._native.body_bytes==batch.get_total_buffer_size()
    def publish(records,**kwargs):
        for record in records:
            _,update=peer_hold.prepare(record);peer_hold.commit(update)
    runner._publish_records=publish
    blocks.flush(reason='eoi')
    assert not blocks and not blocks._holding.rows
    blocks.close()
    assert frame._native.body_bytes==batch.get_total_buffer_size()
    peer_hold.clear()
    assert frame._native.body_bytes==0


def test_chunk_output_original_append_rejects_before_exposure_and_close_releases():
    from types import SimpleNamespace as NS
    from demiflow.execution.worker.chunk_output import ChunkOutput
    from demiflow.execution.kernels.operator import _SpoolHolding
    bounds,frame,_,batch=setup()
    rows=native_records(batch,bounds)
    # The closed chunk vector is test input; the production append/close and
    # physical admission are real. No compile or transport grant is invented.
    runner=NS(bounds=bounds,e=NS(_frame_workspace=frame),
        services=NS(check_stop=lambda:None),_frame_call=lambda fn,*a,**kw:fn(*a,**kw))
    output=ChunkOutput.__new__(ChunkOutput)
    output.runner=runner;output.max_rows=2;output.max_body_bytes=bounds.max_resident_bytes
    output.records=();output.rows=output.bytes=output._held=0
    output._blocks=output._sealed=None;output._closed=False
    output._holding=_SpoolHolding(bounds,frame)
    original=frame.limit;frame.limit=frame._used()+511
    with pytest.raises(DataflowError,match='physical workspace'):output.append(rows[0])
    assert not output.records and output.rows==0 and not output._holding.blocks
    frame.limit=original
    for row in rows:output.append(row)
    assert output.rows==2 and frame._native.body_bytes==batch.get_total_buffer_size()
    assert output.retained_bytes==output._holding.physical_size < output._held
    output.close()
    assert frame._native.body_bytes==0
