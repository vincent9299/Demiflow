"""Q3 real11/16 projection, admission, ownership and last-release contracts."""
from dataclasses import replace
import gc
import weakref
import numpy as np
import pytest
from demiflow.execution.contracts import buffer_layout as contract
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.exchange.dataflow_transport import read_peer
from demiflow.execution.exchange.peer_residual import native_and_residual_bytes
from test_d11_transports import bounds, pair, record


def test_residual_is_explicit_ordinary_body_not_old_total_subtraction(bounds):
    a,b=pair(bounds,shared=True)
    row=record({'name':'ordinary '*200,'value':123})
    locator=a.put((row,),format='records',row_count=1,encoded_bytes=row.encoded_bytes,carriers=('local_channel',),deadline_ms=500)
    snap=a.native_holdings(bounds=bounds)
    assert not snap.holdings and snap.non_native_retained_bytes>len(row.inline['name'])
    assert a.native_holdings(bounds=bounds) is snap
    revision=snap.revision
    del snap;gc.collect()
    new=a.native_holdings(bounds=bounds);assert new.revision>revision
    del new;gc.collect();a.release(locator['key']);a.close();b.close()


def test_shared_parent_borrow_capture_and_old_query_pins_are_all_charged(bounds):
    a,b=pair(bounds,shared=True);accepted={}
    def account(owner,snap):
        accepted[id(owner)]=(snap.revision,tuple((k,f.identity) for k,f in snap.holdings),snap.non_native_retained_bytes)
    a.bind_native_accounting(account,bounds=bounds);b.bind_native_accounting(account,bounds=bounds)
    parent=np.arange(2048);parent.flags.writeable=False
    from demiflow.execution.contracts.dataflow import describe_buffer_block
    row=record({'a':parent[100:110]})
    original=describe_buffer_block((row,),bounds=bounds)
    block=replace(original,buffers=(memoryview(parent).cast('B')[800:880],),owner=parent,resident_bytes=parent.nbytes)
    locator=a.put(block,format='buffer_views',row_count=1,encoded_bytes=row.encoded_bytes,carriers=('local_channel',),deadline_ms=500)
    root=read_peer(locator,bounds=bounds,receiver=b.endpoint,transport=b,deadline_ms=500,on_released=lambda:None)
    first=b.native_holdings(bounds=bounds)
    assert first.holdings[0][1].backing_bytes>=parent.nbytes
    capture=root.retain();second=b.native_holdings(bounds=bounds)
    assert second.revision>first.revision and second.non_native_retained_bytes>first.non_native_retained_bytes
    root.close();capture.close();gc.collect()
    assert b.drain_releases()==0  # Both actual query pins still retain the body.
    old_bytes=b.native_holdings(bounds=bounds).non_native_retained_bytes
    del first;gc.collect()
    latest=b.native_holdings(bounds=bounds)
    assert latest.non_native_retained_bytes<old_bytes
    del second,latest;gc.collect();assert b.drain_releases()==1
    assert accepted[id(b)][2]==0
    a.release(locator['key']);assert accepted[id(a)][2]==0
    a.close();b.close()


def test_metadata_growth_is_admitted_before_retain_and_rejected_proposal_is_atomic(bounds):
    a,b=pair(bounds,shared=True);accepted=[];refuse=[False]
    def account(owner,snap):
        if refuse[0]:raise DataflowError('CAPACITY_PENDING','Q3 original account refused')
        accepted.append((snap.revision,snap.non_native_retained_bytes))
    b.bind_native_accounting(account,bounds=bounds)
    row=record({'a':np.arange(128)})
    locator=a.put((row,),format='records',row_count=1,encoded_bytes=row.encoded_bytes,carriers=('local_channel',),deadline_ms=500)
    root=read_peer(locator,bounds=bounds,receiver=b.endpoint,transport=b,deadline_ms=500,on_released=lambda:None)
    before=accepted[-1];refuse[0]=True
    with pytest.raises(DataflowError,match='account refused'):root.retain()
    assert accepted[-1]==before and root.body is not None
    refuse[0]=False;b.drain_releases();assert accepted[-1][1]==before[1]
    root.close();gc.collect();b.drain_releases();a.release(locator['key']);a.close();b.close()


def test_exact_full_projection_admitted_and_one_byte_short_is_rejected(bounds):
    # Only09's account is a numeric contract consumer here. All buffers,
    # metadata, descriptors and lifetime transitions are the actual11 code.
    a,b=pair(bounds,shared=True);maximum=[2**63-1];accepted=[];proposed=[]
    def account(owner,snap):
        fee=native_and_residual_bytes(snap.holdings,snap.non_native_retained_bytes)
        proposed.append(fee)
        if fee>maximum[0]:raise DataflowError('CAPACITY_PENDING','one byte short')
        accepted.append(fee)
    a.bind_native_accounting(account,bounds=bounds)
    row=record({'a':np.arange(128)})
    put=lambda:a.put((row,),format='records',row_count=1,encoded_bytes=row.encoded_bytes,carriers=('local_channel',),deadline_ms=500)
    locator=put();required=accepted[-1];a.release(locator['key']);assert accepted[-1]==0
    maximum[0]=required-1
    with pytest.raises(DataflowError,match='one byte short'):put()
    gc.collect();a.drain_releases();assert accepted[-1]==0
    maximum[0]=required;locator=put();assert accepted[-1]==required
    a.release(locator['key']);a.close();b.close()


def test_inflight_receive_reservation_and_snapshot_shell_release_advance_revision(bounds):
    a,b=pair(bounds,shared=True);values=[]
    b.bind_native_accounting(lambda owner,snap:values.append((snap.revision,snap.non_native_retained_bytes)),bounds=bounds)
    with b._receiving_slot(a.endpoint,1024):
        assert values[-1][1]>=1024
    assert values[-1][1]==0 and values[-1][0]>values[-2][0]
    snap=b.native_holdings(bounds=bounds);value=values[-1]
    assert value[1]>=512 and weakref.ref(snap)() is snap
    del snap;gc.collect();b.drain_releases()
    assert values[-1][1]==0 and values[-1][0]>value[0]
    a.close();b.close()


def test_rejected_query_is_never_reused_as_an_accepted_snapshot(bounds):
    a,b=pair(bounds,shared=True);refused=[False];accepted=[]
    def account(owner,snapshot):
        if refused[0]:raise DataflowError('CAPACITY_PENDING','query refused')
        accepted.append(snapshot.non_native_retained_bytes)
    a.bind_native_accounting(account,bounds=bounds);before=accepted[:];refused[0]=True
    with pytest.raises(DataflowError,match='query refused') as held_error:a.native_holdings(bounds=bounds)
    # Preserve the traceback (and its actual query shell) across the retry.
    with pytest.raises(DataflowError,match='query refused'):a.native_holdings(bounds=bounds)
    assert held_error.value and accepted==before
    refused[0]=False;snapshot=a.native_holdings(bounds=bounds)
    assert snapshot.non_native_retained_bytes>=1024
    del held_error,snapshot;gc.collect();a.drain_releases()
    assert accepted[-1]==0
    a.close();b.close()


def test_output_and_copy_are_admitted_before_native_allocation(bounds,monkeypatch):
    from demiflow.execution.exchange import dataflow_transport as transport
    a,b=pair(bounds,shared=True);refused=[False];allocations=[]
    def account(owner,snapshot):
        if refused[0]:raise DataflowError('CAPACITY_PENDING','before native allocation')
    a.bind_native_accounting(account,bounds=bounds)
    native=transport._memfd
    def allocated(name):allocations.append(name);return native(name)
    monkeypatch.setattr(transport,'_memfd',allocated);refused[0]=True
    with pytest.raises(DataflowError,match='before native allocation'):a.allocate_output(128,deadline_ms=500)
    assert allocations==[] and not a._allocations
    row=record({'a':np.arange(128)})
    from demiflow.execution.contracts.dataflow import describe_buffer_block
    body=describe_buffer_block((row,),bounds=bounds)
    with pytest.raises(DataflowError,match='before native allocation'):
        a.put(body,format='buffer_views',row_count=1,encoded_bytes=row.encoded_bytes,carriers=('shm',),deadline_ms=500)
    assert allocations==[]
    refused[0]=False;gc.collect();a.close(cancelled=True);b.close()


def test_local_read_preflight_does_not_charge_native_parent_twice(bounds):
    a,b=pair(bounds,shared=True)
    row=record({'a':np.arange(65536)})
    locator=a.put((row,),format='records',row_count=1,encoded_bytes=row.encoded_bytes,carriers=('local_channel',),deadline_ms=500)
    requests=[]
    def frame_call(function,*args,**kwargs):
        if function.__name__=='admit_workspace':requests.append(args[0])
        return function(*args,**kwargs)
    root=read_peer(locator,bounds=bounds,receiver=b.endpoint,transport=b,deadline_ms=500,on_released=lambda:None,frame_call=frame_call)
    assert requests and max(requests)<row.inline['a'].nbytes
    root.close();gc.collect();b.drain_releases();a.release(locator['key']);a.close();b.close()


def test_private_allocator_descendants_keep_original_hold_until_actual_exit(bounds,monkeypatch):
    from demiflow.execution.exchange import dataflow_transport as transport
    monkeypatch.setattr(transport,'shared_memory_supported',lambda:False)
    a,b=pair(bounds,shared=True)
    output=a.allocate_output(128,alignment=1,deadline_ms=500)
    output.buffer[:]=bytes(128);child=output.buffer[:]
    layout=dict(schema='demiflow.buffer_layout.v1',records=[dict(value_index=1)],values=[
        dict(kind='bytes',buffer_index=0,offset=0,length=128),dict(kind='mapping',fields=[['body',0]])],buffers=[dict(length=128,alignment=1)])
    with pytest.raises(BufferError):output.seal(layout)
    with pytest.raises(BufferError):output.close()
    assert a.unpublished_outputs(None) and a.retained_bytes>=128
    del child;output.close()
    output=a.allocate_output(128,alignment=1,deadline_ms=500)
    output.buffer[:]=bytes(128)
    block=output.seal(layout);view=block.buffers[0][10:20]
    with pytest.raises(BufferError):output.close()
    del output,block;gc.collect();assert a.drain_releases()==0
    assert bytes(view)==bytes(10)
    del view;gc.collect();assert a.drain_releases()==1 and a.retained_bytes==0
    a.close();b.close()


def test_private_copy_account_failure_retries_same_sealed_allocation(bounds,monkeypatch):
    from demiflow.execution.exchange import dataflow_transport as transport
    monkeypatch.setattr(transport,'shared_memory_supported',lambda:False)
    a,b=pair(bounds,shared=True);refused=[True]
    def account(owner,snapshot):
        if refused[0] and any(key.endswith(':1') for key,_ in snapshot.holdings):
            refused[0]=False
            raise DataflowError('CAPACITY_PENDING','private seal retry')
    a.bind_native_accounting(account,bounds=bounds)
    output=a.allocate_output(128,alignment=1,deadline_ms=500);output.buffer[:]=bytes(range(128))
    layout=dict(schema='demiflow.buffer_layout.v1',records=[dict(value_index=1)],values=[
        dict(kind='bytes',buffer_index=0,offset=0,length=128),dict(kind='mapping',fields=[['body',0]])],buffers=[dict(length=128,alignment=1)])
    with pytest.raises(DataflowError,match='private seal retry'):output.seal(layout)
    body=output.seal(layout);assert bytes(body.buffers[0])==bytes(range(128))
    del body;gc.collect();output.close();a.close();b.close()


def test_native_owner_keeps_ordinary_record_roots_in_residual(bounds):
    from demiflow.execution.contracts.dataflow import describe_buffer_block
    a,b=pair(bounds,shared=True)
    row=record({'a':np.arange(16)})
    body=describe_buffer_block((row,),bounds=bounds)
    ordinary=record({'description':'retained owner '+('x'*16384)})
    body=replace(body,owner=(ordinary,))
    locator=a.put(body,format='buffer_views',row_count=1,encoded_bytes=row.encoded_bytes,carriers=('local_channel',),deadline_ms=500)
    snapshot=a.native_holdings(bounds=bounds)
    assert snapshot.non_native_retained_bytes>len(ordinary.inline['description'])
    del snapshot;gc.collect();a.release(locator['key']);a.close();b.close()


def test_cached_native_projection_reuses_original_frozen_layout_with_small_query_workspace(bounds):
    from demiflow.execution.contracts.dataflow import describe_buffer_block
    from demiflow.execution.contracts.record_codec import codec_workspace_scope
    a, b = pair(bounds, shared=True)
    row = record({('field-' + str(i)): np.arange(2) for i in range(48)})
    block = describe_buffer_block((row,), bounds=bounds)
    locator = a.put(block, format='buffer_views', row_count=1, encoded_bytes=row.encoded_bytes,
        carriers=('local_channel',), deadline_ms=500)
    accepted = []
    def query_workspace(peak, retained, maximum, *, native_basis):
        # The existing layout and full native parent remain held by the peer.
        # The second query needs just fresh facts/index shells, not another
        # thaw/freeze of all 48 original field descriptors.
        assert peak <= 8192
        accepted.append(peak)
    with codec_workspace_scope(query_workspace):
        snapshot = a.native_holdings(bounds=bounds)
    assert accepted and len(snapshot.holdings) == 1
    assert snapshot.holdings[0][1].block is a._buffers[locator['key']].snapshot_value
    assert snapshot.holdings[0][1].backing_bytes == block.resident_bytes
    del snapshot
    gc.collect()
    a.release(locator['key'])
    a.close()
    b.close()
