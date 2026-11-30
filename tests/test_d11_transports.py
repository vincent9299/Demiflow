"""Real D11 bounded transports and physically retained native views."""
from dataclasses import replace
import gc
import hashlib
import os
import pytest
import numpy as np

from demiflow.planning.dataflow_policy import resolve_runtime_policy
from demiflow.execution.contracts.dataflow import Record, TransportEndpoint, describe_buffer_block, restore_buffer_block
from demiflow.execution.contracts.record_codec import _typed_shape, encode_frame, iter_record_frames
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.exchange.dataflow_transport import PeerBuffers, read_peer, select_transport


@pytest.fixture
def bounds():
    return replace(resolve_runtime_policy({}, {}, provider='local')[1], timeout_ms=500,
                   max_resident_bytes=2**22, max_open_files=32, max_pending_events=32)


def endpoint(name, *, process='process', host='host'):
    return TransportEndpoint(name, None, 'boot-' + name, host, process, 'domain',
        ('local_ref', 'local_channel', 'shm', 'tcp'), ('records', 'record_frames', 'buffer_views'))


def record(value):
    return Record('a'*64, {'source':'source','position':0}, None, value,
                  _typed_shape(value, 2**22)[0], 0)


def pair(bounds, *, same_process=True, shared=False):
    a = PeerBuffers(bounds=bounds, endpoint=endpoint('a'), shared_min_bytes=1)
    b = PeerBuffers(bounds=bounds, endpoint=endpoint('b', process='process' if same_process else 'other'), shared_min_bytes=1)
    a.bind_peer(b.endpoint, shared_allowed=shared)
    b.bind_peer(a.endpoint, shared_allowed=shared)
    return a, b


def test_local_view_blocks_release_and_retirement_until_last_child_dies(bounds):
    a, b = pair(bounds,shared=True)
    row = record({'array':np.arange(10)})
    locator = a.put((row,), format='records', row_count=1, encoded_bytes=row.encoded_bytes,
                    carriers=('local_channel',), deadline_ms=500)
    done = []
    borrowed = read_peer(locator, bounds=bounds, receiver=b.endpoint, transport=b,
                         deadline_ms=500, on_released=lambda:done.append('released'))
    child = borrowed.body[0].inline['array'][2:]
    borrowed.close(); gc.collect()
    assert b.drain_releases() == 0 and not done
    assert not b.retire_peer(a.endpoint.identity)
    assert not a.retire_peer(b.endpoint.identity)
    assert b.retained_bytes > 0
    np.testing.assert_array_equal(child, np.arange(2,10))
    del child; gc.collect()
    assert b.drain_releases() == 1 and done == ['released']
    assert b.retire_peer(a.endpoint.identity)
    assert a.retire_peer(b.endpoint.identity)
    a.release(locator['key'])
    a.close(); b.close()


def test_native_tcp_uses_real_socket_and_extracted_view_retains_owner(bounds):
    a, b = pair(bounds, same_process=False)
    row = record({'array':np.arange(300,dtype=np.int32)})
    native = describe_buffer_block((row,), bounds=bounds)
    locator = a.put(native, format='buffer_views', row_count=1, encoded_bytes=row.encoded_bytes,
                    carriers=('tcp',), deadline_ms=500)
    done=[]
    borrowed = read_peer(locator,bounds=bounds,receiver=b.endpoint,transport=b,deadline_ms=500,
                         on_released=lambda:done.append(True))
    rows=restore_buffer_block(borrowed.body.layout,borrowed.body.buffers,owner=borrowed.body.owner,bounds=bounds)
    child=rows[0].inline['array'][2:4]
    del rows; borrowed.close(); gc.collect()
    assert b.drain_releases()==0
    np.testing.assert_array_equal(child,[2,3])
    del child; gc.collect(); assert b.drain_releases()==1 and done==[True]
    a.release(locator['key']); a.close(); b.close()


def test_real_sealed_descriptor_probe_then_shared_body_lifetime(bounds):
    a,b=pair(bounds,same_process=False)
    descriptor=a.prepare_shared_probe(b.endpoint,operation_id='c'*64,deadline_ms=500)
    assert b.check_shared_probe(a.endpoint,descriptor,deadline_ms=500)
    a.finish_shared_probe('c'*64,deadline_ms=500)
    a.bind_peer(b.endpoint,shared_allowed=True); b.bind_peer(a.endpoint,shared_allowed=True)
    row=record({'array':np.arange(300,dtype=np.int32)})
    native=describe_buffer_block((row,),bounds=bounds)
    locator=a.put(native,format='buffer_views',row_count=1,encoded_bytes=row.encoded_bytes,
                  carriers=('shm','tcp'),deadline_ms=500)
    assert locator['offers']==('shm','tcp')
    done=[]
    borrowed=read_peer(locator,bounds=bounds,receiver=b.endpoint,transport=b,deadline_ms=500,
                       on_released=lambda:done.append(True))
    view=borrowed.body.buffers[0][8:16]
    borrowed.close();gc.collect()
    assert not b.retire_peer(a.endpoint.identity) and b.drain_releases()==0
    assert bytes(view)==np.arange(2,4,dtype=np.int32).tobytes()
    del view;gc.collect(); assert b.drain_releases()==1 and done==[True]
    a.release(locator['key']); a.close(); b.close()


def test_original_jsonl_frames_cross_socket_without_new_format(bounds):
    a,b=pair(bounds,same_process=False)
    row=record({'value':'line\nquote"'})
    raw=encode_frame(row,bounds)
    locator=a.put(raw,format='record_frames',row_count=1,encoded_bytes=row.encoded_bytes,
                  carriers=('tcp',),deadline_ms=500)
    done=[]
    borrowed=read_peer(locator,bounds=bounds,receiver=b.endpoint,transport=b,deadline_ms=500,
                       on_released=lambda:done.append(True))
    assert tuple(iter_record_frames((bytes(borrowed.body),),bounds,max_bytes=len(raw),max_rows=1))[0].inline['value']==row.inline['value']
    borrowed.close();gc.collect();assert b.drain_releases()==1
    a.release(locator['key']);a.close();b.close()


def test_unbound_peer_cannot_read_even_with_valid_bearer_token(bounds):
    a=PeerBuffers(bounds=bounds,endpoint=endpoint('a'))
    b=PeerBuffers(bounds=bounds,endpoint=endpoint('b',process='other'))
    row=record({'n':1});raw=encode_frame(row,bounds)
    locator=a.put(raw,format='record_frames',row_count=1,encoded_bytes=row.encoded_bytes,
                  carriers=('tcp',),deadline_ms=500)
    with pytest.raises(DataflowError,match='pair binding'):
        read_peer(locator,bounds=bounds,receiver=b.endpoint,transport=b,deadline_ms=500,on_released=lambda:None)
    a.release(locator['key']);a.close();b.close()


def test_retired_pair_cannot_be_revived_by_old_bind_and_false_proof_forces_tcp(bounds):
    a,b=pair(bounds)
    chosen=select_transport(mode='memory_incremental',producer=a.endpoint,consumer=b.endpoint,
        format='records',size_bytes=1,offers=('local_ref','local_channel'),direct_ready=True,
        independent_progress=False,shared_allowed=False,shared_budget_fits=True,tcp_budget_fits=True,shm_min_bytes=1)
    assert chosen=='pending'
    assert a.retire_peer(b.endpoint.identity)
    assert a.retire_peer(b.endpoint.identity)
    with pytest.raises(DataflowError,match='retired peer'):
        a.bind_peer(b.endpoint,shared_allowed=True)
    a.close(deadline_ms=500);b.close(deadline_ms=500)
