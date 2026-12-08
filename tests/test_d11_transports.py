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


def test_local_native_record_batch_does_not_repeat_shared_layout_per_row(bounds):
    a, b = pair(bounds, shared=True)
    source = tuple(replace(record({'array': np.arange(8) + index}), sequence=index)
                   for index in range(32))
    block = describe_buffer_block(source, bounds=bounds)
    native = restore_buffer_block(block.layout, block.buffers, owner=block.owner, bounds=bounds)
    locator = borrowed = None
    try:
        locator = a.put(native, format='records', row_count=len(native),
            encoded_bytes=sum(row.encoded_bytes for row in native),
            carriers=('local_channel',), deadline_ms=500)
        # Reading also needs its original independent query workspace. The
        # retained body itself fits 256 KiB without repeating the 32-row layout.
        assert a.retained_bytes <= 256 << 10
        borrowed = read_peer(locator, bounds=bounds, receiver=b.endpoint, transport=b,
            deadline_ms=500, on_released=lambda: None)
        assert borrowed.held_bytes <= 256 << 10
        assert b.retained_bytes <= bounds.max_resident_bytes
        np.testing.assert_array_equal(borrowed.body[-1].inline['array'], np.arange(8) + 31)
    finally:
        if borrowed is not None:
            borrowed.close()
        gc.collect()
        b.drain_releases()
        if locator is not None:
            a.release(locator['key'])
        b.close(); a.close()


@pytest.mark.parametrize('projected', [False, True])
def test_local_record_batch_reuses_native_descriptor_only_within_its_actual_borrow(bounds, projected):
    a, b = pair(bounds, shared=True)
    source = tuple(replace(record({'array': np.arange(8) + index}), sequence=index)
                   for index in range(8))
    block = describe_buffer_block(source, bounds=bounds)
    native = restore_buffer_block(block.layout, block.buffers, owner=block.owner, bounds=bounds)
    if projected:
        projected_rows = []
        for row in native:
            value = row.inline.project((('array', 'renamed'),))
            projected_rows.append(replace(row, inline=value,
                encoded_bytes=_typed_shape(value, bounds.max_row_bytes, need='encoded')[0]))
        native = tuple(projected_rows)
    locator = a.put(native, format='records', row_count=len(native),
        encoded_bytes=sum(row.encoded_bytes for row in native), carriers=('local_channel',), deadline_ms=500)
    first = second = child = None
    done = []
    try:
        first = read_peer(locator, bounds=bounds, receiver=b.endpoint, transport=b,
            deadline_ms=500, on_released=lambda: done.append('first'))
        second = read_peer(locator, bounds=bounds, receiver=b.endpoint, transport=b,
            deadline_ms=500, on_released=lambda: done.append('second'))
        first_shared = all(row.inline.block is first.body[0].inline.block for row in first.body)
        second_shared = all(row.inline.block is second.body[0].inline.block for row in second.body)
        assert first_shared and second_shared
        assert first.body[0].inline.block is not second.body[0].inline.block
        same_layout = (first.body[0].inline.block.layout is native[0].inline.block.layout
                       and second.body[0].inline.block.layout is native[0].inline.block.layout)
        assert same_layout
        identities = {row.inline.block._holding_identity for row in (first.body[0], second.body[0], native[0])}
        assert len(identities) == 3
        assert [row.sequence for row in first.body] == list(range(8))
        assert [row.inline.field_map for row in first.body] == [row.inline.field_map for row in native]
        child = first.body[-1].inline['renamed' if projected else 'array'][2:]
        assert np.shares_memory(child, source[-1].inline['array']) and not child.flags.writeable
        first.close()
        second.close()
        gc.collect()
        assert b.drain_releases() == 1 and done == ['second']
        np.testing.assert_array_equal(child, np.arange(2, 8) + 7)
        assert b.retained_bytes > 0
        child = None
        gc.collect()
        assert b.drain_releases() == 1 and done == ['second', 'first']
        assert b.retained_bytes == 0
    finally:
        child = None
        for borrowed in (first, second):
            if borrowed is not None:
                borrowed.close()
        gc.collect()
        b.drain_releases()
        a.release(locator['key'])
        b.close(); a.close()


def test_nonblocking_retirement_keeps_existing_reader_and_wakes_on_its_real_exit(bounds):
    a, b = pair(bounds, shared=True)
    first = second = None
    try:
        row = record({'value': 7})
        locator = a.put((row,), format='records', row_count=1, encoded_bytes=row.encoded_bytes,
                        carriers=('local_channel',), deadline_ms=500)
        wakes, released = [], []
        a.set_wakeup(lambda: wakes.append('original physical exit'))
        first = read_peer(locator, bounds=bounds, receiver=b.endpoint, transport=b,
            deadline_ms=500, on_released=lambda: released.append('first'))
        second = read_peer(locator, bounds=bounds, receiver=b.endpoint, transport=b,
            deadline_ms=500, on_released=lambda: released.append('second'))
        first.close()
        b.drain_releases()
        held = a.retained_bytes
        assert held > 0 and not a.try_release(locator['key']) and a.retained_bytes == held
        with pytest.raises(DataflowError, match='no longer accepts local readers'):
            read_peer(locator, bounds=bounds, receiver=b.endpoint, transport=b,
                deadline_ms=500, on_released=lambda: None)
        assert second.body[0].inline['value'] == 7  # Existing owner remains usable.
        second.close()
        b.drain_releases()
        assert released == ['first', 'second'] and wakes
        assert a.try_release(locator['key']) and a.retained_bytes == 0
    finally:
        for borrowed in (first, second):
            if borrowed is not None:
                borrowed.close()
        b.drain_releases()
        a.release(locator['key'])
        b.close(); a.close()


@pytest.mark.parametrize('retry_ack', [False, True])
def test_concurrent_original_drains_release_one_physical_borrow_once(bounds, retry_ack):
    import threading
    a, b = pair(bounds, shared=True)
    entered, proceed = threading.Event(), threading.Event()
    calls, acknowledgements, results = [], [], []
    row = record({'value': 7})
    locator = a.put((row,), format='records', row_count=1, encoded_bytes=row.encoded_bytes,
                    carriers=('local_channel',), deadline_ms=500)
    def acknowledge():
        acknowledgements.append('actual exit')
        if retry_ack and len(acknowledgements) == 1:
            raise RuntimeError('original ACK temporarily unavailable')
    borrowed = read_peer(locator, bounds=bounds, receiver=b.endpoint, transport=b,
                         deadline_ms=500, on_released=acknowledge)
    entry = b._borrows[borrowed._token]
    cleanup = entry.cleanup
    def held_cleanup():
        calls.append('physical exit')
        entered.set()
        assert proceed.wait(3)
        cleanup()
    entry.cleanup = held_cleanup
    def service():
        try: results.append(b.drain_releases())
        except RuntimeError as error: results.append(str(error))
    borrowed.close()
    thread = threading.Thread(target=service)
    thread.start()
    try:
        assert entered.wait(3)
        assert b.drain_releases() == 0
        assert a._buffers[locator['key']].sending == 1
        assert not a.try_release(locator['key'])
        proceed.set()
        thread.join(3)
        assert not thread.is_alive() and calls == ['physical exit']
        assert a._buffers[locator['key']].sending == 0
        if retry_ack:
            assert results == ['original ACK temporarily unavailable']
            assert entry.closed and not entry.draining
            assert b.drain_releases() == 1
        else:
            assert results == [1]
        assert b.drain_releases() == 0 and calls == ['physical exit']
        assert len(acknowledgements) == 1 + retry_ack
        assert a.try_release(locator['key']) and a.retained_bytes == b.retained_bytes == 0
    finally:
        proceed.set()
        thread.join(3)
        borrowed.close()
        b.drain_releases()
        a.release(locator['key'])
        b.close(); a.close()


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


def test_native_output_seals_and_reuses_original_shared_body_without_second_memfd(bounds,monkeypatch):
    from demiflow.execution.contracts.dataflow import BufferRowRef
    from demiflow.execution.exchange import dataflow_transport as module
    a,b=pair(bounds,same_process=False,shared=True)
    writable=a.allocate_output(64,alignment=64,shared=True,deadline_ms=500)
    writable.buffer[:]=bytes(range(64))
    layout=dict(schema='demiflow.buffer_layout.v1',records=[{'value_index':1}],
        values=[dict(kind='bytes',buffer_index=0,offset=0,length=64),dict(kind='mapping',fields=[['body',0]])],
        buffers=[dict(length=64,alignment=64)])
    block=writable.seal(layout)
    source=record(BufferRowRef(block,0))
    native=describe_buffer_block((source,),bounds=bounds)
    with monkeypatch.context() as patch:
        patch.setattr(module,'_memfd',lambda name: (_ for _ in ()).throw(AssertionError('second allocation')))
        locator=a.put(native,format='buffer_views',row_count=1,encoded_bytes=source.encoded_bytes,
            carriers=('shm','tcp'),deadline_ms=500)
    assert os.fstat(a._buffers[locator['key']].fd).st_ino==os.fstat(writable._state.fd).st_ino
    done=[]
    borrowed=read_peer(locator,bounds=bounds,receiver=b.endpoint,transport=b,deadline_ms=500,on_released=lambda:done.append(True))
    assert bytes(borrowed.body.buffers[0])==bytes(range(64))
    borrowed.close();gc.collect();assert b.drain_releases()==1
    del writable,block,source,native
    a.release(locator['key']);gc.collect();assert a.drain_releases()==1
    assert not a._allocations and not a.retained_bytes
    a.close();b.close()


def test_writable_alias_prevents_seal_and_keeps_original_allocation_charged(bounds):
    a=PeerBuffers(bounds=bounds,endpoint=endpoint('a'))
    writable=a.allocate_output(8,alignment=1,shared=True,deadline_ms=500)
    child=writable.buffer[:]
    layout=dict(schema='demiflow.buffer_layout.v1',records=[{'value_index':1}],values=[
        dict(kind='bytes',buffer_index=0,offset=0,length=8),dict(kind='mapping',fields=[['body',0]])],buffers=[dict(length=8,alignment=1)])
    with pytest.raises(BufferError):writable.seal(layout)
    assert a.retained_bytes==8
    del child
    block=writable.seal(layout)
    view=block.buffers[0]
    del writable,block;gc.collect();assert a.drain_releases()==0
    held=a.native_holdings(bounds=bounds)
    assert held.holdings[0][1].backing_bytes==8 and held.non_native_retained_bytes>0
    del held
    del view;gc.collect();assert a.drain_releases()==1 and not a.retained_bytes
    a.close()


def _shared_process_reader(connection,bounds,producer):
    from demiflow.execution.contracts.transport import endpoint_document
    reader=PeerBuffers(bounds=bounds,endpoint=endpoint('child',process='child-'+str(os.getpid())),
                       shared_min_bytes=1,serve=False)
    reader.bind_peer(producer,shared_allowed=False)
    connection.send(reader.endpoint)
    try:
        assert connection.poll(5)
        descriptor=connection.recv()
        connection.send(reader.check_shared_probe(producer,descriptor,deadline_ms=2000))
        reader.bind_peer(producer,shared_allowed=True)
        assert connection.poll(5)
        locator=connection.recv(); released=[]
        borrowed=read_peer(locator,bounds=bounds,receiver=reader.endpoint,transport=reader,
                           deadline_ms=2000,on_released=lambda:released.append(True))
        rows=restore_buffer_block(borrowed.body.layout,borrowed.body.buffers,owner=borrowed.body.owner,bounds=bounds)
        child=rows[0].inline['array'][1:3]
        del rows;borrowed.close();gc.collect()
        connection.send((child.tolist(),reader.drain_releases(),bool(reader.retained_bytes),child.flags.writeable))
        assert connection.poll(5) and connection.recv()=='release'
        del child;gc.collect()
        connection.send((reader.drain_releases(),released))
        assert reader.retire_peer(producer.identity)
        reader.close(deadline_ms=2000)
    finally:
        connection.close()


def test_actual_spawned_process_receives_sealed_fd_and_holds_last_array_slice(bounds):
    import multiprocessing
    a=PeerBuffers(bounds=bounds,endpoint=endpoint('parent',process='parent-'+str(os.getpid())),shared_min_bytes=1)
    context=multiprocessing.get_context('spawn')
    parent,child=context.Pipe()
    process=context.Process(target=_shared_process_reader,args=(child,bounds,a.endpoint))
    process.start();child.close()
    try:
        assert parent.poll(5);receiver=parent.recv()
        a.bind_peer(receiver,shared_allowed=False)
        descriptor=a.prepare_shared_probe(receiver,operation_id='f'*64,deadline_ms=2000)
        parent.send(descriptor);assert parent.poll(5) and parent.recv() is True
        a.finish_shared_probe('f'*64,deadline_ms=2000)
        a.bind_peer(receiver,shared_allowed=True)
        source=record({'array':np.arange(1000,dtype=np.int32)})
        native=describe_buffer_block((source,),bounds=bounds)
        locator=a.put(native,format='buffer_views',row_count=1,encoded_bytes=source.encoded_bytes,
                      carriers=('shm','tcp'),deadline_ms=2000)
        parent.send(locator)
        assert parent.poll(5) and parent.recv()==([1,2],0,True,False)
        assert not a.retire_peer(receiver.identity)
        parent.send('release')
        assert parent.poll(5) and parent.recv()==(1,[True])
        process.join(5);assert process.exitcode==0
        a.release(locator['key']);assert a.retire_peer(receiver.identity)
        a.close(deadline_ms=2000)
    finally:
        parent.close()
        if process.is_alive():process.terminate();process.join(5)


def test_direct_handoff_and_refused_direct_use_original_queue_once(bounds):
    from demiflow.execution.contracts.dataflow import TransferBlock
    from demiflow.execution.contracts.transport import transfer_document
    from demiflow.execution.exchange.dataflow_transport import deliver_local
    a,b=pair(bounds,shared=True)
    row=record({'value':1})
    locator=a.put((row,),format='records',row_count=1,encoded_bytes=row.encoded_bytes,
        carriers=('local_ref','local_channel'),deadline_ms=500)
    block=TransferBlock('demiflow.transfer_block.v1','a'*64,1,row.encoded_bytes,None,locator)
    payload=dict(block=transfer_document(block, bounds=bounds),work_id='b'*64,assignment_epoch=2,kind='data')
    class Receiver:
        def __init__(self):self.accept=False;self.queued=[];self.root=None;self.released=[]
        def direct(self,value,borrowed):
            assert value is payload
            if not self.accept:return False
            borrowed.bind_release(lambda:self.released.append(True));self.root=borrowed;return True
        def enqueue(self,value):self.queued.append(value)
    receiver=Receiver();b.set_local_receiver(receiver.direct);b.set_local_enqueue(receiver.enqueue)
    assert not deliver_local(payload,producer=a,receiver=b.endpoint,deadline_ms=500)
    assert receiver.queued==[payload] and not a._buffers[locator['key']].sending
    receiver.accept=True
    assert deliver_local(payload,producer=a,receiver=b.endpoint,deadline_ms=500)
    assert receiver.root.body[0].inline['value']==1
    assert not b.retire_peer(a.endpoint.identity)
    receiver.root.close();receiver.root=None;gc.collect()
    assert b.drain_releases()==1 and receiver.released==[True]
    a.release(locator['key']);a.close();b.close()


@pytest.mark.parametrize('bind_callback', [True, False])
def test_direct_receiver_may_physically_release_before_acceptance_returns(bounds, bind_callback):
    from demiflow.execution.contracts.dataflow import TransferBlock
    from demiflow.execution.contracts.transport import transfer_document
    from demiflow.execution.exchange.dataflow_transport import deliver_local
    a, b = pair(bounds, shared=True)
    row = record({'value': 1})
    locator = a.put((row,), format='records', row_count=1, encoded_bytes=row.encoded_bytes,
        carriers=('local_ref',), deadline_ms=500)
    block = TransferBlock('demiflow.transfer_block.v1', 'a' * 64, 1, row.encoded_bytes, None, locator)
    payload = dict(block=transfer_document(block, bounds=bounds), work_id='b' * 64, assignment_epoch=2, kind='data')
    released = []
    def direct(value, borrowed):
        assert borrowed.body[0].inline['value'] == 1
        if bind_callback:
            borrowed.bind_release(lambda: released.append(True))
        borrowed.close()
        assert b.drain_releases() == 1
        assert not b._borrows and not a._buffers[locator['key']].sending
        return True
    b.set_local_receiver(direct)
    try:
        if bind_callback:
            assert deliver_local(payload, producer=a, receiver=b.endpoint, deadline_ms=500)
            assert released == [True]
        else:
            with pytest.raises(DataflowError, match='omitted original release callback'):
                deliver_local(payload, producer=a, receiver=b.endpoint, deadline_ms=500)
            assert not released
    finally:
        a.release(locator['key'])
        a.close()
        b.close()


def test_receive_window_keeps_budget_and_pair_until_borrow_install(bounds,monkeypatch):
    import threading
    a,b=pair(bounds,same_process=False)
    raw=encode_frame(record({'x':1}),bounds)
    locator=a.put(raw,format='record_frames',row_count=1,encoded_bytes=25,carriers=('tcp',),deadline_ms=500)
    entered,proceed=threading.Event(),threading.Event()
    original=b._fetch
    def paused(*args,**kwargs):
        entered.set();assert proceed.wait(2)
        return original(*args,**kwargs)
    monkeypatch.setattr(b,'_fetch',paused)
    result=[];errors=[]
    def read():
        try:result.append(read_peer(locator,bounds=bounds,receiver=b.endpoint,transport=b,deadline_ms=2000,on_released=lambda:None))
        except BaseException as error:errors.append(error)
    thread=threading.Thread(target=read);thread.start();assert entered.wait(2)
    assert b.retained_bytes>=len(raw) and not b.retire_peer(a.endpoint.identity)
    proceed.set();thread.join(2);assert not thread.is_alive() and not errors
    assert len(result)==1 and not b._receiving
    result.pop().close();assert b.drain_releases()==1
    assert b.retire_peer(a.endpoint.identity)
    a.release(locator['key']);a.close();b.close()


def _tcp_many_process_reader(connection, bounds, producer):
    reader = PeerBuffers(bounds=bounds, endpoint=endpoint('tcp-child', process='child-' + str(os.getpid())))
    try:
        reader.bind_peer(producer, shared_allowed=False)
        connection.send(reader.endpoint)
        locator = connection.recv()
        for _ in range(1000):
            body = read_peer(locator, bounds=bounds, receiver=reader.endpoint, transport=reader,
                             deadline_ms=2000, on_released=lambda: None)
            assert bytes(body.body) == b'original immutable payload'
            body.close()
            assert reader.drain_releases() == 1
        connection.send(('ok', len(reader._outgoing), reader.retained_bytes))
    except BaseException as error:
        connection.send(('failed', type(error).__name__, str(error)))
        raise
    finally:
        reader.close(deadline_ms=2000)
        connection.close()


def test_actual_spawned_tcp_reader_crosses_one_thousand_pooled_request_boundaries(bounds):
    import multiprocessing
    producer = PeerBuffers(bounds=bounds, endpoint=endpoint('tcp-parent', process='parent-' + str(os.getpid())))
    context = multiprocessing.get_context('spawn')
    parent, child = context.Pipe()
    process = context.Process(target=_tcp_many_process_reader, args=(child, bounds, producer.endpoint))
    process.start(); child.close()
    try:
        assert parent.poll(10)
        receiver = parent.recv()
        producer.bind_peer(receiver, shared_allowed=False)
        raw = b'original immutable payload'
        locator = producer.put(raw, format='record_frames', row_count=1, encoded_bytes=len(raw),
                               carriers=('tcp',), deadline_ms=500)
        parent.send(locator)
        assert parent.poll(20)
        result = parent.recv()
        assert result[0] == 'ok', result
        assert result[1] <= 1 and result[2] == 0
        process.join(5)
        assert process.exitcode == 0
        producer.release(locator['key'])
    finally:
        if process.is_alive():
            process.terminate(); process.join(5)
        parent.close(); producer.close(deadline_ms=2000)


def test_idle_fin_race_retries_only_same_body_once_and_releases_connection_grants(bounds, monkeypatch):
    from demiflow.execution.exchange import dataflow_transport as module
    a, b = pair(bounds, same_process=False)
    raw = b'original immutable payload'
    locator = a.put(raw, format='record_frames', row_count=1, encoded_bytes=len(raw), carriers=('tcp',), deadline_ms=500)
    real = b._fetch_body
    calls = []
    def broken_once(sock, original, **kwargs):
        calls.append(original['key'])
        if len(calls) == 1:
            raise ConnectionResetError(104, 'injected idle FIN race')
        return real(sock, original, **kwargs)
    monkeypatch.setattr(b, '_fetch_body', broken_once)
    result = read_peer(locator, bounds=bounds, receiver=b.endpoint, transport=b,
                       deadline_ms=500, on_released=lambda: None)
    assert bytes(result.body) == raw and calls == [locator['key']] * 2
    result.close(); assert b.drain_releases() == 1
    def always_broken(sock, original, **kwargs):
        calls.append(original['key'])
        raise ConnectionResetError(104, 'injected permanent disconnect')
    monkeypatch.setattr(b, '_fetch_body', always_broken)
    with pytest.raises(DataflowError, match='immutable body completed'):
        read_peer(locator, bounds=bounds, receiver=b.endpoint, transport=b, deadline_ms=500, on_released=lambda: None)
    assert len(calls) == 4 and not b._outgoing and not b._receiving
    a.release(locator['key']); a.close(); b.close()
