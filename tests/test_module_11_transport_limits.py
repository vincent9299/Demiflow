"""Transport drain and deadline budgets are shared by the complete operation."""
import gc

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.exchange import dataflow_transport as transport
from test_d11_transports import bounds, endpoint, record


def test_peer_read_preserves_single_body_and_bounds_each_receive():
    import socket
    from demiflow.execution.exchange.dataflow_transport import _read, _PeerDisconnected
    writer, reader = socket.socketpair()
    try:
        writer.sendall(b'original-frame')
        assert _read(reader, 14, chunk_bytes=3) == b'original-frame'
        writer.close()
        with pytest.raises(_PeerDisconnected):
            _read(reader, 1, chunk_bytes=3)
        for invalid in (0, -1, True):
            with pytest.raises(DataflowError):
                _read(reader, 1, chunk_bytes=invalid)
    finally:
        writer.close()
        reader.close()



def test_constructor_mapping_validates_identity_before_registering_endpoint(bounds):
    first, second = endpoint('mapping-a'), endpoint('mapping-b')
    with pytest.raises(DataflowError):
        transport.PeerBuffers(bounds=bounds, endpoint=first, admitted_peers={first.identity: second}, serve=False)
    peer = transport.PeerBuffers(bounds=bounds, endpoint=first, admitted_peers={second.identity: second}, serve=False)
    try:
        peer._authorize(second)
        with pytest.raises(DataflowError, match='probe'):
            peer._authorize(second, shared=True)
    finally:
        peer.close()


def test_one_drain_limit_is_shared_by_outputs_and_real_borrows(bounds):
    a = transport.PeerBuffers(bounds=bounds, endpoint=endpoint('drain-a'), serve=False)
    b = transport.PeerBuffers(bounds=bounds, endpoint=endpoint('drain-b'), serve=False)
    a.bind_peer(b.endpoint, shared_allowed=True)
    b.bind_peer(a.endpoint, shared_allowed=True)
    row = record({'value': 1})
    locator = a.put((row,), format='records', row_count=1, encoded_bytes=row.encoded_bytes,
                    carriers=('local_channel',), deadline_ms=500)
    released = []
    borrowed = transport.read_peer(locator, bounds=bounds, receiver=b.endpoint, transport=b,
        deadline_ms=500, on_released=lambda: released.append(True))
    writable = b.allocate_output(8, alignment=1, deadline_ms=500)
    borrowed.close()
    del writable
    gc.collect()
    try:
        for invalid in (0, -1, True, 1.5):
            with pytest.raises(DataflowError):
                b.drain_releases(limit=invalid)
        assert len(b._allocations) == len(b._borrows) == 1
        assert b.drain_releases(limit=1) == 1 and not released
        assert b.drain_releases(limit=1) == 1 and released == [True]
        assert b.drain_releases(limit=1) == 0
    finally:
        a.release(locator['key'])
        a.close()
        b.close()


def test_batch_read_keeps_one_deadline_across_yields(bounds, monkeypatch):
    clock, calls = [0.0], []
    monkeypatch.setattr(transport.time, 'monotonic', lambda: clock[0])

    def read(locator, **kwargs):
        calls.append(kwargs['deadline_ms'])
        clock[0] += 0.04
        return locator

    monkeypatch.setattr(transport, 'read_peer', read)
    stream = transport.read_peer_many(('a', 'b', 'c'), bounds=bounds, receiver=None,
        transport=None, deadline_ms=100, release_callbacks=(None, None, None))
    assert next(stream) == 'a'
    assert next(stream) == 'b'
    assert 1 <= calls[1] <= 60 < calls[0] <= 100
    clock[0] = 0.101
    with pytest.raises(DataflowError) as raised:
        next(stream)
    assert raised.value.code == 'DEADLINE_EXCEEDED' and len(calls) == 2


def test_invalid_layout_does_not_destroy_the_writable_allocation(bounds):
    peer = transport.PeerBuffers(bounds=bounds, endpoint=endpoint('layout-a'), serve=False)
    writable = peer.allocate_output(8, alignment=1, deadline_ms=500)
    try:
        with pytest.raises(DataflowError):
            writable.seal({'schema': 'foreign-layout'})
        assert peer.retained_bytes == 8
        writable.buffer[:] = b'original'
        assert bytes(writable.buffer) == b'original'
    finally:
        writable.close()
        peer.close()


def test_local_read_expiring_during_admission_keeps_original_body_for_retry(bounds, monkeypatch):
    clock, released = [0.0], []
    monkeypatch.setattr(transport.time, 'monotonic', lambda: clock[0])
    a = transport.PeerBuffers(bounds=bounds, endpoint=endpoint('deadline-a'), serve=False)
    b = transport.PeerBuffers(bounds=bounds, endpoint=endpoint('deadline-b'), serve=False)
    a.bind_peer(b.endpoint, shared_allowed=True)
    b.bind_peer(a.endpoint, shared_allowed=True)
    row = record({'value': 7})
    locator = a.put((row,), format='records', row_count=1, encoded_bytes=row.encoded_bytes,
                    carriers=('local_channel',), deadline_ms=500)
    def slow_admission(fn, *args, **kwargs):
        clock[0] += 0.101
        return fn(*args, **kwargs)
    try:
        with pytest.raises(DataflowError) as raised:
            transport.read_peer(locator, bounds=bounds, receiver=b.endpoint, transport=b,
                deadline_ms=100, on_released=lambda: released.append(True), frame_call=slow_admission)
        assert raised.value.code == 'DEADLINE_EXCEEDED'
        assert b.retained_bytes == 0 and not released
        assert a.retained_bytes > 0 and not a._buffers[locator['key']].sending
        borrowed = transport.read_peer(locator, bounds=bounds, receiver=b.endpoint, transport=b,
            deadline_ms=100, on_released=lambda: released.append(True))
        assert borrowed.body[0].inline['value'] == 7
        borrowed.close()
        assert b.drain_releases() == 1 and released == [True]
    finally:
        a.release(locator['key'])
        b.close(); a.close()


def test_fragmented_peer_read_spends_one_deadline(bounds, monkeypatch):
    import hashlib
    import struct
    clock, timeouts = [0.0], []
    monkeypatch.setattr(transport.time, 'monotonic', lambda: clock[0])
    raw = b'original'
    class FragmentedSocket:
        wire = bytearray(struct.pack('!Q', len(raw)) + raw)
        closed = False
        def sendall(self, value):
            pass
        def settimeout(self, value):
            timeouts.append(value)
        def recv_into(self, destination, amount):
            clock[0] += 0.02
            destination[0] = self.wire.pop(0)
            return 1
        def close(self):
            self.closed = True
    peer = transport.PeerBuffers(bounds=bounds, endpoint=endpoint('fragmented'), serve=False)
    from contextlib import nullcontext
    sock = FragmentedSocket()
    monkeypatch.setattr(peer, '_connection', lambda *args, **kwargs: ('original', sock, nullcontext(), 0))
    locator = dict(key='original', body_bytes=len(raw), layout=None, sha256=hashlib.sha256(raw).hexdigest(),
        producer=transport.endpoint_document(endpoint('sender')), tcp={'host': 'local', 'port': 1, 'token': 'original'})
    try:
        with pytest.raises(DataflowError) as raised:
            peer._fetch(locator, carrier='tcp', reservation=object(), deadline=0.1)
        assert raised.value.code == 'DEADLINE_EXCEEDED'
        assert 0 < timeouts[-1] < timeouts[0] <= 0.1
        assert clock[0] <= 0.12 and peer.retained_bytes == 0 and sock.closed
        assert not peer._outgoing
        trace = raised.value.__traceback__
        while trace is not None:
            if trace.tb_frame.f_code.co_name == '_read':
                assert trace.tb_frame.f_locals['body'] is None
            trace = trace.tb_next
    finally:
        peer.close()


def test_expired_shared_verification_closes_mapping_and_descriptor_before_retry(bounds, monkeypatch):
    from test_d11_transports import pair
    if not transport.shared_memory_supported():
        pytest.skip('sealed descriptor transport is unavailable')
    a, b = pair(bounds, same_process=False, shared=True)
    raw = b'original immutable shared body'
    locator = a.put(raw, format='record_frames', row_count=1, encoded_bytes=len(raw),
                    carriers=('shm',), deadline_ms=500)
    clock, released = [0.0], []
    monkeypatch.setattr(transport.time, 'monotonic', lambda: clock[0])
    original_hash = transport._hash
    def slow_hash(*args):
        result = original_hash(*args)
        clock[0] += 1
        return result
    monkeypatch.setattr(transport, '_hash', slow_hash)
    files = b._files
    try:
        with pytest.raises(DataflowError) as raised:
            transport.read_peer(locator, bounds=bounds, receiver=b.endpoint, transport=b,
                deadline_ms=500, on_released=lambda: released.append(True))
        assert raised.value.code == 'DEADLINE_EXCEEDED'
        assert b.retained_bytes == 0 and b._files == files
        assert not b._borrows and not b._receiving and not b._outgoing and not released
        monkeypatch.setattr(transport, '_hash', original_hash)
        borrowed = transport.read_peer(locator, bounds=bounds, receiver=b.endpoint, transport=b,
            deadline_ms=500, on_released=lambda: released.append(True))
        assert bytes(borrowed.body) == raw
        borrowed.close()
        assert b.drain_releases() == 1 and released == [True]
    finally:
        a.release(locator['key']); b.close(); a.close()
