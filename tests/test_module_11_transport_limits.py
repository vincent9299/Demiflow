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
