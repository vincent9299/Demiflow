"""Cancel drops only idle producer material before checking upstream borrows."""
import gc
import pytest
from dataclasses import replace
from test_d11_transports import bounds, endpoint, record
from demiflow.execution.exchange.dataflow_transport import PeerBuffers, read_peer
from demiflow.execution.contracts.dataflow_errors import DataflowError
import numpy as np


def test_cancelled_republished_borrow_retires_in_actual_consumer_order_without_gc(bounds):
    a, b, c = [PeerBuffers(bounds=bounds, endpoint=endpoint(name), shared_min_bytes=1)
               for name in ('source', 'relay', 'reader')]
    for sender, receiver in ((a, b), (b, c)):
        sender.bind_peer(receiver.endpoint, shared_allowed=True)
        receiver.bind_peer(sender.endpoint, shared_allowed=True)
    was_enabled = gc.isenabled()
    gc.disable()
    incoming = outgoing = child = None
    try:
        row = record({'array': np.arange(10)})
        first = a.put((row,), format='records', row_count=1, encoded_bytes=row.encoded_bytes,
                      carriers=('local_channel',), deadline_ms=500)
        incoming = read_peer(first, bounds=bounds, receiver=b.endpoint, transport=b,
                             deadline_ms=500, on_released=lambda: None)
        second = b.put(incoming.body, format='records', row_count=1, encoded_bytes=row.encoded_bytes,
                       carriers=('local_channel',), deadline_ms=500)
        incoming.close()
        assert b.drain_releases() == 0  # Its own published value still owns upstream.
        outgoing = read_peer(second, bounds=bounds, receiver=c.endpoint, transport=c,
                             deadline_ms=500, on_released=lambda: None)
        child = outgoing.body[0].inline['array'][1:]
        outgoing.close()
        with pytest.raises(DataflowError, match='borrowed views or active transfers'):
            b.close(cancelled=True)
        assert a._buffers[first['key']].sending == b._buffers[second['key']].sending == 1
        assert not a._borrows and not a._receiving and not a._allocations
        assert c.drain_releases() == 0
        np.testing.assert_array_equal(child, np.arange(1, 10))
        child = None
        assert c.drain_releases() == 1
        c.close()
        # There is no external child now. Dropping relay's own idle published
        # body must precede its upstream borrow check, without GC or fake ACK.
        b.close(cancelled=True)
        assert not b._buffers and not b._borrows
        assert a._buffers[first['key']].sending == 0
        a.close(cancelled=True)
        assert all(not p.retained_bytes and not p._listeners
                   and not p._thread.is_alive() and all(not t.is_alive() for t in p._threads)
                   for p in (a, b, c))
    finally:
        child = None
        for borrow in (incoming, outgoing):
            if borrow is not None:
                borrow.close()
        # Failure cleanup follows proven ownership, no forced counters/GC.
        c.drain_releases()
        for peer in (c, b, a):
            for key in tuple(peer._buffers):
                peer.try_release(key)
            peer.drain_releases()
            peer.close(cancelled=True)
        if was_enabled:
            gc.enable()
