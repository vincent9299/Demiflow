"""Bounded D11 peer reads retain each original checksum and physical release."""
from dataclasses import replace
import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.exchange.dataflow_transport import read_peer, read_peer_many
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from test_d11_transports import pair


def _put(peer, value):
    return peer.put(value, format='record_frames', row_count=1, encoded_bytes=len(value),
                    carriers=('tcp',), deadline_ms=1000)


def _read_many(refs, bounds, receiver, callbacks):
    return read_peer_many(refs, bounds=bounds, receiver=receiver.endpoint, transport=receiver,
                          deadline_ms=1000, release_callbacks=callbacks)


def test_short_lived_batch_preserves_order_bytes_and_per_record_release(monkeypatch):
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    bounds = replace(bounds, max_pending_events=32, max_row_bytes=65536, max_resident_bytes=2**20)
    peer, receiver = pair(bounds, same_process=False)
    try:
        expected = [bytes([i]) * (i + 1) * 100 for i in range(32)]
        refs = tuple(_put(peer, value) for value in expected)
        from demiflow.execution.exchange.dataflow_transport import PeerBuffers
        connect, connections, released = PeerBuffers._connection, [], []
        def counted(owner, address, *, unix, deadline):
            result = connect(owner, address, unix=unix, deadline=deadline)
            connections.append(result[1])
            return result
        monkeypatch.setattr(PeerBuffers, '_connection', counted)
        callbacks = [lambda index=index: released.append(index) for index in range(32)]
        frames = _read_many(refs, bounds, receiver, callbacks)
        for index in range(len(expected)):
            borrowed = next(frames)
            raw = borrowed.body
            assert bytes(raw) == expected[index]
            borrowed.close()
            assert receiver.drain_releases() == 0 and released == list(range(index))
            # The extracted body, not the generator object, owns this copy.
            del raw
            assert receiver.drain_releases() == 1 and released == list(range(index + 1))
            assert peer._bytes == sum(len(value) + 256 for value in expected[index:])
            peer.release(refs[index]['key'])
        with pytest.raises(StopIteration):
            next(frames)
        assert len(connections) == 32 and len({id(sock) for sock in connections}) <= 32
        assert len(receiver._outgoing) <= 1
        assert all(0 < value[3] < 32 for value in receiver._outgoing.values())
        assert peer._bytes == receiver.retained_bytes == 0 and not peer._buffers
        ref = _put(peer, b'single original body')
        single = read_peer(ref, bounds=bounds, receiver=receiver.endpoint, transport=receiver,
                           deadline_ms=1000, on_released=lambda: released.append('single'))
        assert bytes(single.body) == b'single original body'
        single.close(); receiver.drain_releases()
        assert released[-1] == 'single'
        peer.release(ref['key'])
    finally:
        receiver.close(); peer.close(cancelled=True)
        assert receiver._files == peer._files == 0


@pytest.mark.parametrize('corruption', ['size', 'digest', 'authority', 'count'])
def test_batch_does_not_hide_invalid_later_frame_or_release_its_credit(corruption):
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    peer, receiver = pair(bounds, same_process=False)
    try:
        first, second = _put(peer, b'first'), _put(peer, b'second')
        refs = [first, dict(second)]
        if corruption == 'size':
            refs[1]['bytes'] += 1; refs[1]['body_bytes'] += 1
        if corruption == 'digest': refs[1]['sha256'] = '0' * 64
        if corruption == 'authority': refs[1]['tcp'] = {**refs[1]['tcp'], 'token': 'wrong-owner'}
        if corruption == 'count': refs *= 17
        frames = _read_many(refs, bounds, receiver, [lambda: None] * len(refs))
        if corruption != 'count':
            original = next(frames)
            assert bytes(original.body) == b'first'
            original.close(); receiver.drain_releases()
        with pytest.raises(DataflowError) as caught:
            next(frames)
        assert caught.value.code == {'count': 'BUDGET_EXCEEDED', 'authority': 'CORRUPT_ARTIFACT'}.get(
            corruption, 'CORRUPT_ARTIFACT')
        assert peer._bytes == 11 + 2 * 256 and len(peer._buffers) == 2
        assert receiver.retained_bytes == 0
    finally:
        receiver.close(); peer.close(cancelled=True)
        assert receiver._files == peer._files == 0
