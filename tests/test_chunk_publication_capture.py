"""The original producer's capture retains body views without a fake peer/ACK."""
from dataclasses import replace
from types import SimpleNamespace

import numpy as np
import pytest

from demiflow.execution.contracts.dataflow import TransferBlock
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.exchange.dataflow_transport import PeerBuffers
from demiflow.execution.worker.transport import WorkerTransport
from test_d11_transports import bounds, endpoint, record


class Wake:
    def notify(self, value):
        raise AssertionError('A capture must not acknowledge consumption')


def original(bounds):
    peer = PeerBuffers(bounds=bounds, endpoint=endpoint('capture-' + __import__('uuid').uuid4().hex), serve=False)
    executor = Wake()
    executor._instance_services = SimpleNamespace(bounds=bounds)
    table = WorkerTransport(executor, peer)
    row = record({'array': np.arange(10)})
    locator = peer.put((row,), format='records', row_count=1, encoded_bytes=row.encoded_bytes,
                       carriers=('local_ref',), deadline_ms=500)
    block = TransferBlock('demiflow.transfer_block.v1', 'b' * 64, 1, row.encoded_bytes, None, locator)
    table.publish(block.block_id, owner=('a' * 64, 7), partition='p', key=locator['key'],
                  lease=None, channels=None, notify=executor.notify)
    return peer, executor, table, block


def test_capture_and_derived_child_hold_original_publication_without_peer_permission(bounds):
    peer, executor, table, block = original(bounds)
    borrowed = table.capture_published(block, owner=('a' * 64, 7))
    second = borrowed.retain()
    child = borrowed.body[0].inline['array'][3:]
    try:
        assert not peer._peers and peer._buffers[block.peer['key']].sending == 1
        assert not table._published[block.block_id].admitted
        borrowed.close()
        second.close()
        assert peer.drain_releases() == 0
        assert not peer.try_release(block.peer['key'])
        np.testing.assert_array_equal(child, np.arange(3, 10))
        with pytest.raises(DataflowError, match='original published body'):
            peer.capture_published(block.peer, row_count=1, encoded_bytes=block.encoded_bytes)
        del child
        assert peer.drain_releases() == 1
        assert peer._buffers[block.peer['key']].sending == 0
        assert peer.try_release(block.peer['key'])
        assert not table._published[block.block_id].admitted
    finally:
        borrowed.close(); second.close()
        peer.drain_releases()
        peer.close(cancelled=True)


@pytest.mark.parametrize('fault', ['work', 'epoch', 'key', 'size', 'producer', 'retired'])
def test_capture_rejects_changed_original_owner_or_body_before_borrowing(bounds, fault):
    peer, executor, table, block = original(bounds)
    original_block = block
    owner = ('a' * 64, 7)
    if fault == 'work': owner = ('c' * 64, 7)
    elif fault == 'epoch': owner = ('a' * 64, 8)
    elif fault == 'key': block = replace(block, peer={**block.peer, 'key': 'd' * 32})
    elif fault == 'size': block = replace(block, encoded_bytes=block.encoded_bytes + 1)
    elif fault == 'producer':
        block = replace(block, peer={**block.peer, 'producer': {**block.peer['producer'], 'boot_id': 'other'}})
    else: table._published[block.block_id].release_requested = True
    try:
        with pytest.raises(DataflowError):
            table.capture_published(block, owner=owner)
        assert not peer._borrows and peer._buffers[original_block.peer['key']].sending == 0
    finally:
        peer.close(cancelled=True)


def test_capture_refusal_rolls_back_only_its_new_hold(bounds):
    peer, executor, table, block = original(bounds)
    peer._bounds = replace(bounds, max_pending_events=1)
    first = table.capture_published(block, owner=('a' * 64, 7))
    try:
        with pytest.raises(DataflowError, match='borrow metadata window'):
            table.capture_published(block, owner=('a' * 64, 7))
        assert len(peer._borrows) == 1 and peer._buffers[block.peer['key']].sending == 1
    finally:
        first.close()
        peer.drain_releases()
        assert peer._buffers[block.peer['key']].sending == 0
        peer.close(cancelled=True)
