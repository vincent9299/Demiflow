"""Material admission is not execution, and two real roots share one ACK."""
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow import TransferBlock
from demiflow.execution.exchange.dataflow_transport import read_peer
from demiflow.execution.exchange.deliveries import DeliveryExchange
from demiflow.execution.worker.transport import _ConsumerRelease
from test_d11_transports import pair, record
from test_module_11_delivery_identity import Endpoint
from test_runtime_v3_artifact_accounting import store_fixture
from test_whole_channel_completion import _channel, _physical
from test_d14_gap_capture import capture, payload


@pytest.fixture
def store(tmp_path):
    with store_fixture(tmp_path) as (_, opened, _):
        yield opened


@pytest.mark.parametrize('save_root_first', (False, True))
def test_material_admission_counts_zero_and_last_real_root_releases_once(store, save_root_first):
    bounds = store._bounds
    producer_peer, receiver_peer = pair(bounds, shared=True)
    rows = (record({'n': 1}), record({'n': 2}))
    size = sum(row.encoded_bytes for row in rows)
    locator = producer_peer.put(rows, format='records', row_count=2, encoded_bytes=size,
        carriers=('local_channel',), deadline_ms=500)
    value = payload(TransferBlock('demiflow.transfer_block.v1', '1' * 64, 2,
                                 size, None, locator), bounds=bounds)
    producer, receiver = Endpoint('p'), Endpoint('c')
    for worker, peer in ((producer, producer_peer), (receiver, receiver_peer)):
        worker._transport_endpoint = peer.endpoint
        worker.logical_worker_identity = ((peer.endpoint.allocation_id, peer.endpoint.boot_id),
                                          worker.logical_worker_identity[1])
    work, epoch = receiver.logical_worker_identity[1]
    commands = producer.sent
    spec = replace(_channel('stream', 'p', 'c', mode='memory_incremental'),
                   edge_id=value['edge_id'], route_epoch=1, storage_bytes=0)
    exchange = DeliveryExchange(bounds=bounds, physical=_physical(store, (), spec), store=store)
    exchange.route(value, spec, producer, {'c': receiver}, parking=False, bounds=bounds)
    queued = dict(schema='demiflow.receiver_admission.v1', phase='queue_accepted',
                  delivery_id=value['delivery_id'], producer_partition='p', revision=1)
    exchange.receive_admission(queued, receiver, work_id=work, assignment_epoch=epoch)

    class OriginalAckRoute:
        def send_ack(self, owner, ack):
            assert owner == (work, epoch)
            assert ack['phase'] == 'consumer'
            exchange.acknowledge(ack['delivery_id'], receiver, work_id=owner[0],
                assignment_epoch=owner[1], **{key: ack[key] for key in
                    ('producer_partition', 'consumed_rows', 'admitted', 'released')})

    route = OriginalAckRoute()
    ack = _ConsumerRelease(route, owner=(work, epoch), delivery=value['delivery_id'],
                           producer_partition='p', rows=2)
    business = read_peer(locator, bounds=bounds, receiver=receiver_peer.endpoint,
        transport=receiver_peer, deadline_ms=500, on_released=ack.release)
    saved_gap = capture(bounds)
    try:
        saved_gap.adopt(value, business.retain())
        # The receiver really owns the complete body but no callback has run.
        ack.admit(0)
        ack.admit(0)
        assert exchange.snapshot_acks() == (0, {value['edge_id']: 0})
        assert [command['phase'] for command in commands] == ['input_admitted']
        assert not exchange.can_cut()

        ack.admit(1)
        ack.admit(1)
        assert exchange.snapshot_acks() == (1, {value['edge_id']: 1})
        ack.admit(2)
        assert exchange.snapshot_acks() == (2, {value['edge_id']: 2})
        first, last = (saved_gap, business) if save_root_first else (business, saved_gap)
        first.close()
        assert receiver_peer.drain_releases() == 0
        assert [command['phase'] for command in commands] == ['input_admitted']
        last.close()
        assert receiver_peer.drain_releases() == 1
        assert receiver_peer.drain_releases() == 0
        ack.admit(2)
        assert [command['phase'] for command in commands] == ['input_admitted', 'release_body']
        assert not exchange.can_cut()  # Producer has not released its real outbox yet.
        producer_peer.release(locator['key'])
        exchange.confirm_release(value['delivery_id'], producer, work_id=producer.logical_worker_identity[1][0],
                                 assignment_epoch=1, producer_partition='p')
        ack.admit(2)
        assert exchange.can_cut()
        assert exchange.snapshot_acks() == (2, {value['edge_id']: 2})
        assert len(commands) == 2
    finally:
        saved_gap.close()
        business.close()
        receiver_peer.drain_releases()
        producer_peer.release(locator['key'])
        receiver_peer.close()
        producer_peer.close()
