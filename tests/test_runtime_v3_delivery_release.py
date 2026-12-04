from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
from types import SimpleNamespace

import pytest

from demiflow import data
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.exchange.deliveries import DeliveryExchange
from demiflow.execution.pipeline.run_context import RunContext


@pytest.fixture
def peer_block():
    from demiflow.execution.contracts.dataflow import TransferBlock
    from demiflow.execution.exchange.dataflow_transport import PeerBuffers
    from test_d11_transports import endpoint
    from test_runtime_v3_c import bounds
    peer = PeerBuffers(bounds=bounds(), endpoint=endpoint('release-producer'))
    try:
        locator = peer.put(b'body', format='record_frames', row_count=1, encoded_bytes=4,
                           carriers=('tcp',), deadline_ms=1000)
        yield TransferBlock('demiflow.transfer_block.v1', 'd' * 64, 1, 4, None, locator)
    finally:
        peer.close(cancelled=True)


def test_peer_receipt_holds_release_responsibility_and_counts_admission_once(peer_block):
    commands = []
    producer = SimpleNamespace(logical_worker_identity=(('p', 'boot-p'), ('work-p', 1)), send_business=commands.append)
    receiver = SimpleNamespace(logical_worker_identity=(('c', 'boot-c'), ('work-c', 2)), send_business=lambda _: None)
    old_producer = SimpleNamespace(logical_worker_identity=(('p', 'retired-boot'), ('work-p', 1)))
    exchange = DeliveryExchange()
    spec = SimpleNamespace(edge_id='e' * 64, mode='memory_incremental', producer_partitions=('0',),
                           consumer_partitions=('1',), route_epoch=0)
    payload = dict(delivery_id='d' * 64, producer_partition='0', target_partition='1',
        edge_id='e' * 64, route_epoch=0, first_route_sequence=0, last_route_sequence=0, block=peer_block)
    from demiflow.execution.contracts.transport import endpoint_from_document
    producer._transport_endpoint = endpoint_from_document(peer_block.peer['producer'])
    exchange.route(payload, spec, producer, {'1': receiver}, parking=False,
                   bounds=SimpleNamespace(max_pending_events=8))

    with pytest.raises(DataflowError, match='precedes real reader release'):
        exchange.confirm_release('d' * 64, producer, work_id=producer.logical_worker_identity[1][0],
        assignment_epoch=producer.logical_worker_identity[1][1], producer_partition='0')
    exchange.acknowledge('d' * 64, receiver, work_id=receiver.logical_worker_identity[1][0],
        assignment_epoch=receiver.logical_worker_identity[1][1], producer_partition='0',
        consumed_rows=1, admitted=True, released=True)
    exchange.acknowledge('d' * 64, receiver, work_id=receiver.logical_worker_identity[1][0],
        assignment_epoch=receiver.logical_worker_identity[1][1], producer_partition='0',
        consumed_rows=1, admitted=True, released=True)
    assert [command['phase'] for command in commands] == ['input_admitted', 'release_body']
    assert exchange.snapshot_acks() == (1, {'e' * 64: 1})
    assert not exchange.can_cut()
    with pytest.raises(DataflowError, match='original producer'):
        exchange.confirm_release('d' * 64, old_producer, work_id='work-p', assignment_epoch=1, producer_partition='0')
    assert not exchange.can_cut()

    exchange.confirm_release('d' * 64, producer, work_id=producer.logical_worker_identity[1][0],
        assignment_epoch=producer.logical_worker_identity[1][1], producer_partition='0')
    exchange.confirm_release('d' * 64, producer, work_id=producer.logical_worker_identity[1][0],
        assignment_epoch=producer.logical_worker_identity[1][1], producer_partition='0')
    exchange.acknowledge('d' * 64, receiver, work_id=receiver.logical_worker_identity[1][0],
        assignment_epoch=receiver.logical_worker_identity[1][1], producer_partition='0',
        consumed_rows=1, admitted=True, released=True)
    assert exchange.can_cut() and exchange.snapshot_acks() == (1, {'e' * 64: 1})
    assert len(commands) == 2
    assert all((command['work_id'], command['assignment_epoch']) == ('work-p', 1) for command in commands)
    producer.logical_worker_identity = (('p', 'boot-p'), ('new-p', 3))
    receiver.logical_worker_identity = (('c', 'boot-c'), ('new-c', 4))
    with pytest.raises(DataflowError, match='original producer'):
        exchange.confirm_release('d' * 64, producer, work_id=producer.logical_worker_identity[1][0],
        assignment_epoch=producer.logical_worker_identity[1][1], producer_partition='0')
    with pytest.raises(DataflowError, match='ack has no original delivery'):
        exchange.acknowledge('d' * 64, receiver, work_id=receiver.logical_worker_identity[1][0],
        assignment_epoch=receiver.logical_worker_identity[1][1], producer_partition='0',
        consumed_rows=1, admitted=True, released=True)


def test_ack_carries_original_work_even_if_physical_endpoint_was_rebound():
    commands = []
    producer = SimpleNamespace(logical_worker_identity=(('p', 'boot'), ('old-work', 1)),
                               send_business=commands.append)
    exchange = DeliveryExchange()
    from demiflow.execution.contracts.dataflow import ArtifactRef, TransferBlock
    key='a' * 64
    block=TransferBlock('demiflow.transfer_block.v1', key, 1, 4,
        ArtifactRef('f' * 64, 4, 'store', 'objects/' + 'f' * 64, 'application/octet-stream'), None)
    receiver=('controller', 'original-controller', 'controller-boot', 'process')
    payload=dict(delivery_id=key, producer_partition='partition', target_partition=None,
        edge_id=None, route_epoch=0, first_route_sequence=0, last_route_sequence=0, block=block)
    exchange.terminal(key, producer, payload=payload, work_id='old-work', assignment_epoch=1, receiver=receiver)
    producer.logical_worker_identity = (('p', 'boot'), ('new-work', 2))
    exchange.acknowledge(key, receiver, producer_partition='partition', consumed_rows=1,
                         admitted=True, released=True)
    assert commands == [dict(kind='ack', delivery_id=key, work_id='old-work', assignment_epoch=1)]


def test_process_workers_confirm_peer_release_through_the_action_driver(tmp_path, monkeypatch):
    original = DataflowExecution._handle_event
    seen = []

    def observe(execution, event):
        if event.kind == 'ack' and event.payload.get('phase') == 'producer_released':
            exchange = execution._exchange
            delivery = event.payload['delivery_id']
            assert exchange._inflight[delivery].pending_release and not exchange.can_cut()
            count = exchange.snapshot_acks()
            original(execution, event)
            assert delivery not in exchange._inflight and exchange.snapshot_acks() == count
            seen.append(delivery)
        else:
            original(execution, event)

    monkeypatch.setattr(DataflowExecution, '_handle_event', observe)
    with RunContext.start(tmp_path / 'run', limits={
        'memory_bytes': 256 << 20, 'max_row_bytes': 8192, 'max_batch_bytes': 65536,
    }) as run, _local_execution(workers=2, partitions=1, worker_mode='process', memory_bytes=256 << 20):
        rows = data.range(32).repartition(2, shuffle=True).map(
            lambda row: {'id': row['id']},
        ).take_all(max_rows=32, max_bytes=256 << 10)
        assert sorted(row['id'] for row in rows) == list(range(32))
        assert all(fact['status'] == 'acked' for fact in run.journal.execution_commits('action-1'))
    assert seen and len(seen) == len(set(seen))


def test_local_process_cannot_dispatch_without_the_original_authenticated_worker_birth(tmp_path, monkeypatch):
    from demiflow.execution.hosts.endpoints import DataflowLocalConnector

    confirmed = []
    def suppress_authentication(connector, provider, scope_id, allocation_id, boot_id, observation):
        assert observation['boot_id'] is None
        assert provider.owns_running_process(scope_id, allocation_id, observation)
        assert not provider.owns_running_process(scope_id, allocation_id, {
            **observation, 'provider_uid': 'different-managed-child'})
        confirmed.append((allocation_id, boot_id))

    monkeypatch.setattr(DataflowLocalConnector, 'confirm_worker_birth', suppress_authentication)
    with pytest.raises(DataflowError, match='no current running physical allocation'), RunContext.start(
            tmp_path / 'run'), _local_execution(workers=1, partitions=1, worker_mode='process'):
        data.range(1).map(lambda row: row).take_all(max_rows=1, max_bytes=64 << 10)
    assert len(confirmed) == 1
