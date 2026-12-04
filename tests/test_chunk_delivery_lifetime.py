"""Chunk handoff keeps original bodies across independent logical work reuse."""
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow import TransferBlock
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.exchange.dataflow_transport import read_peer
from demiflow.execution.exchange.deliveries import DeliveryExchange
from demiflow.execution.worker.transport import _ConsumerRelease
from test_d11_transports import bounds, pair, record
from test_d14_gap_capture import payload


def test_two_original_chunks_keep_late_physical_release_and_bounded_tails(bounds):
    pp, cp = pair(bounds, shared=True)
    calls, deliveries, borrows = [], [], []
    producer = NS(_transport_endpoint=pp.endpoint,
        logical_worker_identity=(('producer', 'birth'), ('f' * 64, 9)), send_business=calls.append)
    consumer = NS(logical_worker_identity=(('consumer', 'birth'), None), send_business=lambda c: pytest.fail('assign not sent'))
    domain, edge = 'a' * 64, 'e' * 64
    spec = NS(edge_id=edge, route_epoch=1, mode='memory_incremental', producer_partitions=('p',),
              consumer_partitions=('c',), chunk_domain_id=domain)
    ledger = DeliveryExchange(bounds=bounds)
    class OriginalAckRoute:
        def send_ack(self, owner, ack):
            ledger.acknowledge(ack['delivery_id'], consumer, work_id=owner[0], assignment_epoch=owner[1],
                **{name: ack[name] for name in ('producer_partition', 'consumed_rows', 'admitted', 'released')})
    acknowledger = OriginalAckRoute()
    try:
        for ordinal in range(2):
            records = (record({'id': ordinal}),)
            size = sum(r.encoded_bytes for r in records)
            locator = pp.put(records, format='records', row_count=1, encoded_bytes=size,
                carriers=('local_channel',), deadline_ms=500)
            block = TransferBlock('demiflow.transfer_block.v1', identity(['chunk', ordinal]), 1, size, None, locator)
            value = payload(block)
            value['delivery_id'] = block.block_id
            old_work, next_work = (identity(['producer', ordinal]), ordinal + 1), (identity(['consumer', ordinal]), ordinal + 2)
            consumer.logical_worker_identity = (consumer.logical_worker_identity[0], None)
            ledger.route(value, spec, producer, {'c': consumer}, parking=False, bounds=bounds, dispatch=False,
                producer_work=old_work, receiver_work=next_work, chunk_position=(domain, 0, ordinal))
            assert not ledger.can_cut(domain_id=domain, position=(0, ordinal))
            assert not calls  # Registration alone does not return credit or run data.
            consumer.logical_worker_identity = (consumer.logical_worker_identity[0], next_work)
            # The started work reads this body through its original input ref.
            # A queue-capacity event must not offer that same input a second time.
            assert ledger.receive_admission(dict(schema='demiflow.receiver_admission.v1',
                phase='receiver_capacity', revision=1), consumer,
                work_id=next_work[0], assignment_epoch=next_work[1]) == ()
            with pytest.raises(DataflowError, match='Direct chunk input'):
                ledger.receive_admission(dict(schema='demiflow.receiver_admission.v1',
                    phase='queue_deferred', revision=2, delivery_id=block.block_id,
                    producer_partition='p'), consumer,
                    work_id=next_work[0], assignment_epoch=next_work[1])
            release = _ConsumerRelease(acknowledger, owner=next_work, delivery=block.block_id, producer_partition='p', rows=1)
            borrowed = read_peer(locator, bounds=bounds, receiver=cp.endpoint, transport=cp,
                                 deadline_ms=500, on_released=release.release)
            borrows.append(borrowed)
            deliveries.append((block, old_work, next_work, release))
        # Both producers have already moved to another logical work. The first
        # consumer can likewise finish/reuse while its real last view remains.
        consumer.logical_worker_identity = (consumer.logical_worker_identity[0], ('e' * 64, 50))
        for ordinal, (block, old_work, next_work, release) in enumerate(deliveries):
            release.admit(1)
            assert calls[-1]['work_id'] == old_work[0] and calls[-1]['phase'] == 'input_admitted'
            with pytest.raises(DataflowError, match='reader release'):
                ledger.confirm_release(block.block_id, producer, work_id=old_work[0],
                    assignment_epoch=old_work[1], producer_partition='p')
            borrows[ordinal].close()
            assert cp.drain_releases() == 1
            assert calls[-1]['phase'] == 'input_admitted'
            assert block.peer['key'] in pp._buffers
            # Real reader exit cannot discard the original lineage before the
            # domain's confirmed consumed boundary relinquishes that custody.
            with pytest.raises(DataflowError, match='reader release'):
                ledger.confirm_release(block.block_id, producer, work_id=old_work[0],
                    assignment_epoch=old_work[1], producer_partition='p')
            ledger.release_chunk_material(domain_id=domain, position=(0, ordinal))
            count = len(calls)
            ledger.release_chunk_material(domain_id=domain, position=(0, ordinal))
            assert len(calls) == count and calls[-1]['phase'] == 'release_body'
            assert not ledger.can_cut(domain_id=domain, position=(0, ordinal))
            assert block.peer['key'] in pp._buffers
            pp.release(block.peer['key'])
            with pytest.raises(DataflowError, match='original producer'):
                ledger.confirm_release(block.block_id, producer, work_id='f' * 64,
                                       assignment_epoch=9, producer_partition='p')
            ledger.confirm_release(block.block_id, producer, work_id=old_work[0],
                                   assignment_epoch=old_work[1], producer_partition='p')
            ledger.confirm_release(block.block_id, producer, work_id=old_work[0],
                                   assignment_epoch=old_work[1], producer_partition='p')
            assert ledger.can_cut(domain_id=domain, position=(0, ordinal))
            assert len(ledger._target_last) == 1 - ordinal
        assert ledger.can_cut() and ledger.snapshot_acks()[0] == 2
        assert not ledger._inflight
    finally:
        for borrowed in borrows: borrowed.close()
        cp.drain_releases()
        for block, *_ in deliveries: pp.release(block.peer['key'])
        cp.close()
        pp.close()


@pytest.mark.parametrize('fault', ['dispatch', 'ordinary', 'other_domain', 'other_receiver', 'no_position'])
def test_reserved_chunk_binding_cannot_change_ordinary_delivery_authority(fault):
    from test_d11_deliveries import endpoint, payload as wire
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    limits = resolve_runtime_policy({}, {}, provider='local')[1]
    producer, receiver = endpoint('p'), endpoint('c')
    receiver.logical_worker_identity = (receiver.logical_worker_identity[0], None)
    domain = 'a' * 64
    spec = NS(edge_id='e'*64, route_epoch=1, mode='memory_incremental', producer_partitions=('p',),
              consumer_partitions=('c',), chunk_domain_id=domain)
    kwargs = dict(parking=False, bounds=limits, dispatch=False, producer_work=('a'*64, 1),
                  receiver_work=('b'*64, 2), chunk_position=(domain, 0, 0))
    if fault == 'dispatch': kwargs['dispatch'] = True
    elif fault == 'ordinary': spec.chunk_domain_id = None
    elif fault == 'other_domain': kwargs['chunk_position'] = ('f'*64, 0, 0)
    elif fault == 'other_receiver': receiver.logical_worker_identity = (receiver.logical_worker_identity[0], ('c'*64, 10))
    else: kwargs['chunk_position'] = None
    ledger = DeliveryExchange(bounds=limits)
    with pytest.raises(DataflowError): ledger.route(wire(), spec, producer, {'c': receiver}, **kwargs)
    assert not ledger._inflight and not producer.calls and not receiver.calls
