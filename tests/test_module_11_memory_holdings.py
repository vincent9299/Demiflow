"""Original consumer exits remain distinct from domain/source/output custody."""
from dataclasses import replace
import gc

import pytest

from demiflow.execution.contracts.dataflow import TransferBlock
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.contracts.transport import transfer_document
from demiflow.execution.exchange.deliveries import DeliveryExchange
from demiflow.execution.exchange.dataflow_transport import PeerBuffers, read_peer
from test_d11_transports import endpoint, record
from test_module_11_delivery_identity import original
from test_module_11_source_completion import original_source


def test_memory_borrow_fact_waits_for_last_real_view_and_keeps_original_custody(original):
    _, spec, store, producer, consumer = original
    physical = original_source()[-1]['physical']
    domain = next(iter(physical.chunk_policies))
    spec = replace(spec, mode='memory_incremental', storage_bytes=0, chunk_domain_id=domain)
    physical = replace(physical, exchanges=(spec,), bounds=store._bounds,
        policy=replace(physical.policy, store_id=store.store_id))
    exchange = DeliveryExchange(bounds=store._bounds, physical=physical, store=store)
    a = PeerBuffers(bounds=store._bounds, endpoint=endpoint('hold-producer'))
    b = PeerBuffers(bounds=store._bounds, endpoint=endpoint('hold-consumer'))
    a.bind_peer(b.endpoint, shared_allowed=True)
    b.bind_peer(a.endpoint, shared_allowed=True)
    for host, peer in ((producer, a), (consumer, b)):
        host._transport_endpoint = peer.endpoint
        host.logical_worker_identity = ((peer.endpoint.allocation_id, peer.endpoint.boot_id),
                                        host.logical_worker_identity[1])
    p_work, p_epoch = producer.logical_worker_identity[1]
    c_work, c_epoch = consumer.logical_worker_identity[1]
    row = record({'value': 1})
    locator = a.put((row,), format='records', row_count=1, encoded_bytes=row.encoded_bytes,
        carriers=('local_channel',), deadline_ms=500)
    key = identity('retained-memory-input')
    value = dict(delivery_id=key, producer_partition='p', target_partition='c', edge_id=spec.edge_id,
        route_epoch=spec.route_epoch, first_route_sequence=0, last_route_sequence=0,
        block=transfer_document(TransferBlock('demiflow.transfer_block.v1', key, 1,
            row.encoded_bytes, None, locator), bounds=store._bounds))
    body = saved = None
    def fact(position=(0, 0)):
        return exchange.chunk_borrows_released(domain_id=domain, position=position)
    def acknowledge(*, released):
        exchange.acknowledge(key, consumer, work_id=c_work, assignment_epoch=c_epoch,
            producer_partition='p', consumed_rows=1, admitted=True, released=released)
    try:
        exchange.route(value, spec, producer, {'c': consumer}, parking=False, bounds=store._bounds,
            dispatch=False, producer_work=(p_work, p_epoch), receiver_work=(c_work, c_epoch),
            chunk_position=(domain, 0, 0))
        assert not fact() and fact((0, 1))
        acknowledge(released=False)
        assert not fact()  # Fully consumed/admitted does not prove a borrow exit.
        body = read_peer(locator, bounds=store._bounds, receiver=b.endpoint, transport=b,
            deadline_ms=500, on_released=lambda: acknowledge(released=True))
        saved = body.retain()
        body.close(); gc.collect()
        assert b.drain_releases() == 0 and not fact()
        saved.close(); gc.collect()
        assert b.drain_releases() == 1 and fact()
        held, sent, summaries = a.retained_bytes, tuple(producer.sent), exchange.snapshot_acks()
        assert held > 0 and not exchange.can_cut(domain_id=domain, position=(0, 0))
        assert fact() and fact()  # No release message, bookkeeping change or IO.
        assert a.retained_bytes == held and tuple(producer.sent) == sent
        assert exchange.snapshot_acks() == summaries
        assert all(command.get('phase') != 'release_body' for command in sent)
        exchange.release_chunk_material(domain_id=domain, position=(0, 0))
        assert producer.sent[-1]['phase'] == 'release_body' and fact()
        assert not exchange.can_cut(domain_id=domain, position=(0, 0))
        a.release(locator['key'])
        exchange.confirm_release(key, producer, work_id=p_work, assignment_epoch=p_epoch, producer_partition='p')
        assert fact() and exchange.can_cut(domain_id=domain, position=(0, 0))
        for invalid in ((True, 0), (-1, 0), (0, 2**63), [0, 0]):
            with pytest.raises(DataflowError): fact(invalid)
        with pytest.raises(DataflowError):
            exchange.chunk_borrows_released(domain_id=identity('foreign-domain'), position=(0, 0))
    finally:
        if saved is not None: saved.close()
        if body is not None: body.close()
        b.close(cancelled=True); a.close(cancelled=True)
