"""Terminal blocks use actual Exchange owners across partial reads and close."""
from contextlib import nullcontext
from dataclasses import replace
import gc
from types import SimpleNamespace

import numpy as np
import pytest

from demiflow.execution.contracts.dataflow import TransferBlock, describe_buffer_block
from demiflow.execution.contracts.transport import transfer_document
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.exchange.dataflow_transport import PeerBuffers
from demiflow.execution.exchange.deliveries import DeliveryExchange
from demiflow.execution.outputs.terminals import TerminalSubscription, _record_row
from test_d11_transports import bounds, endpoint, record


def open_terminal(bounds, *, rows=3):
    source = endpoint('source')
    controller = replace(endpoint('unused'), allocation_id=None, controller_id='action-reader')
    a = PeerBuffers(bounds=bounds, endpoint=source)
    b = PeerBuffers(bounds=bounds, endpoint=controller, serve=False)
    a.bind_peer(controller, shared_allowed=True)
    b.bind_peer(source, shared_allowed=True)
    records = tuple(record({'array': np.arange(4) + index}) for index in range(rows))
    native = describe_buffer_block(records, bounds=bounds)
    size = sum(item.encoded_bytes for item in records)
    locator = a.put(native, format='buffer_views', row_count=rows, encoded_bytes=size,
                    carriers=('local_channel',), deadline_ms=500)
    block = TransferBlock('demiflow.transfer_block.v1', 'b' * 64, rows, size, None, locator)
    payload = dict(delivery_id='d' * 64, producer_partition='partition', target_partition=None,
        edge_id=None, route_epoch=0, block=transfer_document(block), first_route_sequence=0,
        last_route_sequence=rows - 1)
    commands = []
    producer = SimpleNamespace(_transport_endpoint=source, send_business=commands.append,
        logical_worker_identity=(('source', 'boot-source'), ('a' * 64, 1)))
    exchange = DeliveryExchange(bounds=bounds)
    subscription = TerminalSubscription(bounds, exchange, batch_commands=nullcontext)
    subscription.bind_transport(controller, b)
    subscription.receive(payload, producer, work_id='a' * 64, assignment_epoch=1)
    return a, b, locator, producer, exchange, subscription, commands


def finish(a, b, locator, producer, exchange, commands):
    assert [item['phase'] for item in commands] == ['input_admitted', 'release_body']
    a.release(locator['key'])
    exchange.confirm_release('d' * 64, producer, work_id='a' * 64, assignment_epoch=1,
                             producer_partition='partition')
    assert exchange.can_cut()
    a.close()
    b.close()


def test_partial_terminal_read_keeps_credit_and_public_copy_survives_exchange_close(bounds):
    a, b, locator, producer, exchange, sub, commands = open_terminal(bounds)
    first = sub.read(max_records=1, deadline_ms=500)
    assert len(first) == 1 and not commands
    public = _record_row(first[0], SimpleNamespace(bounds=bounds))
    internal = first[0].inline['array']
    assert not np.shares_memory(public['array'], internal)
    np.testing.assert_array_equal(public['array'], np.arange(4))
    del first, internal
    rest = sub.read(max_records=2, deadline_ms=500)
    assert len(rest) == 2 and [item['phase'] for item in commands] == ['input_admitted']
    child = rest[-1].inline['array'][1:]
    del rest
    gc.collect()
    sub.drain_releases()
    assert [item['phase'] for item in commands] == ['input_admitted']
    del child
    gc.collect()
    sub.drain_releases()
    finish(a, b, locator, producer, exchange, commands)
    sub.close()
    public['array'][0] = 99
    assert public['array'][0] == 99


def test_early_close_discards_suffix_without_claiming_consumed_rows(bounds):
    a, b, locator, producer, exchange, sub, commands = open_terminal(bounds)
    rows = sub.read(max_records=1, deadline_ms=500)
    del rows
    gc.collect()
    sub.close()
    entry = exchange._inflight['d' * 64]
    assert entry.consumed_rows == 1 and entry.admitted and entry.released
    finish(a, b, locator, producer, exchange, commands)


def test_close_with_extracted_view_cannot_claim_real_release(bounds):
    a, b, locator, producer, exchange, sub, commands = open_terminal(bounds, rows=1)
    rows = sub.read(max_records=1, deadline_ms=500)
    view = rows[0].inline['array'][1:]
    del rows
    gc.collect()
    with pytest.raises(DataflowError, match='borrowed views'):
        sub.close()
    assert [item['phase'] for item in commands] == ['input_admitted']
    del view
    gc.collect()
    sub.close()
    assert sub._transport_closed
    finish(a, b, locator, producer, exchange, commands)
