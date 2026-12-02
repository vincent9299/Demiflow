"""Actual peer sockets through the original terminal decoder and ACK order."""
from functools import partial
from demiflow.execution.hosts.endpoints import batch_business_commands
from types import SimpleNamespace
import socket

import pytest

from demiflow.execution.contracts.dataflow import Record, thaw_record_value
from demiflow.execution.outputs.terminals import TerminalSubscription
from demiflow.execution.contracts.record_codec import _encode_record_document
from demiflow.execution.contracts.record_codec import row_bytes as _row_bytes
from demiflow.execution.contracts.recovery_contract import identity
from test_runtime_v3_ready_peer_reads import peer_store


@pytest.mark.parametrize('hint', [1, 2, 32])
def test_terminal_honours_original_or_low_fd_peer_window(tmp_path, monkeypatch, hint):
    from demiflow.execution.contracts.dataflow import TransferBlock
    from demiflow.execution.contracts.record_codec import encode_frame
    from demiflow.execution.contracts.transport import transfer_document, TERMINAL_ROUTE_EPOCH
    from demiflow.execution.exchange.dataflow_transport import PeerBuffers
    from demiflow.execution.exchange.deliveries import DeliveryExchange
    with peer_store(tmp_path, controller=True) as (peer, receiver, store, bounds):
        payloads = []
        for index in range(3):
            row = {'n': index}
            record = Record(identity(['row', index]), {}, None, row,
                            _row_bytes(row, max_bytes=bounds.max_row_bytes), index)
            raw = encode_frame(record, bounds)
            locator = peer.put(raw, format='record_frames', row_count=1, encoded_bytes=record.encoded_bytes,
                               carriers=('tcp',), deadline_ms=1000)
            locator['max_batch_records'] = hint
            key = identity(['terminal-delivery', index])
            block = TransferBlock('demiflow.transfer_block.v1', key, 1, record.encoded_bytes, None, locator)
            payloads.append(dict(block=transfer_document(block), first_route_sequence=index,
                last_route_sequence=index, edge_id=None, target_partition=None, route_epoch=TERMINAL_ROUTE_EPOCH,
                delivery_id=key, producer_partition='p0'))
        connects, original = [], PeerBuffers._connection
        def connect(owner, *args, **kwargs):
            connection = original(owner, *args, **kwargs)
            connects.append(connection[1])
            return connection
        monkeypatch.setattr(PeerBuffers, '_connection', connect)
        acked, receipts = [], []
        exchange = DeliveryExchange(bounds=bounds)
        work = identity(['terminal-work'])
        by_key = {payload['delivery_id']: payload for payload in payloads}
        def command(value):
            receipts.append(value)
            if value['phase'] == 'release_body':
                key = value['delivery_id']
                peer.release(by_key[key]['block']['peer']['key'])
                exchange.confirm_release(key, producer, work_id=work, assignment_epoch=1,
                                         producer_partition='p0')
                acked.append(key)
        producer = SimpleNamespace(logical_worker_identity=(
            (peer.endpoint.allocation_id, peer.endpoint.boot_id), (work, 1)),
            _transport_endpoint=peer.endpoint, send_business=command)
        subscription = TerminalSubscription(bounds, exchange, batch_commands=partial(batch_business_commands, ()), store=store)
        subscription.bind_transport(receiver.endpoint, receiver)
        for payload in payloads:
            subscription.receive(payload, producer, work_id=work, assignment_epoch=1)
        records = subscription.read_admitted(max_records=3, deadline_ms=1000)
        subscription.drain_releases()
        assert [thaw_record_value(record.inline) for record in records] == [{'n': i} for i in range(3)]
        assert acked == [payload['delivery_id'] for payload in payloads] and not subscription._queue
        for payload in payloads:
            assert [value['phase'] for value in receipts if value['delivery_id'] == payload['delivery_id']] == [
                'input_admitted', 'release_body']
        # Each block has its own bounded read/receipt; the original transport
        # owns and bounds connection reuse independently of read-batch hints.
        assert len(connects) == 3 and len(receiver._outgoing) <= 1
        assert not peer._buffers and peer._bytes == receiver.retained_bytes == 0
        subscription.close()


@pytest.mark.parametrize('hint', [None, True, 33])
def test_terminal_invalid_wire_hint_cannot_open_a_peer_read(tmp_path, monkeypatch, hint):
    from demiflow.execution.exchange.dataflow_transport import read_peer, peer_batch_limit
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    with peer_store(tmp_path, controller=True) as (peer, receiver, store, bounds):
        locator = peer.put(b'original body', format='record_frames', row_count=1, encoded_bytes=13,
                           carriers=('tcp',), deadline_ms=1000)
        if hint is None:
            locator.pop('max_batch_records')
        else:
            locator['max_batch_records'] = hint
        assert peer_batch_limit(locator) == 1  # the original metadata selector stays bounded
        with pytest.raises(DataflowError, match='INVALID_CONTRACT'):
            read_peer(locator, bounds=bounds, receiver=receiver.endpoint, transport=receiver,
                      deadline_ms=1000, on_released=lambda: None)
        assert not receiver._outgoing and receiver.retained_bytes == 0
        assert len(peer._buffers) == 1


def test_result_batch_uses_one_ack_and_replays_original_record_positions(tmp_path):
    from dataclasses import asdict
    import pyarrow as pa
    from demiflow.execution.contracts.record_codec import decode_document
    from demiflow.execution.outputs.replay import PublishedRecordReader
    from demiflow.execution.outputs.arrow_rows import pack_result
    from demiflow.execution.storage.record_schema import RecordSchemas
    from demiflow.execution.outputs.terminal_blocks import TerminalBlocks

    from test_runtime_v3_artifact_accounting import store_fixture

    with store_fixture(tmp_path) as (_, store, _):
        bounds = store._bounds
        services = SimpleNamespace(store=store, bounds=bounds)
        blocks = TerminalBlocks(services, 'test')
        value = pa.record_batch({'row_id': [b'first', b'second'], 'position': [9, 0]})
        positions = pa.record_batch({'fragment_id': [1, 5], 'row_offset': [8, 2], 'row_id': [38, 53]})
        source, split, op = map(identity, ('source', 'split', 'op'))
        schema_ref = RecordSchemas(services).put(value.schema)
        leaf = pack_result(value, positions, source_id=source, split_id=split, version=7,
                           occurrence=op, sequence=0, bounds=bounds)
        ref = blocks.append_arrow_batch(leaf)
        acked = []
        exchange = SimpleNamespace(terminal=lambda key, producer, **owner: None,
                                   acknowledge=lambda key, receiver, **receipt: acked.append(key))
        sub = TerminalSubscription(bounds, exchange, batch_commands=partial(batch_business_commands, ()), store=store)
        from demiflow.execution.contracts.dataflow import TransportEndpoint
        from demiflow.execution.exchange.dataflow_transport import PeerBuffers
        endpoint = TransportEndpoint(None, 'terminal-arrow-test', 'boot', 'host', 'process', None, ('tcp',), ('record_frames',))
        transport = PeerBuffers(bounds=bounds, endpoint=endpoint, serve=False)
        sub.bind_transport(endpoint, transport)
        event = dict(result_batch=asdict(ref), schema_ref=asdict(schema_ref), rows=2, sequence=0, delivery_id='one', producer_partition='p0')
        sub.receive(event, None, work_id=identity('arrow-work'), assignment_epoch=1)
        batch, = sub.read_admitted(max_records=2, deadline_ms=0, batch_values=True)
        assert list(batch.values()) == value.to_pylist()
        assert acked == ['one']
        sub.receive(dict(event, delivery_id='two'), None, work_id=identity('arrow-work'), assignment_epoch=1)
        first, = sub.read_admitted(max_records=1, deadline_ms=0)
        assert acked == ['one']
        sub.close()
        assert acked == ['one', 'two']
        publication = {'manifest': {'partitions': blocks.manifest_partitions(), 'schema_ref': asdict(schema_ref)}}
        replay = PublishedRecordReader(publication, store=store, bounds=bounds)
        for i in range(2):
            raw, record_id, seq, _ = replay.pop()
            record = decode_document(raw, record_id=record_id, sequence=seq, bounds=bounds)
            pos = {**positions.to_pylist()[i], 'version': 7}
            assert (record.source_position, seq, record_id, dict(record.inline), record.schema_ref) == (
                pos, i, identity([op, identity([source, split, pos])]), value.to_pylist()[i], schema_ref)
            if i == 0:
                assert first == record
        with pytest.raises(StopIteration):
            replay.pop()
        replay.close()
        blocks.close()
        transport.close()
