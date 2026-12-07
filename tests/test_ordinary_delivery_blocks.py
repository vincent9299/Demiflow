"""Real original Worker routes aggregate and consume whole ordinary blocks."""
from demiflow.execution.contracts.dataflow import thaw_record_value
from demiflow.execution.contracts.transport import validate_transfer_payload
from demiflow.execution.contracts.execution_shares import SourceWindowGrant, encode_source_window_grant
from test_runtime_v3_b import worker_env, _events, _start, _send


def test_ordinary_four_rows_form_one_original_transfer_and_credit(tmp_path, monkeypatch):
    monkeypatch.setattr('demiflow.execution.worker.delivery_blocks.monotonic', lambda: 0.)
    with worker_env(tmp_path, rows=[{'x': n} for n in range(4)], queue_depth=4) as env:
        producer, consumer = env.make(), env.make('transform')
        _start(producer.worker)
        _start(consumer.worker)
        limits = env.execution._action.context.limits
        _send(producer.worker, {'kind': 'resume', 'source_credit': encode_source_window_grant(
            SourceWindowGrant('1', 4, limits['checkpoint_unconfirmed_bytes']),
            bounds=producer.worker.assignment.bounds)})
        runner = producer.worker._runner
        commands = []
        for _ in range(64):
            producer.worker.step(max_records=1, deadline_ms=50)
            commands.extend(dict(thaw_record_value(event.payload), kind='data')
                            for event in _events(producer) if event.kind == 'data')
            if sum(command['block']['row_count'] for command in commands) == 4:
                break
        assert sum(command['block']['row_count'] for command in commands) == 4
        assert any(command['block']['row_count'] > 1 for command in commands)
        assert len(runner._credits) == len(commands)
        assert sum(lease.rows for lease, _ in runner._credits.values()) == 4
        for command in commands:
            payload = {key: value for key, value in command.items() if key != 'kind'}
            validate_transfer_payload(payload)
            _send(consumer.worker, command)
        received = _events(consumer)
        assert len(runner._credits) == len(commands)  # Queue receipts are not business credit.
        for _ in range(64):
            consumer.worker.step(max_records=1, deadline_ms=50)
            received += _events(consumer)
            final = {event.payload['delivery_id']: event.payload for event in received
                if event.kind == 'ack' and event.payload.get('phase') == 'consumer'}
            if sum(value['consumed_rows'] for value in final.values()) == 4:
                break
        consumer.worker._runner._flush_delivery_blocks(reason='full')
        received += _events(consumer)
        acknowledgements = [event.payload for event in received
                            if event.kind == 'ack' and event.payload.get('phase') == 'consumer']
        final = {value['delivery_id']: value for value in acknowledgements}
        assert sum(value['consumed_rows'] for value in final.values()) == 4
        assert all(value['admitted'] for value in final.values())
        assert [value['last_route_sequence'] for value in commands][-1] == 3
        assert not runner._delivery_blocks


def test_partial_block_deadline_is_original_first_row_not_last_append(tmp_path, monkeypatch):
    now = [0.]
    monkeypatch.setattr('demiflow.execution.worker.delivery_blocks.monotonic', lambda: now[0])
    with worker_env(tmp_path, rows=[{'x': n} for n in range(4)], queue_depth=4) as env:
        producer = env.make()
        _start(producer.worker)
        limits = env.execution._action.context.limits
        _send(producer.worker, {'kind': 'resume', 'source_credit': encode_source_window_grant(
            SourceWindowGrant('1', 4, limits['checkpoint_unconfirmed_bytes']),
            bounds=producer.worker.assignment.bounds)})
        def produce(count):
            for _ in range(64):
                producer.worker.step(max_records=1, deadline_ms=50)
                pending = producer.worker._runner._delivery_blocks.pending
                if sum(len(value['items']) for value in pending.values()) == count:
                    return
            raise AssertionError('Original source did not retain its expected partial block')
        produce(1)
        assert not [event for event in _events(producer) if event.kind == 'data']
        now[0] = .009
        produce(2)
        assert not [event for event in _events(producer) if event.kind == 'data']
        now[0] = .010
        producer.worker._runner._flush_delivery_blocks(reason='latency')
        values = [event.payload for event in _events(producer) if event.kind == 'data']
        assert len(values) == 1 and values[0]['block']['row_count'] == 2
        assert values[0]['first_route_sequence'] == 0 and values[0]['last_route_sequence'] == 1


def test_pending_broadcast_keeps_shells_but_counts_native_backing_once():
    from dataclasses import replace
    import numpy as np
    from test_d11_transports import pair, record
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    bounds = replace(resolve_runtime_policy({}, {}, provider='local')[1],
        max_resident_bytes=4 << 20, timeout_ms=1000)
    producer, consumer = pair(bounds, shared=True)
    try:
        value = record({'array': np.arange(100000, dtype='uint8')})
        pending = producer.pending_record_bytes((value,))
        locator = producer.put((value,), format='records', row_count=1,
            encoded_bytes=value.encoded_bytes, carriers=('local_channel',), deadline_ms=1000)
        shared = producer.pending_record_bytes((value,))
        assert pending - shared == 100000
        assert shared > 0  # The pending original shell remains a real owner.
        producer.release(locator['key'])
        assert producer.pending_record_bytes((value,)) == pending
    finally:
        consumer.close(cancelled=True)
        producer.close(cancelled=True)
