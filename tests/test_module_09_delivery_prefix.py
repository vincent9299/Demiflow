"""A later failed callback preserves earlier actual input handoffs."""
import pytest

from demiflow.execution.contracts.dataflow import thaw_record_value
from test_runtime_v3_b import worker_env, _events, _start, _send


def test_original_block_failure_reports_consumed_prefix_without_admission(tmp_path, monkeypatch):
    monkeypatch.setattr('demiflow.execution.worker.delivery_blocks.monotonic', lambda: 0.)
    with worker_env(tmp_path, rows=[{'x': n} for n in range(4)], queue_depth=4) as env:
        producer, consumer = env.make(), env.make('transform')
        from demiflow.execution.contracts.execution_shares import SourceWindowGrant, encode_source_window_grant
        _start(producer.worker)
        limits = env.execution._action.context.limits
        _send(producer.worker, {'kind': 'resume', 'source_credit': encode_source_window_grant(
            SourceWindowGrant('1', 4, limits['checkpoint_unconfirmed_bytes']),
            bounds=producer.worker.assignment.bounds)})
        _start(consumer.worker)
        command = None
        for _ in range(16):
            producer.worker.step(max_records=1, deadline_ms=50)
            commands = [dict(thaw_record_value(event.payload), kind='data')
                        for event in _events(producer) if event.kind == 'data']
            command = next((value for value in commands if value['block']['row_count'] > 1), None)
            if command is not None:
                break
        assert command is not None, 'original source never flushed its multi-row block'
        runner = consumer.worker._runner
        original, accepted = runner._push_steps, []
        primary = ValueError('second original callback failed')
        def push(*args):
            if accepted:
                raise primary
            accepted.append(args[-1].record_id)
            yield from original(*args)
        monkeypatch.setattr(runner, '_push_steps', push)
        _send(consumer.worker, command)
        _events(consumer)
        assert consumer.worker.step(max_records=1, deadline_ms=50).processed == 1
        assert runner._active_delivery is not None and len(accepted) == 1
        with pytest.raises(ValueError) as error:
            for _ in range(3 * command['block']['row_count']):
                consumer.worker.step(max_records=1, deadline_ms=50)
        assert error.value is primary and len(accepted) == 1
        acknowledgements = [event.payload for event in _events(consumer)
            if event.kind == 'ack' and event.payload.get('phase') == 'consumer']
        matching = [value for value in acknowledgements if value['delivery_id'] == command['delivery_id']]
        assert matching and all(value['consumed_rows'] == 1 for value in matching)
        assert all(value['admitted'] is False and value['released'] is False for value in matching)
        assert command['delivery_id'] not in runner._consumed_deliveries
