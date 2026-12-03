"""A later failed callback preserves earlier actual input handoffs."""
import pytest

from demiflow.execution.contracts.dataflow import thaw_record_value
from test_runtime_v3_b import worker_env, _events, _start, _send


def test_original_block_failure_reports_consumed_prefix_without_admission(tmp_path, monkeypatch):
    monkeypatch.setattr('demiflow.execution.worker.delivery_blocks.monotonic', lambda: 0.)
    with worker_env(tmp_path, rows=[{'x': n} for n in range(4)], queue_depth=4) as env:
        producer, consumer = env.make(), env.make('transform')
        _start(producer.worker)
        _start(consumer.worker)
        limits = env.execution._action.context.limits
        _send(producer.worker, {'kind': 'resume', 'source_credit': {
            'rows': 4, 'bytes': limits['checkpoint_unconfirmed_bytes']}})
        for _ in range(4):
            producer.worker.step(max_records=1, deadline_ms=50)
        commands = [dict(thaw_record_value(event.payload), kind='data')
                    for event in _events(producer) if event.kind == 'data']
        command = next(value for value in commands if value['block']['row_count'] > 1)
        runner = consumer.worker._runner
        original, accepted = runner._push, []
        primary = ValueError('second original callback failed')
        def push(*args):
            if accepted:
                raise primary
            original(*args)
            accepted.append(args[-1].record_id)
        monkeypatch.setattr(runner, '_push', push)
        _send(consumer.worker, command)
        _events(consumer)
        with pytest.raises(ValueError) as error:
            consumer.worker.step(max_records=1, deadline_ms=50)
        assert error.value is primary and len(accepted) == 1
        acknowledgements = [event.payload for event in _events(consumer)
            if event.kind == 'ack' and event.payload.get('phase') == 'consumer']
        matching = [value for value in acknowledgements if value['delivery_id'] == command['delivery_id']]
        assert matching and all(value['consumed_rows'] == 1 for value in matching)
        assert all(value['admitted'] is False and value['released'] is False for value in matching)
        assert command['delivery_id'] not in runner._consumed_deliveries
