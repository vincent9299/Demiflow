"""Actual multi-row transfer ownership survives each bounded business step."""
from contextlib import contextmanager
from contextvars import ContextVar
import time

import pytest

from demiflow.execution.contracts.dataflow import thaw_record_value
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker import snapshot
from test_runtime_v3_b import worker_env, _events, _start, _send


@contextmanager
def delivery(tmp_path, monkeypatch):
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
        for _ in range(16):
            producer.worker.step(max_records=1, deadline_ms=50)
            commands = [dict(thaw_record_value(e.payload), kind='data')
                        for e in _events(producer) if e.kind == 'data']
            command = next((c for c in commands if c['block']['row_count'] > 1), None)
            if command is not None:
                break
        assert command is not None
        _send(consumer.worker, command)
        _events(consumer)
        yield producer, consumer, command


def test_original_transfer_advances_one_row_without_early_ack_or_rebinding(tmp_path, monkeypatch):
    with delivery(tmp_path, monkeypatch) as (producer, consumer, command):
        runner = consumer.worker._runner
        current = ContextVar('original-delivery-context', default='other')
        accepted, push = [], runner._push_steps
        def record(*args):
            accepted.append((args[-1].record_id, current.get()))
            return push(*args)
        monkeypatch.setattr(runner, '_push_steps', record)
        token = current.set('original')
        try:
            assert consumer.worker.step(max_records=1, deadline_ms=50).processed == 1
        finally:
            current.reset(token)
        owner, events = runner._active_delivery, []
        assert owner is not None and len(accepted) == 1 and owner.retained_bytes > 4096
        assert owner.records is not None and owner.borrowed is not None
        assert command['delivery_id'] in producer.worker._runner._credits
        with pytest.raises(DataflowError, match='delivery row iterator'):
            snapshot.capture_snapshot(runner, None, deadline=time.monotonic()+1)
        assert runner.try_receive_direct(command, object()) is False
        assert not runner._whole_drained()
        # The original queued identity still fences retries while its body is
        # out of the queue and its locator has been reduced to completion data.
        _send(consumer.worker, command)
        assert not runner._queue
        for _ in range(3 * command['block']['row_count']):
            if runner._active_delivery is None:
                break
            before = len(accepted)
            events.extend(_events(consumer))
            assert not any(e.kind == 'ack' and e.payload.get('admitted') for e in events)
            assert consumer.worker.step(max_records=1, deadline_ms=50).processed == 1
            assert 0 <= len(accepted) - before <= 1
        events.extend(_events(consumer))
        assert len({key for key, _ in accepted}) == command['block']['row_count']
        assert {value for _, value in accepted} == {'original'}
        assert runner._active_delivery is None and owner.closed
        assert owner.records is owner.borrowed is owner.runner is owner.command is None
        ack = [e.payload for e in events if e.kind == 'ack' and e.payload.get('admitted')]
        assert ack and all(a['consumed_rows'] == command['block']['row_count'] for a in ack)
        assert ack[0]['released'] is False and any(a['released'] for a in ack)


def test_delivery_binding_failure_keeps_original_owner_and_stops_business(tmp_path, monkeypatch):
    with delivery(tmp_path, monkeypatch) as (_, consumer, _):
        runner = consumer.worker._runner
        assert consumer.worker.step(max_records=1, deadline_ms=50).processed == 1
        owner, binding = runner._active_delivery, runner._work_binding
        runner._work_binding = (binding[0], binding[1] + 1)
        with pytest.raises(DataflowError, match='original work binding'):
            consumer.worker.step(max_records=1, deadline_ms=50)
        assert runner._active_delivery is owner and not owner.closed
        runner._work_binding = binding
        # Restoring a coordinate cannot authorize further business after failure.
        assert consumer.worker.step(max_records=1, deadline_ms=50).processed == 0
        assert runner._active_delivery is owner and not owner.closed
        runner.close()
        assert owner.closed and runner._active_delivery is None


def test_elapsed_delivery_row_does_not_enter_another_callback(tmp_path, monkeypatch):
    from demiflow.execution.worker import dataflow_graph_runner as module
    from types import SimpleNamespace as NS
    with delivery(tmp_path, monkeypatch) as (_, consumer, command):
        runner = consumer.worker._runner
        now = [time.monotonic()]
        monkeypatch.setattr(module, 'time', NS(monotonic=lambda: now[0]))
        accepted, push = [], runner._push_steps
        def record(*args):
            accepted.append(args[-1].record_id)
            for count in push(*args):
                now[0] += .02
                yield count
        monkeypatch.setattr(runner, '_push_steps', record)
        assert consumer.worker.step(max_records=8, deadline_ms=5).processed == 1
        assert len(accepted) == 1 and runner._active_delivery is not None
        # Resume the real owner; do not create a second decode or callback.
        for _ in range(3 * command['block']['row_count']):
            if runner._active_delivery is None:
                break
            before = len(accepted)
            result = consumer.worker.step(max_records=8, deadline_ms=5)
            assert 1 <= result.processed <= 2
            assert 0 <= len(accepted) - before <= 1
        assert runner._active_delivery is None
        assert len(accepted) == command['block']['row_count']


def test_failed_decoder_close_keeps_real_owner_and_primary_error_until_retry(tmp_path, monkeypatch):
    with delivery(tmp_path, monkeypatch) as (_, consumer, _):
        runner = consumer.worker._runner
        assert consumer.worker.step(max_records=1, deadline_ms=50).processed == 1
        owner = runner._active_delivery
        original = owner.records
        allow = [False]
        class PendingClose:
            def close(self):
                if not allow[0]:
                    raise RuntimeError('original decoder still holds body')
                original.close()
        owner.records = PendingClose()
        primary = ValueError('later original callback failed')
        monkeypatch.setattr(runner, '_push_steps', lambda *a: (_ for _ in ()).throw(primary))
        with pytest.raises(ValueError) as error:
            for _ in range(3):
                consumer.worker.step(max_records=1, deadline_ms=50)
        assert error.value is primary and any('pending' in note for note in primary.__notes__)
        assert runner._active_delivery is owner and owner.records is not None
        assert owner.retained_bytes > 0 and not owner.closed
        allow[0] = True
        runner.close()
        assert owner.closed and runner._active_delivery is None and owner.retained_bytes == 0


def test_original_prefetch_yield_keeps_current_body_and_unread_next_description(tmp_path, monkeypatch):
    from demiflow.execution.contracts.execution_shares import SourceWindowGrant, encode_source_window_grant
    monkeypatch.setattr('demiflow.execution.worker.delivery_blocks.monotonic', lambda: 0.)
    with worker_env(tmp_path, rows=[{'x': n} for n in range(8)], queue_depth=8) as env:
        producer, consumer = env.make(), env.make('transform')
        _start(producer.worker)
        _start(consumer.worker)
        limits = env.execution._action.context.limits
        _send(producer.worker, {'kind': 'resume', 'source_credit': encode_source_window_grant(
            SourceWindowGrant('1', 8, limits['checkpoint_unconfirmed_bytes']),
            bounds=producer.worker.assignment.bounds)})
        commands = []
        source = producer.worker._runner
        for _ in range(24):
            producer.worker.step(max_records=1, deadline_ms=50)
            if sum(m['rows_output'] for m in source._metrics.values()) in (4, 8):
                source._flush_delivery_blocks(reason='full')
            commands.extend(dict(thaw_record_value(e.payload), kind='data')
                            for e in _events(producer) if e.kind == 'data')
            if len(commands) == 2:
                break
        assert [c['block']['row_count'] for c in commands] == [4, 4]
        runner = consumer.worker._runner
        for command in commands:
            _send(consumer.worker, command)
        assert len(runner._ready_peer_commands()) == 2
        assert runner._step_ready() == 1
        owner = runner._active_delivery
        assert owner is not None and owner.borrowed is not None and runner._read_batch is None
        assert len(runner._queue) == 1
        events = []
        for _ in range(16):
            events.extend(_events(consumer))
            runner._step_ready()
            if not runner._queue and runner._active_delivery is None:
                break
        events.extend(_events(consumer))
        assert not runner._queue and runner._active_delivery is None
        for command in commands:
            acks = [e.payload for e in events if e.kind == 'ack'
                    and e.payload.get('phase') == 'consumer'
                    and e.payload['delivery_id'] == command['delivery_id']]
            assert acks and max(a['consumed_rows'] for a in acks) == 4
            assert any(a['admitted'] and a['released'] for a in acks)
