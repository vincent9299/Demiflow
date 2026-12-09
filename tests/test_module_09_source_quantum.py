"""An original source row stays owned until its recursive handoff exits."""
from contextvars import ContextVar
import time

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.execution_shares import SourceWindowGrant, encode_source_window_grant
from demiflow.execution.worker import snapshot
from test_runtime_v3_b import worker_env, _start, _send


def start_source(env):
    item = env.make()
    _start(item.worker)
    _send(item.worker, {'kind': 'resume', 'source_credit': encode_source_window_grant(
        SourceWindowGrant('1', 4, env.execution._action.context.limits['checkpoint_unconfirmed_bytes']),
        bounds=item.assignment.bounds)})
    assert item.worker.step(max_records=1, deadline_ms=50).processed == 1
    assert not item.worker._runner._paused
    return item


def test_actual_reader_does_not_advance_across_suspended_handoff(tmp_path, monkeypatch):
    with worker_env(tmp_path, rows=[{'x': 1}, {'x': 2}]) as env:
        item = start_source(env)
        runner = item.worker._runner
        context = ContextVar('original-source-context', default='outside')
        visited, reads = [], []
        reader = next(iter(item.worker._readers.values()))
        read, output = reader.next_record, runner._output_steps
        def next_record():
            reads.append(True)
            return read()
        def forwarding(source, record, **kwargs):
            visited.append(context.get())
            yield 1
            visited.append(context.get())
            yield 1
            yield from output(source, record, **kwargs)
        monkeypatch.setattr(reader, 'next_record', next_record)
        monkeypatch.setattr(runner, '_output_steps', forwarding)
        token = context.set('original')
        try:
            assert item.worker.step(max_records=1, deadline_ms=50).processed == 1
        finally:
            context.reset(token)
        owner = runner._active_source
        assert owner is not None and owner.reader is reader and owner.record is owner.poll.record
        assert reads == [True] and runner._source_rows_since_cut == 0
        assert not runner._whole_drained()
        with pytest.raises(DataflowError, match='source output handoff'):
            snapshot.capture_snapshot(runner, None, deadline=time.monotonic()+1)
        assert item.worker.step(max_records=1, deadline_ms=50).processed == 1
        assert reads == [True] and visited == ['original', 'original']
        assert item.worker.step(max_records=1, deadline_ms=50).processed == 1
        assert runner._active_source is None and owner.closed
        assert owner.record is owner.reader is owner.reservation is None
        assert reads == [True] and runner._source_rows_since_cut == 1


def test_source_binding_failure_keeps_original_owner_and_cannot_resume_business(tmp_path, monkeypatch):
    with worker_env(tmp_path, rows=[{'x': 1}]) as env:
        item = start_source(env)
        runner = item.worker._runner
        output = runner._output_steps
        def forwarding(source, record, **kwargs):
            yield 1
            yield from output(source, record, **kwargs)
        monkeypatch.setattr(runner, '_output_steps', forwarding)
        item.worker.step(max_records=1, deadline_ms=50)
        owner, binding = runner._active_source, runner._work_binding
        reservation = owner.reservation
        runner._work_binding = binding[0], binding[1] + 1
        with pytest.raises(DataflowError, match='Source continuation lost'):
            item.worker.step(max_records=1, deadline_ms=50)
        runner._work_binding = binding
        assert item.worker.step(max_records=1, deadline_ms=50).processed == 0
        assert runner._active_source is owner and owner.reservation is reservation
        assert runner._source_rows_since_cut == 0
        runner.close()
        assert owner.closed and owner.reservation is None


def test_original_source_eof_waits_for_its_last_output_handoff(tmp_path, monkeypatch):
    with worker_env(tmp_path, rows=[{'x': 1}]) as env:
        item = start_source(env)
        runner = item.worker._runner
        output = runner._output_steps
        def forwarding(source, record, **kwargs):
            yield 1
            yield from output(source, record, **kwargs)
        monkeypatch.setattr(runner, '_output_steps', forwarding)
        item.worker.step(max_records=1, deadline_ms=50)
        owner = runner._active_source
        split, source = owner.split_id, owner.source
        assert split not in runner._finished_splits and source not in runner._finished
        item.worker.step(max_records=1, deadline_ms=50)
        assert owner.closed and runner._active_source is None
        # Readers which learn EOF only on the next poll still use that exact
        # final poll; a known source end never requires another business row.
        for _ in range(3):
            if source in runner._finished:
                break
            item.worker.step(max_records=1, deadline_ms=50)
        assert split in runner._finished_splits and source in runner._finished
        assert runner._metrics[source]['rows_output'] == 1


def test_source_failure_retains_original_iterator_and_reservation_for_retry(tmp_path, monkeypatch):
    with worker_env(tmp_path, rows=[{'x': 1}]) as env:
        item = start_source(env)
        runner = item.worker._runner
        primary = ValueError('original source output failed')
        def forwarding(*args, **kwargs):
            yield 1
            raise primary
        monkeypatch.setattr(runner, '_output_steps', forwarding)
        item.worker.step(max_records=1, deadline_ms=50)
        owner = runner._active_source
        original, allow = owner.iterator, [False]
        class Pending:
            def __next__(self):
                return next(original)
            def close(self):
                if not allow[0]:
                    raise RuntimeError('original source output has not closed')
                original.close()
        owner.iterator = Pending()
        reservation = owner.reservation
        with pytest.raises(ValueError) as caught:
            item.worker.step(max_records=1, deadline_ms=50)
        assert caught.value is primary and primary.__notes__
        assert owner.reservation is reservation and owner.record is not None
        assert runner._active_source is owner and not owner.closed
        assert runner._source_rows_since_cut == 0 and owner.source not in runner._finished
        allow[0] = True
        runner.close()
        assert runner._active_source is None and owner.closed and owner.retained_bytes == 0
