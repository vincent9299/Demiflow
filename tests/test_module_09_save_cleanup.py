"""Real saver scratch and iterator owners survive failure after stack clearing."""
import threading
import time
import weakref
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker import chunk_snapshot, snapshot
from demiflow.execution.worker.frame_workspace import FrameWorkspace
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_k import rec


@pytest.mark.parametrize('failed_owner', ['iterator', 'writer', 'both'])
def test_failed_temporary_close_retains_original_handle_memory_and_real_scratch(tmp_path, monkeypatch, failed_owner):
    from demiflow.execution.storage.segments import RecordBlocks
    with store_fixture(tmp_path) as (_, store, _):
        bounds = store._bounds
        row = rec({'payload': b'original actual scratch'})
        allow_close, wake = threading.Event(), threading.Event()
        primary = ValueError('original input failed after its first persisted row')
        calls, writers, files, dependencies = [], [], [], []
        class Records:
            position = 0
            def __iter__(self):
                return self
            def __next__(self):
                if self.position:
                    tail = writers[0]._tail
                    assert tail is not None and tail._file.fd is not None
                    files.append(tail._file)
                    raise primary
                self.position += 1
                return row
            def close(self):
                calls.append('iterator')
                if failed_owner in ('iterator', 'both') and not allow_close.is_set():
                    raise DataflowError('UNKNOWN_EFFECT', 'original input iterator has not exited')
        records = Records()
        original_init, original_close = RecordBlocks.__init__, RecordBlocks.close
        def create(writer, *args, **kwargs):
            original_init(writer, *args, **kwargs)
            writers.append(writer)
        def close(writer):
            calls.append('writer')
            if failed_owner in ('writer', 'both') and not allow_close.is_set():
                raise DataflowError('UNKNOWN_EFFECT', 'original writer has not exited')
            original_close(writer)
        monkeypatch.setattr(RecordBlocks, '__init__', create)
        monkeypatch.setattr(RecordBlocks, 'close', close)
        workspace = FrameWorkspace(bounds.max_resident_bytes, lambda owner: None)
        command = NS(capture_id='original-save-capture')
        dependency = NS(close=lambda: dependencies.append('original-capture'))
        handle = snapshot.SnapshotHandle(command, NS(partition_id='p0'),
            NS(store=store, bounds=bounds, assignment=None, check_stop=lambda: None),
            time.monotonic()+10, 'boundary', (), (), {}, (), None, b'',
            dependency, None, None, False, (), (), 256, workspace=workspace)
        workspace.hold_capture(command.capture_id, handle.retained_bytes)
        before = workspace.query()
        def persist(original):
            assert original is handle
            return chunk_snapshot.save_records(records, rows=2, logical_bytes=2*row.encoded_bytes,
                handle=original, maximum_frame_bytes=bounds.max_batch_bytes)
        monkeypatch.setattr(snapshot, 'persist_snapshot', persist)
        saver = snapshot.CheckpointSaver(wake.set)
        try:
            saver.submit(handle)
            assert wake.wait(3)
            actual, result, error = saver.take_completed()
            assert actual is handle and result is None and error is primary
            assert error.__traceback__ is None and any('cleanup remains pending' in n for n in error.__notes__)
            assert calls == ['iterator', 'writer']
            assert len(handle.save_roots) == 1 and workspace.query() < before
            pending = workspace.query()
            with pytest.raises(DataflowError, match='have not exited'):
                with workspace.save_scope():
                    pytest.fail('another save used the still-held window')
            with pytest.raises(DataflowError, match='original capture'):
                workspace.release_save_roots('another-capture')
            assert workspace.query() == pending
            with pytest.raises((DataflowError, BaseExceptionGroup)):
                handle.close_roots()
            assert not dependencies and workspace.query() == pending
            assert (files[0].fd is not None) == (failed_owner in ('writer', 'both'))
            allow_close.set()
            handle.close_roots()
            assert not handle.save_roots and dependencies == ['original-capture']
            assert files[0].fd is None
            # The test itself still holds the closed writer and its residual
            # metadata. Q3 releases it only after this last real reference.
            assert workspace.query() < before
            writers.clear()
            import gc
            gc.collect()
            assert workspace.query() == before
            # A successful independent close was never retried.
            if failed_owner == 'iterator':
                assert calls.count('writer') == 1
            elif failed_owner == 'writer':
                assert calls.count('iterator') == 1
        finally:
            allow_close.set()
            saver.stop(deadline=time.monotonic()+3)
            handle.close_roots()


def test_iterator_construction_failure_closes_already_registered_writer(tmp_path, monkeypatch):
    from demiflow.execution.storage.segments import RecordBlocks
    with store_fixture(tmp_path) as (_, store, _):
        bounds = store._bounds
        # This failure precedes input iteration; no chunk/peer fixture or
        # alternate execution entry point is needed to own its real writer.
        def frame_call(function, *args, retained=0, _frame_retained=0, **kwargs):
            return function(*args, resident_bytes=bounds.max_resident_bytes,
                retained=retained + max(0, _frame_retained) + (1024 if handle.save_roots else 0), **kwargs)
        handle = NS(work=NS(partition_id='p0'), save_roots=[], workspace=None,
            services=NS(store=store, bounds=bounds, assignment=None, check_stop=lambda: None),
            physical=NS(policy=NS(store_id=store.store_id), exchanges=(), sources=(), splits=()),
            graph=NS(nodes=()), frame_call=frame_call, check_deadline=lambda: None)
        class Records:
            def __iter__(self):
                raise ValueError('original iterator cannot be created')
        closed = []
        original = RecordBlocks.close
        def close(writer):
            closed.append(writer)
            original(writer)
        monkeypatch.setattr(RecordBlocks, 'close', close)
        with pytest.raises(ValueError, match='cannot be created'):
            chunk_snapshot.save_records(Records(), rows=0, logical_bytes=0, handle=handle, maximum_frame_bytes=1024)
        assert len(closed) == 1 and not handle.save_roots


def test_nested_failure_stacks_release_real_buffers_before_save_window_refund(monkeypatch):
    references, refunds = [], []
    done = threading.Event()
    class Buffer:
        def __init__(self):
            self.body = bytearray(4096)
    def wake(owner):
        if owner == 'save':
            refunds.append(tuple(ref() is None for ref in references))
    workspace = FrameWorkspace(32768, wake)
    handle = NS(workspace=workspace, command=NS(capture_id='original'), save_roots=[])
    def fail():
        buffer = Buffer()
        references.append(weakref.ref(buffer))
        raise ValueError('temporary body remains in this traceback')
    def persist(original):
        workspace.claim('save', 8192)
        failures = []
        for _ in range(2):
            try:
                fail()
            except ValueError as error:
                failures.append(error)
        raise ExceptionGroup('both original failures', failures)
    monkeypatch.setattr(snapshot, 'persist_snapshot', persist)
    saver = snapshot.CheckpointSaver(done.set)
    try:
        saver.submit(handle)
        assert done.wait(3)
        actual, result, error = saver.take_completed()
        assert actual is handle and result is None and isinstance(error, ExceptionGroup)
        assert len(error.exceptions) == 2
        assert refunds == [(True, True)]
        assert error.__traceback__ is None
        assert all(item.__traceback__ is None for item in error.exceptions)
        assert workspace.query() == 32768
    finally:
        saver.stop(deadline=time.monotonic()+3)


@pytest.mark.parametrize('failed_owner', ['iterator', 'writer', 'both'])
def test_terminal_save_failure_keeps_real_original_owners_for_retry(tmp_path, monkeypatch, failed_owner):
    from demiflow.execution.storage.block_capture import capture_record_blocks
    from demiflow.execution.outputs.terminal_blocks import TerminalBlocks
    from demiflow.execution.outputs.manifests import MANIFEST_MEDIA
    from test_module_09_terminal_restore import terminal_owner
    with store_fixture(tmp_path) as (_, store, _):
        runner, _, _ = terminal_owner(store)
        runner._restore_terminal()
        live = runner._terminal_blocks
        frozen = capture_record_blocks(live, bounds=runner.bounds)
        allow_close, done = threading.Event(), threading.Event()
        workspace = FrameWorkspace(runner.bounds.max_resident_bytes, lambda _: None)
        handle = snapshot.SnapshotHandle(NS(capture_id='terminal-save', cut=NS(final=False)), runner.services.work,
            runner.services, time.monotonic()+10, 'boundary', (), (), {}, (), None, b'',
            frozen, runner._terminal_spec, None, False, (), (), frozen.retained_bytes,
            workspace=workspace)
        workspace.hold_capture(handle.command.capture_id, handle.retained_bytes)
        before = workspace.query()
        primary = ValueError('original terminal manifest write failed')
        closed, writers = [], []
        original_chunks, original_close, original_put = TerminalBlocks.manifest_chunks, TerminalBlocks.close, store.put
        class Chunks:
            def __init__(self, inner):
                self.inner = inner
            def __iter__(self):
                return self
            def __next__(self):
                return next(self.inner)
            def close(self):
                closed.append('iterator')
                if failed_owner in ('iterator', 'both') and not allow_close.is_set():
                    raise DataflowError('UNKNOWN_EFFECT', 'terminal encoder still owns its manifest')
                self.inner.close()
        def chunks(writer, value):
            writers.append(writer)
            size, inner = original_chunks(writer, value)
            return size, Chunks(inner)
        def close(writer):
            if writer is not live:
                closed.append('writer')
                if failed_owner in ('writer', 'both') and not allow_close.is_set():
                    raise DataflowError('UNKNOWN_EFFECT', 'terminal writer has not closed')
            original_close(writer)
        def put(chunks, *, max_bytes, media_type):
            if media_type == MANIFEST_MEDIA:
                assert next(iter(chunks))
                raise primary
            return original_put(chunks, max_bytes=max_bytes, media_type=media_type)
        monkeypatch.setattr(TerminalBlocks, 'manifest_chunks', chunks)
        monkeypatch.setattr(TerminalBlocks, 'close', close)
        monkeypatch.setattr(store, 'put', put)
        monkeypatch.setattr(snapshot, 'persist_snapshot', lambda actual: snapshot._persist_terminal(actual, ({}, {}, ())))
        saver = snapshot.CheckpointSaver(done.set)
        try:
            saver.submit(handle)
            assert done.wait(3)
            actual, result, error = saver.take_completed()
            assert actual is handle and result is None and error is primary
            assert error.__traceback__ is None
            assert any('cleanup remains pending' in note for note in error.__notes__)
            assert closed == ['iterator', 'writer'] and len(handle.save_roots) == 1
            assert workspace.query() < before and writers[0] is not live
            with pytest.raises((DataflowError, BaseExceptionGroup)):
                handle.close_roots()
            assert workspace.query() < before and 'terminal' not in handle.closed_roots
            allow_close.set()
            handle.close_roots()
            assert not handle.save_roots and workspace.query() == before
            if failed_owner == 'iterator':
                assert closed.count('writer') == 1
            elif failed_owner == 'writer':
                assert closed.count('iterator') == 1
        finally:
            allow_close.set()
            saver.stop(deadline=time.monotonic()+3)
            handle.close_roots()
            live.close()
