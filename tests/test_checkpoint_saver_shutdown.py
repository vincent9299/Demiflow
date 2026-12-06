"""Actual saver exit is required before a failed service's completion retires."""
import threading
import time
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.snapshot import CheckpointSaver


@pytest.mark.parametrize('failure', [False, True])
def test_cleanup_waits_actual_save_exit_without_manufacturing_contribution(monkeypatch, failure):
    from demiflow.execution.worker import snapshot
    entered, release = threading.Event(), threading.Event()
    handle = SimpleNamespace(workspace=None)
    contribution = object()
    def persist(original):
        assert original is handle
        entered.set()
        assert release.wait(2)
        if failure:
            raise DataflowError('CANCELLED', 'original save exited with failure')
        return contribution
    monkeypatch.setattr(snapshot, 'persist_snapshot', persist)
    saver = CheckpointSaver(lambda: None)  # The service consumer has exited.
    saver.submit(handle)
    try:
        assert entered.wait(1)
        with pytest.raises(DataflowError, match='still owns'):
            saver.stop(deadline=time.monotonic()+.02)
        with pytest.raises(DataflowError, match='live saver'):
            saver.discard_stopped_completion()
        assert saver.busy
    finally:
        release.set()
        saver.stop(deadline=time.monotonic()+1)
    assert saver.busy  # Completion is a retained result, even after actual exit.
    saver.discard_stopped_completion()
    saver.discard_stopped_completion()
    assert not saver.busy
    assert saver.take_completed() is None


@pytest.mark.parametrize('failure', ['before_start', 'after_start', 'registration'])
def test_failed_saver_start_never_accepts_the_capture_and_real_thread_exits(monkeypatch, failure):
    import demiflow.resources.capacity as capacity
    started, writes = [], []
    original_start = threading.Thread.start
    def start(thread):
        if failure == 'before_start':
            raise RuntimeError('physical start failed')
        original_start(thread)
        started.append(thread)
        if failure == 'after_start':
            raise RuntimeError('physical start reply failed')
    def register(thread):
        raise RuntimeError('physical registration failed')
    saver = CheckpointSaver(lambda: None)
    with monkeypatch.context() as patch:
        patch.setattr(threading.Thread, 'start', start)
        if failure == 'registration':
            patch.setattr(capacity, 'track_owned_thread', register)
        with pytest.raises(RuntimeError, match='physical'):
            saver.submit(object(), operation=lambda handle: writes.append(handle))
    saver.stop(deadline=time.monotonic()+2)
    assert not saver.busy and not writes
    assert all(not thread.is_alive() for thread in started)
    saver.discard_stopped_completion()
