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
    handle = SimpleNamespace(workspace=None, completed_handles=())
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
