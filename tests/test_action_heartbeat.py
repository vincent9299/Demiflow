"""Slow Dataset actions expose liveness without adding progress persistence."""
import logging
import time

import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.observability import ActionObserver, current_action_observer, observe_action


def slow_identity(row):
    time.sleep(.2)
    return row


def test_real_run_reports_liveness_under_default_warning_threshold(tmp_path, monkeypatch, caplog):
    monkeypatch.setenv('DEMIFLOW_LOG_HEARTBEAT_SECONDS', '.1')
    caplog.set_level(logging.WARNING, logger='demiflow.data.dataset')
    original_start, observers = ActionObserver.start, []
    def started(observer):
        original_start(observer)
        observers.append(observer)
    monkeypatch.setattr(ActionObserver, 'start', started)
    result = data.range(6).map(slow_identity).run(
        execution=ExecutionConfig(worker_mode='thread'), directory=tmp_path/'run')
    assert result.committed_output_rows == 6
    assert observers and all(observer._heartbeat is None for observer in observers)
    messages = [record.getMessage() for record in caplog.records
                if record.name == 'demiflow.data.dataset' and 'is still running' in record.getMessage()]
    assert messages and any('phase=running' in message for message in messages)
    assert any('confirmed_output_rows=' in message for message in messages)
    assert current_action_observer() is None


def test_interrupted_observer_stops_its_original_heartbeat(monkeypatch, caplog):
    caplog.set_level(logging.INFO, logger='demiflow.data.dataset')
    monkeypatch.setenv('DEMIFLOW_LOG_HEARTBEAT_SECONDS', '.1')
    rows = data.range(0)
    class Interrupted(BaseException):
        pass
    with pytest.raises(Interrupted):
        with observe_action('run', rows._source, rows._plan, rows._executor) as observer:
            assert current_action_observer() is observer
            raise Interrupted()
    assert current_action_observer() is None
    if observer._heartbeat is not None:
        observer._heartbeat.join(1)
        assert not observer._heartbeat.is_alive()
