"""Observe the original Worker call owner without restoring retired metrics."""
import os
from pathlib import Path
import pytest


@pytest.fixture
def observed_calls(tmp_path, monkeypatch):
    from demiflow.execution.kernels.concurrent_calls import ConcurrentCalls
    from _concurrent_call_probe import install
    from _worker_event_fixtures import events
    directory = tmp_path / 'call-observer'
    directory.mkdir()
    path = tmp_path / 'call-events.jsonl'
    monkeypatch.setenv('DEMIFLOW_TEST_CALL_EVENTS', str(path))
    (directory / 'sitecustomize.py').write_text('from _concurrent_call_probe import install\ninstall()\n')
    root = Path(__file__).resolve().parent
    monkeypatch.setenv('PYTHONPATH', os.pathsep.join((str(directory), str(root.parent), str(root),
                                                   os.environ.get('PYTHONPATH', ''))))
    monkeypatch.setattr(ConcurrentCalls, 'submit', ConcurrentCalls.submit)
    monkeypatch.setattr(ConcurrentCalls, '_business_step', ConcurrentCalls._business_step)
    install()
    def read(capacity):
        rows = [event for event in events(path) if event['capacity'] == capacity]
        assert rows
        layouts = {(event['byte_limit'], event['output_reserve']) for event in rows}
        assert len(layouts) == 1
        byte_limit, output_reserve = layouts.pop()
        return dict(capacity=capacity, byte_limit=byte_limit, output_reserve=output_reserve,
                    peak=max((event['active'] for event in rows if event['event'] == 'call_active'), default=0),
                    byte_waits=sum(event.get('byte_wait', False) for event in rows))
    return read
