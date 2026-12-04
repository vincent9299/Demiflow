"""Capture follows real stream dependencies, never unrelated saver latency."""
from types import SimpleNamespace as NS
import time

from demiflow.execution.action_driver import checkpoint_capture as module


def test_independent_capture_does_not_wait_for_other_partition_or_saver(monkeypatch):
    sent = []
    monkeypatch.setattr(module, 'checkpoint_capture_command', lambda request, **kw: kw)
    round = module.CaptureRound.__new__(module.CaptureRound)
    ids = ('sink-a', 'sink-b', 'map-a', 'map-b', 'source')
    round.execution = NS(_pending_completions={}, _checkpoint_deadline=time.monotonic() + 10,
        _bounds=object(), _endpoints={key: NS(request_capture=lambda value, key=key:
            sent.append(key)) for key in ids})
    round.cut = NS(work_assignments={key: (key, 'boot', 1) for key in ids})
    round.registrations = {key: NS(request=object(), capture_id=key) for key in ids}
    round.work_order = ids
    round.groups = {key: (key,) for key in ids}
    round.downstream = {'sink-a': set(), 'sink-b': set(), 'map-a': {'sink-a'},
                        'map-b': {'sink-b'}, 'source': {'map-a', 'map-b'}}
    round.completed, round.captured, round.saved, round.sent = {}, {}, set(), set()
    round.advance()
    assert sent == ['sink-a', 'sink-b']
    round.captured['sink-b'] = object()
    round.advance()
    assert sent == ['sink-a', 'sink-b', 'map-b']
    round.captured['map-b'] = object()
    round.advance()
    assert sent == ['sink-a', 'sink-b', 'map-b']
    round.captured['sink-a'] = object()
    round.advance()
    assert sent[-1] == 'map-a'
    round.captured['map-a'] = object()
    round.advance()
    assert sent[-1] == 'source' and len(sent) == len(ids)
    assert not round.saved  # All actual savers may still be running.
    round.advance()
    assert len(sent) == len(ids)
