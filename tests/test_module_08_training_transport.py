"""Deadline admission and actual in-flight ownership for training transport."""
import threading
import time
from types import SimpleNamespace

import pytest

from demiflow.execution.hosts import training_provider_io as transport


@pytest.mark.parametrize('expires_at', ['entry', 'admission', 'authorization'])
def test_expired_admission_starts_no_transport_and_returns_unused_slot(monkeypatch, expires_at):
    clock = [10.0]
    slot = threading.BoundedSemaphore(1)
    authorizations = []
    class Capacity:
        def acquire(self, **kwargs):
            result = slot.acquire(**kwargs)
            if expires_at == 'admission':
                clock[0] = 12.0
            return result
        def release(self):
            slot.release()
    def authorize():
        authorizations.append(True)
        clock[0] = 12.0
    def forbidden_thread(**kwargs):
        pytest.fail('expired admission started a transport thread')
    monkeypatch.setattr(transport, '_TRANSPORT_LIMIT', Capacity())
    monkeypatch.setattr(transport, 'time', SimpleNamespace(monotonic=lambda: clock[0]))
    monkeypatch.setattr(transport, 'threading', SimpleNamespace(Thread=forbidden_thread))
    calls = transport.ProviderCalls(object(), 10)
    with pytest.raises(TimeoutError):
        next(calls.call('start', (), 9.0 if expires_at == 'entry' else 11.0,
                        before_start=authorize))
    assert authorizations == ([True] if expires_at == 'authorization' else [])
    assert calls.outstanding is None
    assert slot.acquire(blocking=False)
    slot.release()


def test_timed_out_call_keeps_original_future_and_slot_until_actual_return(monkeypatch):
    slot = threading.BoundedSemaphore(1)
    entered, release = threading.Event(), threading.Event()
    invocations = []
    def slow(*, deadline):
        invocations.append(deadline)
        entered.set()
        release.wait(5)
        return 'original reply'
    monkeypatch.setattr(transport, '_TRANSPORT_LIMIT', slot)
    calls = transport.ProviderCalls(SimpleNamespace(start=slow), 0.1)
    pending = calls.call('start', (), time.monotonic()+5)
    try:
        next(pending)
        assert entered.wait(2)
        original = calls.outstanding
        with pytest.raises(TimeoutError):
            while True:
                time.sleep(.01)
                next(pending)
        assert not original.done() and not slot.acquire(blocking=False)
        retry = calls.call('start', (), time.monotonic()+5)
        next(retry)
        retry.close()
        assert calls.outstanding is original and len(invocations) == 1
        release.set()
        assert original.result(timeout=3) == 'original reply'
        assert slot.acquire(timeout=3)
        slot.release()
    finally:
        release.set()
        if calls.outstanding is not None:
            calls.outstanding.result(timeout=3)
