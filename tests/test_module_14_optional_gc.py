"""Only a collection that never starts can be an optional deferral."""
from types import SimpleNamespace
import time

from demiflow.execution.storage import gc
from test_runtime_v3_x import make_bounds


def original_run(*, remaining):
    return SimpleNamespace(_published_gc_pending=make_bounds(timeout_ms=5000),
        deadline=time.time() + remaining, started=time.monotonic(), limits={'timeout_s': 60},
        journal=object(), fence='original')


def test_only_original_time_rejection_before_collection_is_deferred(monkeypatch):
    entered = []
    def collect(*args, **kwargs):
        entered.append(True)
        return {'removed': 0, 'bytes': 0, 'blocked': 'actual started cleanup is unknown'}
    monkeypatch.setattr(gc, '_collect', collect)
    near = original_run(remaining=.1)
    gc.finish_run_gc(near)
    assert near._published_gc_result['deferred'] is True
    assert near._published_gc_result['bytes'] == 0 and not entered
    started = original_run(remaining=30)
    gc.finish_run_gc(started)
    assert entered == [True]
    assert started._published_gc_result['blocked'] == 'actual started cleanup is unknown'
    assert started._published_gc_result.get('deferred') is not True


def test_unknown_owner_precedes_optional_time_deferral():
    run = original_run(remaining=.1)
    run._published_gc_guard_failed = True
    gc.finish_run_gc(run)
    assert run._published_gc_result['blocked'] == 'Original owner exit remains unconfirmed'
    assert run._published_gc_result.get('deferred') is not True
