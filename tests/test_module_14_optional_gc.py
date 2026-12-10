"""The storage collector returns facts; 01 owns request/deferral lifecycle."""
from types import SimpleNamespace
import time

from demiflow.execution.storage import gc
from test_runtime_v3_x import make_bounds


def test_original_expired_deadline_precedes_collection_and_is_not_renewed(monkeypatch):
    entered=[]
    monkeypatch.setattr(gc,'_collect',lambda *a,**k:entered.append(k))
    result=gc.finish_run_gc(object(),'original',bounds=make_bounds(timeout_ms=5000),
                            deadline=time.monotonic()-1)
    assert result['removed']==result['bytes']==0 and result['blocked']
    assert not entered and result.get('deferred') is not True


def test_started_collection_failure_remains_blocked_and_run_state_is_not_touched(monkeypatch):
    deadline=time.monotonic()+5
    def collect(*a,**kw):
        assert kw['deadline']==deadline
        return {'removed':0,'bytes':0,'blocked':'actual started cleanup is unknown'}
    monkeypatch.setattr(gc,'_collect',collect)
    result=gc.finish_run_gc(object(),'original',bounds=make_bounds(timeout_ms=5000),deadline=deadline)
    assert result['blocked']=='actual started cleanup is unknown'
    assert result.get('deferred') is not True
    requests=[];run=SimpleNamespace(request_material_gc=lambda b:requests.append(b))
    original=make_bounds();gc.defer_run_gc(run,original)
    assert requests==[original] and set(vars(run))=={'request_material_gc'}
