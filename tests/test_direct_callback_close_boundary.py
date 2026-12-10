"""Original direct receiver lock must outlive its real callback, not just its thread."""
from contextlib import nullcontext
from contextvars import copy_context
from threading import Condition, Event, Lock, Thread
from types import SimpleNamespace
import time

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner


def direct_runner():
    entered,release,finished=Event(),Event(),Event()
    closed=[]
    class Resource:
        def close(self):
            assert finished.is_set(), 'Actual callback still owns this resource'
            closed.append(True)
    runner=WorkerGraphRunner.__new__(WorkerGraphRunner)
    binding=(SimpleNamespace(work_id='work'),1)
    runner.e=SimpleNamespace(_work_binding=binding,_cancel_event=Event(),_cancel_reason=None,
        _graph=SimpleNamespace(edges=[SimpleNamespace(edge_id='edge', consumer='consumer', input_port='main')]),
        _mailbox=SimpleNamespace(cancel_pending=lambda:None),
        _frame_workspace=SimpleNamespace(business_scope=nullcontext))
    from test_runtime_v3_x import make_bounds
    runner.bounds=make_bounds(timeout_ms=2000)
    runner.services=SimpleNamespace(check_stop=lambda:None)
    runner._enter_node=lambda occurrence:None
    runner._leave_node=lambda previous:None
    runner._calls=None
    runner._dirty_metrics=set()
    runner._condition=Condition();runner._step_lock=Lock();runner._wake_generation=0
    runner._work_binding=binding;runner._direct_context=copy_context()
    runner._checkpoint_window=runner._storage_pause_id=runner._sealed_cut=None
    runner._paused=runner._inputs_sealed=False
    runner._checkpoint_replay=None
    runner.input_ready=lambda occurrence,port:True
    runner._queue=[];runner._cut_controls=[];runner._thread=None;runner._active_finishes={}
    runner._fixed_key_exclusion=runner._join_probe=None
    runner._finite_input=runner._terminal_blocks=Resource();runner._finite={}
    runner._frame_call=lambda *args:None
    def receive(payload,*,prefetched,reservations,owner):
        entered.set()
        assert release.wait(3)
        finished.set()
        return 1
        yield  # The original resumable delivery entry is an iterator.
    runner._receive_delivery_owned=receive
    worker=Thread(target=runner.try_receive_direct,args=({'edge_id':'edge','work_id':'work','assignment_epoch':1},object()))
    worker.start()
    assert entered.wait(1)
    return runner,worker,release,finished,closed


def test_close_waits_for_original_direct_callback_before_retiring_any_resource():
    runner,worker,release,finished,closed=direct_runner()
    returned=Event();errors=[]
    def close():
        try:runner.close(deadline=time.monotonic()+1)
        except BaseException as exc:errors.append(exc)
        finally:returned.set()
    closer=Thread(target=close)
    closer.start()
    try:
        assert runner.e._cancel_event.wait(1)
        assert not returned.wait(.05) and not closed and not finished.is_set()
        assert not runner.try_receive_direct({'edge_id':'edge','work_id':'work','assignment_epoch':1},object())
    finally:
        release.set();worker.join(1);closer.join(1)
    assert not worker.is_alive() and not closer.is_alive() and not errors
    assert returned.is_set() and closed==[True,True]
    assert runner._closed_locally


def test_deadline_keeps_actual_callback_resources_owned_until_later_real_exit():
    runner,worker,release,finished,closed=direct_runner()
    try:
        with pytest.raises(DataflowError,match='Direct business callback'):
            runner.close(deadline=time.monotonic()+.02)
        assert not finished.is_set() and not closed and not getattr(runner,'_closed_locally',False)
        assert not runner.try_receive_direct({'edge_id':'edge','work_id':'work','assignment_epoch':1},object())
    finally:
        release.set();worker.join(1)
    runner.close(deadline=time.monotonic()+1)
    assert finished.is_set() and runner._closed_locally and closed==[True,True]
