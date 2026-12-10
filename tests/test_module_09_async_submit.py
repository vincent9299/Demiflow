"""Failed original to_thread submission cannot release work that still runs."""
from contextvars import ContextVar
import threading

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.kernels.async_instance import _AsyncWorkPool, _CallbackWork, _CALLBACK_WORK
from demiflow.execution.kernels.concurrent_calls import _InvocationCompletion
from test_execution_slots_runtime import slots, OCCURRENCE


def test_enqueued_unstarted_failure_cancels_original_body_before_later_worker(monkeypatch):
    pool = _AsyncWorkPool()
    original = pool._adjust_thread_count
    primary = RuntimeError('original thread startup failed')
    def fail():
        raise primary
    monkeypatch.setattr(pool, '_adjust_thread_count', fail)
    executed = []
    try:
        with pytest.raises(RuntimeError) as caught:
            pool.submit(lambda: executed.append('failed unstarted callback ran later'))
        assert caught.value is primary and not pool.pending()
        assert not pool._work_queue.empty()
        monkeypatch.setattr(pool, '_adjust_thread_count', original)
        assert pool.submit(lambda: 'next original job').result(timeout=1) == 'next original job'
        pool.drain(1)
        assert executed == []
    finally:
        pool.shutdown(wait=True)


@pytest.mark.parametrize('failure', ['after_enqueue', 'registration'])
def test_running_child_survives_failed_submit_and_releases_original_permit_only_on_exit(monkeypatch, failure):
    from demiflow.resources import capacity
    pool = _AsyncWorkPool()
    slots_owner, _ = slots()
    completion = _InvocationCompletion(slots_owner, slots_owner.try_begin(OCCURRENCE))
    owner = _CallbackWork(completion)
    entered, proceed = threading.Event(), threading.Event()
    scope = ContextVar('original async child scope', default='outside')
    seen = []
    primary = RuntimeError('original post-enqueue submission failed')
    original = pool._adjust_thread_count
    def child():
        seen.append(scope.get())
        entered.set()
        assert proceed.wait(2)
        seen.append('exited')
    def fail_after_enqueue():
        original()
        assert entered.wait(1)
        raise primary
    def fail_registration(thread):
        assert entered.wait(1)
        raise primary
    if failure == 'after_enqueue':
        monkeypatch.setattr(pool, '_adjust_thread_count', fail_after_enqueue)
    else:
        monkeypatch.setattr(capacity, 'track_owned_thread', fail_registration)
    token, context = _CALLBACK_WORK.set(owner), scope.set('same work')
    try:
        with pytest.raises(RuntimeError) as caught:
            pool.submit(child)
        assert caught.value is primary and entered.is_set()
        completion.finish()
        assert pool.pending_for(owner) and not slots_owner.callbacks_idle(OCCURRENCE)
        with pytest.raises(DataflowError, match='threads did not drain'):
            pool.drain(.01)
        assert seen == ['same work'] and not completion._retired
        proceed.set()
        pool.drain(1)
        completion.close()
        assert seen == ['same work', 'exited']
        assert completion._retired and slots_owner.callbacks_idle(OCCURRENCE)
    finally:
        _CALLBACK_WORK.reset(token)
        scope.reset(context)
        proceed.set()
        pool.shutdown(wait=True)
        completion.close()
