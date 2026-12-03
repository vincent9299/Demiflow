"""Physical invocation retirement keeps failed original cleanup reachable."""
import threading
import time

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.kernels.concurrent_calls import (
    _InvocationCompletion, _CALL_COMPLETION, invoke_callback)
from test_execution_slots_runtime import slots, calls, row, OCCURRENCE, wait_until


@pytest.mark.parametrize('after_return', [False, True])
def test_original_permit_finish_failure_can_retry_without_a_second_permit(monkeypatch, after_return):
    owner, _ = slots()
    permit = owner.try_begin(OCCURRENCE)
    original, attempted, notified = owner.finish, [], []
    def finish(value):
        attempted.append(value)
        if after_return or len(attempted) > 1:
            original(value)
        if len(attempted) == 1:
            raise RuntimeError('original permit retirement interrupted')
    monkeypatch.setattr(owner, 'finish', finish)
    completion = _InvocationCompletion(owner, permit, on_finished=lambda: notified.append(True))
    with pytest.raises(RuntimeError):
        completion.finish()
    assert not completion._retired and completion._slots is owner and completion._permit == permit
    assert owner.callbacks_idle(OCCURRENCE) is after_return and not notified
    completion.close()
    completion.close()
    assert completion._retired and completion._slots is completion._permit is None
    assert attempted == [permit, permit] and notified == [True] and owner.callbacks_idle(OCCURRENCE)


def test_original_notification_retries_without_returning_permit_twice(monkeypatch):
    owner, _ = slots()
    permit = owner.try_begin(OCCURRENCE)
    finished, notifications = [], []
    original = owner.finish
    monkeypatch.setattr(owner, 'finish', lambda value: finished.append(value) or original(value))
    def notify():
        notifications.append(True)
        if len(notifications) == 1:
            raise RuntimeError('completion report has not exited')
    completion = _InvocationCompletion(owner, permit, on_finished=notify)
    with pytest.raises(RuntimeError):
        completion.finish()
    assert owner.callbacks_idle(OCCURRENCE) and completion._permit_returned and not completion._retired
    completion.close()
    assert completion._retired and finished == [permit] and len(notifications) == 2


def test_callback_primary_survives_failed_completion_and_iterator_close():
    owner, _ = slots()
    permit = owner.try_begin(OCCURRENCE)
    completion = _InvocationCompletion(owner, permit)
    primary, allowed = ValueError('original callback failed'), [False]
    class Results:
        def __iter__(self):
            return self
        def __next__(self):
            raise primary
        def close(self):
            if not allowed[0]:
                raise RuntimeError('original callback iterator remains live')
    original = Results()
    result = completion.returned(original)
    with pytest.raises(ValueError) as caught:
        next(result)
    assert caught.value is primary and 'cleanup remains pending' in primary.__notes__[0]
    assert result._value is original and completion._iterator is result
    assert not owner.callbacks_idle(OCCURRENCE)
    allowed[0] = True
    completion.close()
    assert completion._retired and result._value is result._completion is None


def test_failed_completion_stays_in_original_job_and_preserves_input(monkeypatch):
    owner, _ = slots()
    queue = calls(owner)
    original, allowed = owner.finish, [False]
    primary = RuntimeError('original permit return failed')
    def finish(value):
        if not allowed[0]:
            raise primary
        original(value)
    monkeypatch.setattr(owner, 'finish', finish)
    input = row(0)
    try:
        try:
            list(queue.submit(lambda _: iter((invoke_callback(lambda value: value, row(1)),)),
                scope=lambda _: 'e'*64, input=input))
        except RuntimeError as caught:
            assert caught is primary
        wait_until(lambda: 'completion' in queue._call_states[0])
        completion = queue._call_states[0]['completion']
        with pytest.raises(RuntimeError) as caught:
            queue.close(timeout=1)
        assert caught.value is primary and not completion._retired
        assert queue.jobs[0][3]['input'] is input and queue.pending
        assert not owner.callbacks_idle(OCCURRENCE)
        allowed[0] = True
        queue.close(timeout=1)
        assert completion._retired and not queue.pending and owner.callbacks_idle(OCCURRENCE)
    finally:
        allowed[0] = True
        queue.close(timeout=2)


def test_original_eof_and_blocking_close_wait_for_actual_child_thread_exit():
    owner, _ = slots()
    queue = calls(owner)
    entered, proceed, exited = threading.Event(), threading.Event(), threading.Event()
    threads = []
    def callback(value):
        release = _CALL_COMPLETION.get().hold()
        def run():
            try:
                entered.set()
                assert proceed.wait(3)
            finally:
                exited.set()
                release()
        thread = threading.Thread(target=run)
        threads.append(thread)
        thread.start()
        return value
    input = row(0)
    try:
        results = list(queue.submit(lambda _: iter((invoke_callback(callback, row(1)),)),
            scope=lambda _: 'e'*64, input=input))
        assert entered.wait(1)
        wait_until(lambda: queue.jobs[0][2].done() or not queue.jobs[0][1].empty())
        for _ in range(10):
            results.extend(queue.poll())
            if queue.jobs[0][2].done():
                break
            time.sleep(.005)
        assert results == [row(1)] and queue.pending and not exited.is_set()
        assert list(queue.poll()) == [] and queue.jobs[0][3]['input'] is input
        with pytest.raises(DataflowError, match='descendants have not exited'):
            queue.close(timeout=.01)
        assert queue.pending and queue.jobs[0][3]['input'] is input
        proceed.set()
        for thread in threads:
            thread.join(1)
        assert exited.is_set()
        queue.close(timeout=1)
        assert not queue.pending and owner.callbacks_idle(OCCURRENCE)
    finally:
        proceed.set()
        for thread in threads:
            thread.join(2)
        queue.close(timeout=2)


@pytest.mark.parametrize('controlled', [False, True])
def test_failed_actual_compute_iterator_remains_in_its_original_job(controlled):
    from demiflow.execution.kernels.concurrent_calls import ConcurrentCalls
    owner, _ = slots()
    queue = calls(owner) if controlled else ConcurrentCalls(1, check_stop=lambda: None)
    primary, allowed, entered = ValueError('actual next failed'), [False], threading.Event()
    class Iterator:
        def __iter__(self):
            return self
        def __next__(self):
            entered.set()
            raise primary
        def close(self):
            if not allowed[0]:
                raise RuntimeError('actual iterator still has its resources')
    actual, input = Iterator(), row(0)
    try:
        try:
            list(queue.submit(lambda _: actual, scope=lambda _: 'e'*64, input=input))
        except ValueError as caught:
            assert caught is primary
        assert entered.wait(1)
        with pytest.raises(RuntimeError, match='actual iterator'):
            queue.close(timeout=1)
        assert queue.jobs[0][3]['iterator'] is actual and queue.jobs[0][3]['input'] is input
        if controlled:
            assert not owner.callbacks_idle(OCCURRENCE)
        allowed[0] = True
        queue.close(timeout=1)
        assert not queue.pending
        if controlled:
            assert owner.callbacks_idle(OCCURRENCE)
    finally:
        allowed[0] = True
        queue.close(timeout=2)


def test_failed_completion_report_does_not_strand_independent_growth_exit(monkeypatch):
    from demiflow.execution.worker.checkpoint_window import growth_scope
    owner, _ = slots()
    queue = calls(owner)
    allowed, released, holds = [False], [], []
    class Growth:
        def hold(self, **kwargs):
            ordinal = len(holds)
            holds.append(ordinal)
            def release():
                assert ordinal not in released
                released.append(ordinal)
            return release
    original = queue._report_demand
    def report():
        if any(state['callback_finished'] for state in queue._call_states.values()) and not allowed[0]:
            raise RuntimeError('original completion report failed')
        original()
    monkeypatch.setattr(queue, '_report_demand', report)
    try:
        with growth_scope(Growth()):
            try:
                list(queue.submit(lambda _: iter((invoke_callback(lambda value: value, row(1)),)),
                    scope=lambda _: 'e'*64, input=row(0)))
            except RuntimeError as error:
                assert 'completion report' in str(error)
        wait_until(lambda: len(released) == 1)
        assert released == [1] and owner.callbacks_idle(OCCURRENCE)
        completion = queue._call_states[0]['completion']
        with pytest.raises(RuntimeError, match='completion report'):
            queue.close(timeout=1)
        assert queue.pending and not completion._retired and released == [1]
        allowed[0] = True
        queue.close(timeout=1)
        assert not queue.pending and completion._retired and released == [1, 0]
    finally:
        allowed[0] = True
        queue.close(timeout=2)


@pytest.mark.parametrize('controlled', [False, True])
def test_real_pool_thread_start_failure_keeps_original_registered_job(monkeypatch, controlled):
    from demiflow.execution.kernels.concurrent_calls import ConcurrentCalls
    owner, _ = slots()
    queue = calls(owner) if controlled else ConcurrentCalls(1, check_stop=lambda: None,
        byte_limit=1024, output_reserve=256)
    primary = RuntimeError('original worker thread could not start')
    def cannot_start():
        raise primary
    monkeypatch.setattr(queue.pool, '_adjust_thread_count', cannot_start)
    input = row(0)
    try:
        with pytest.raises(RuntimeError) as caught:
            list(queue.submit(lambda _: pytest.fail('unstarted callback executed'),
                scope=lambda _: 'e'*64, input=input))
        assert caught.value is primary and queue.pending
        assert queue.jobs[0][3]['input'] is input and queue.jobs[0][2].cancelled()
        assert not queue.pool._work_queue.empty()
        queue.close(timeout=1)
        assert not queue.pending and queue.bytes_in_flight == 0 and owner.callbacks_idle(OCCURRENCE)
    finally:
        queue.close(timeout=2)


def test_scope_failure_never_removes_original_available_slot():
    from demiflow.execution.kernels.concurrent_calls import ConcurrentCalls
    queue = ConcurrentCalls(1, check_stop=lambda: None)
    try:
        def scope(slot):
            raise ValueError('invalid original invocation scope')
        with pytest.raises(ValueError):
            list(queue.submit(lambda _: pytest.fail('invalid scope executed'), scope=scope, input=row(0)))
        assert list(queue.slots) == [0] and not queue.pending
    finally:
        queue.close(timeout=1)


def test_post_start_registration_failure_keeps_real_running_callback(monkeypatch):
    from demiflow.execution.kernels.concurrent_calls import ConcurrentCalls
    from demiflow.resources import capacity
    queue = ConcurrentCalls(1, check_stop=lambda: None)
    entered, proceed = threading.Event(), threading.Event()
    def compute(slot):
        entered.set()
        assert proceed.wait(2)
        yield row(1)
    primary = RuntimeError('original physical thread registration failed')
    monkeypatch.setattr(capacity, 'track_owned_thread', lambda thread: (_ for _ in ()).throw(primary))
    try:
        with pytest.raises(RuntimeError) as caught:
            list(queue.submit(compute, scope=lambda _: 'e'*64, input=row(0)))
        assert caught.value is primary and entered.wait(1)
        assert queue.pending and queue.jobs[0][2].running()
        with pytest.raises(DataflowError, match='invocations did not drain'):
            queue.close(timeout=.01)
        assert queue.pending and queue.jobs[0][3]['input'] == row(0)
        proceed.set()
        queue.close(timeout=1)
        assert not queue.pending
    finally:
        proceed.set()
        queue.close(timeout=2)


def test_failed_original_job_growth_release_survives_eof_and_close_retry():
    from demiflow.execution.kernels.concurrent_calls import ConcurrentCalls
    from demiflow.execution.worker.checkpoint_window import growth_scope
    queue = ConcurrentCalls(1, check_stop=lambda: None)
    allowed, released = [False], []
    class Growth:
        def hold(self, **kwargs):
            def release():
                if not allowed[0]:
                    raise RuntimeError('original growth release remains pending')
                released.append(True)
            return release
    input = row(0)
    try:
        with growth_scope(Growth()):
            try:
                list(queue.submit(lambda _: iter(()), scope=lambda _: 'e'*64, input=input))
            except RuntimeError as error:
                assert 'growth release' in str(error)
        wait_until(lambda: queue.jobs[0][2].done())
        with pytest.raises(RuntimeError, match='growth release'):
            list(queue.poll())
        assert queue.pending and queue.jobs[0][3]['input'] is input and queue._growth_jobs
        with pytest.raises(RuntimeError, match='growth release'):
            queue.close(timeout=1)
        assert queue.pending and queue._growth_jobs and not released
        allowed[0] = True
        queue.close(timeout=1)
        assert not queue.pending and not queue._growth_jobs and released == [True]
    finally:
        allowed[0] = True
        queue.close(timeout=2)
