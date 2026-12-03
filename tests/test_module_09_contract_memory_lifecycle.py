"""Original child grants and sealed lifecycle use the real owner and deadline."""
import asyncio
from contextvars import copy_context
import threading
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.frame_workspace import FrameWorkspace
from demiflow.execution.kernels.async_instance import AsyncInstance, current_callback_deadline


def services():
    return NS(bounds=NS(timeout_ms=2000), check_stop=lambda: None)


def facts(**hooks):
    return dict(schema='demiflow.operator_lifecycle.v1', resolution='static',
                hooks={name: hooks.get(name, False) for name in ('start', 'astart', 'astop', 'close', 'aclose')})


@pytest.mark.parametrize('claim', ['business', 'save', 'capture', 'queue'])
def test_child_holding_cannot_be_overwritten_by_another_original_owner(claim):
    wake = []
    space = FrameWorkspace(100, wake.append)
    with space.hold_child_control(61, owner='original-intent'):
        assert space.query() == space.queue_capacity()[1] == 39
        if claim == 'queue':
            assert not space.hold_queue(40)
            assert space.hold_queue(39)
            space.release_queue(39)
        elif claim == 'capture':
            with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
                space.hold_capture('original-cut', 40)
        else:
            with pytest.raises(DataflowError, match='BUDGET_EXCEEDED|CAPACITY_PENDING'):
                space.claim(claim, 40)
        space.observe_business(0)  # Retiring a work cannot return its child bytes.
        assert space.query() == 39
    assert space.query() == 100 and wake[-1] == 'child_control'


def test_child_failed_admission_and_exception_release_keep_original_account():
    wake = []
    space = FrameWorkspace(10, wake.append)
    with space.hold_child_control(10, owner='first'):
        with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
            with space.hold_child_control(1, owner='second'):
                pytest.fail('not admitted')
        assert space.query() == 0
    hold = space.hold_child_control(7, owner='retry')
    with pytest.raises(RuntimeError, match='cleanup'):
        with hold:
            raise RuntimeError('cleanup')
    hold.__exit__(None, None, None)  # Repeated context exit cannot refund twice.
    assert space.query() == 10


@pytest.mark.parametrize('awaitable', [False, True])
def test_sync_lifecycle_invocation_and_returned_awaitable_run_on_owner_loop(awaitable):
    seen = []
    def mark(phase):
        seen.append((phase, threading.get_ident(), asyncio.get_running_loop(), current_callback_deadline()))
    class Actor:
        def start(self):
            mark('start')
            async def done():
                mark('start-await')
            return done() if awaitable else None
        def astop(self):
            mark('stop')
        def close(self):
            mark('close')
            async def done():
                mark('close-await')
            return done() if awaitable else None
    instance = AsyncInstance(Actor(), services())
    instance.bind_lifecycle(facts(start=True, astop=True, close=True))
    instance.start()
    instance.start()
    owner_loop = instance.loop
    instance.close()
    assert [row[0] for row in seen].count('start') == 1
    assert all(row[1] == instance.thread.ident and row[2] is owner_loop and row[3] is None for row in seen)
    assert not instance.thread.is_alive()


def test_async_precedence_and_close_failure_retry_keep_one_owner():
    seen = []
    class Actor:
        def start(self):
            pytest.fail('astart is preferred')
        async def astart(self):
            seen.append(('start', asyncio.get_running_loop()))
        def close(self):
            pytest.fail('aclose is preferred')
        async def aclose(self):
            seen.append(('close', asyncio.get_running_loop()))
            if len(seen) == 2:
                raise RuntimeError('retry original close')
    instance = AsyncInstance(Actor(), services())
    instance.bind_lifecycle(facts(start=True, astart=True, close=True, aclose=True))
    instance.start()
    with pytest.raises(RuntimeError, match='retry original close'):
        instance.close()
    assert not instance._closed and instance.thread.is_alive()
    owner_loop = instance.loop
    instance.close()
    assert [name for name, _ in seen] == ['start', 'close', 'close']
    assert all(loop is owner_loop for _, loop in seen)


def test_partial_start_failure_keeps_cleanup_and_history_does_not_enable_sync_start():
    seen = []
    class Actor:
        def start(self):
            seen.append('start')
            raise RuntimeError('partial start')
        def close(self):
            assert asyncio.get_running_loop() is instance.loop
            seen.append('close')
    instance = AsyncInstance(Actor(), services())
    instance.bind_lifecycle(facts(start=True, close=True))
    with pytest.raises(RuntimeError, match='partial start'):
        instance.start()
    instance.close()
    assert seen == ['start', 'close']
    instance = AsyncInstance(Actor(), services())
    instance.bind_lifecycle(None)
    instance.start()
    instance.close()
    assert seen == ['start', 'close', 'close']


def test_function_attributes_cannot_become_lifecycle():
    def function(value):
        return value
    function.start = function.close = lambda: pytest.fail('not an actor')
    instance = AsyncInstance(function, services())
    instance.bind_lifecycle(facts())
    instance.start()
    instance.close()


def test_callback_copied_context_retires_even_before_fixed_deadline():
    saved = []
    async def callback(value):
        deadline = current_callback_deadline()
        assert deadline > asyncio.get_running_loop().time()
        saved.append((copy_context(), deadline))
        await asyncio.sleep(0)
        assert current_callback_deadline() == deadline
        return value
    instance = AsyncInstance(callback, services())
    instance.start()
    try:
        assert instance(1) == 1
        with pytest.raises(DataflowError, match='FENCED'):
            saved[0][0].run(current_callback_deadline)
    finally:
        instance.close()


def test_deadline_port_rejects_elapsed_original_callback_without_refresh():
    import time
    from demiflow.execution.kernels.async_instance import CallbackDeadlineExceeded
    seen = []
    async def callback(value):
        seen.append(current_callback_deadline())
        # Block the loop briefly so the public port itself observes expiry,
        # before asyncio can deliver its separate timeout cancellation.
        time.sleep(.06)
        return current_callback_deadline()
    instance = AsyncInstance(callback, services(), timeout=.02)
    instance.start()
    try:
        with pytest.raises(CallbackDeadlineExceeded):
            instance(1)
        assert len(seen) == 1 and seen[0] < time.monotonic()
    finally:
        instance.close()
    assert current_callback_deadline() is None
