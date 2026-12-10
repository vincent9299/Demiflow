"""Real children and service owners outlive cancelled waiters when necessary."""
import asyncio
from concurrent.futures import ThreadPoolExecutor
import inspect
import threading
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.kernels.async_instance import AsyncInstance


def services():
    return SimpleNamespace(bounds=SimpleNamespace(timeout_ms=2000), check_stop=lambda: None)


@pytest.mark.parametrize('threaded', [False, True])
def test_ordinary_async_return_waits_for_its_real_child(threaded):
    entered, release, exited = threading.Event(), threading.Event(), threading.Event()
    def blocking():
        entered.set()
        assert release.wait(2)
        exited.set()
    async def child():
        if threaded:
            await asyncio.to_thread(blocking)
        else:
            entered.set()
            while not release.is_set():
                await asyncio.sleep(.001)
            exited.set()
    async def callback(value):
        asyncio.create_task(child())
        return value
    instance = AsyncInstance(callback, services())
    instance.start()
    try:
        with ThreadPoolExecutor(1) as executor:
            result = executor.submit(instance, 17)
            assert entered.wait(1)
            assert not result.done()
            release.set()
            assert result.result(1) == 17 and exited.is_set()
    finally:
        release.set()
        instance.close()


def test_service_descendants_remain_owned_until_client_close():
    class Actor:
        async def astart(self):
            self.release = asyncio.Event()
            self.entered = asyncio.Event()
            async def child():
                self.entered.set()
                await self.release.wait()
            async def root():
                self.child = asyncio.create_task(child())
                await self.entered.wait()
            self.root = instance.create_service_task(root())
            await self.root
        async def __call__(self, value):
            assert self.child in instance._service_tasks and not self.child.done()
            return value
        async def aclose(self):
            assert not self.child.done()
            self.release.set()
            await self.child
    actor = Actor()
    instance = AsyncInstance(actor, services())
    instance.start()
    assert instance(9) == 9
    instance.close()
    assert not instance._service_tasks and not instance.thread.is_alive()


def test_service_thread_drains_after_its_client_can_release_it():
    entered, release = threading.Event(), threading.Event()
    class Actor:
        async def astart(self):
            def blocking():
                entered.set()
                assert release.wait(2)
            self.task = instance.create_service_task(asyncio.to_thread(blocking))
        async def aclose(self):
            release.set()
            await self.task
        def __call__(self, value):
            return value
    instance = AsyncInstance(Actor(), services())
    instance.start()
    assert entered.wait(1)
    try:
        instance.close()
        assert not instance.thread.is_alive()
    finally:
        release.set()
        instance.close()


def test_failed_client_close_keeps_original_service_and_loop_for_retry():
    class Actor:
        attempts = 0
        async def astart(self):
            self.release = asyncio.Event()
            self.task = instance.create_service_task(self.release.wait())
        async def aclose(self):
            self.attempts += 1
            if self.attempts == 1:
                raise DataflowError('UNKNOWN_EFFECT', 'client has not finished closing')
            self.release.set()
            await self.task
    actor = Actor()
    instance = AsyncInstance(actor, services())
    instance.start()
    loop = instance.loop
    with pytest.raises(DataflowError, match='UNKNOWN_EFFECT'):
        instance.close()
    assert not instance._closed and instance.loop is loop and instance.thread.is_alive()
    assert not actor.task.done()
    instance.close()
    assert actor.attempts == 2 and loop.is_closed() and not instance.thread.is_alive()


def test_service_requires_started_owner_and_closes_rejected_coroutine():
    instance = AsyncInstance(lambda x: x, services())
    async def rejected():
        await asyncio.sleep(0)
    coroutine = rejected()
    async def exercise():
        with pytest.raises(DataflowError, match='INVALID_CONTRACT'):
            instance.create_service_task(coroutine)
    try:
        instance.resolve(exercise())
        assert inspect.getcoroutinestate(coroutine) == inspect.CORO_CLOSED
    finally:
        instance.close()


def test_failed_service_descendant_reaches_instance_lifecycle():
    failure = ValueError('service child failed')
    class Actor:
        async def astart(self):
            async def child():
                raise failure
            async def root():
                self.child = asyncio.create_task(child())
            instance.create_service_task(root())
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            await asyncio.sleep(0)
    instance = AsyncInstance(Actor(), services())
    try:
        with pytest.raises(ValueError) as caught:
            instance.start()
        assert caught.value is failure
    finally:
        instance.close()


def test_resident_instance_service_survives_original_work_detach():
    import time
    first, second = services(), services()
    first.work, second.work = 'first', 'second'
    class Actor:
        async def astart(self):
            self.release = asyncio.Event()
            self.task = instance.create_service_task(self.release.wait())
        async def aclose(self):
            self.release.set()
            await self.task
        def __call__(self, value):
            return value
    actor = Actor()
    instance = AsyncInstance(actor, first, resident=True)
    async def detach(target, *, deadline):
        assert target is actor
    instance.start()
    try:
        task = actor.task
        instance.detach_work(detach, deadline=time.monotonic() + 1)
        assert instance.services is None and not task.done()
        instance.rebind_work(second, lambda target: None, deadline=time.monotonic() + 1)
        assert actor.task is task and instance(4) == 4
    finally:
        instance.close()


@pytest.mark.parametrize('failure_at', ['semantic', 'resources'])
def test_failed_resident_rebind_keeps_new_cleanup_authority(failure_at):
    import time
    first, second, third = services(), services(), services()
    first.work, second.work, third.work = 'first', 'second', 'third'
    events = []
    failure = ValueError('partial original rebind')
    class Resources:
        def bind_tasks(self, *, create_task):
            self.create_task = create_task
        async def astart(self):
            pass
        async def aclose(self):
            events.append(('resource_close', instance.services))
        async def detach_work(self, *, deadline):
            events.append(('resource_detach', instance.services))
        async def rebind_work(self, current, *, deadline):
            events.append(('resource_bind', current))
            if current is second and failure_at == 'resources':
                raise failure
    actor = lambda value: value
    instance = AsyncInstance(actor, first, resident=True, resources=Resources())
    reject_detach = [True]
    async def detach(target, *, deadline):
        assert target is actor
        events.append(('semantic_detach', instance.services))
        if instance.services is second and reject_detach[0]:
            reject_detach[0] = False
            raise RuntimeError('original detach still pending')
    def bind(target):
        assert target is actor
        events.append(('semantic_bind', second))
        if failure_at == 'semantic':
            raise failure
    instance.start()
    try:
        instance.detach_work(detach, deadline=time.monotonic() + 1)
        original_loop = instance.loop
        with pytest.raises(ValueError) as caught:
            instance.rebind_work(second, bind, deadline=time.monotonic() + 1)
        assert caught.value is failure
        assert instance.services is second and not instance._work_open
        with pytest.raises(DataflowError):
            instance(4)
        with pytest.raises(DataflowError, match='Previous operator work'):
            instance.rebind_work(third, lambda target: None, deadline=time.monotonic() + 1)
        with pytest.raises(RuntimeError, match='detach still pending'):
            instance.detach_work(detach, deadline=time.monotonic() + 1)
        assert instance.services is second and not instance._work_detached
        assert ('resource_detach', second) not in events
        instance.detach_work(detach, deadline=time.monotonic() + 1)
        assert events.count(('semantic_detach', second)) == 2
        assert events.count(('resource_detach', second)) == 1
        assert instance.services is None
        instance.rebind_work(third, lambda target: None, deadline=time.monotonic() + 1)
        assert instance.loop is original_loop and instance(4) == 4
        instance.detach_work(detach, deadline=time.monotonic() + 1)
    finally:
        instance.close()


def test_abandoned_cross_thread_waiter_retains_its_actual_late_cleanup_failure():
    import time
    release, entered = threading.Event(), threading.Event()
    notices = []
    async def callback(value):
        entered.set()
        try:
            while not release.is_set():
                await asyncio.sleep(.001)
        except asyncio.CancelledError:
            while not release.is_set():
                await asyncio.sleep(.001)
        return value
    instance = AsyncInstance(callback, services())
    instance.start()
    # Initialize the original loop before installing its failure observer.
    instance.resolve(asyncio.sleep(0))
    instance.loop.call_soon_threadsafe(instance.loop.set_exception_handler,
                                     lambda loop, context: notices.append(context))
    try:
        with pytest.raises(DataflowError, match='deadline'):
            instance.resolve(callback(None), timeout=.03, business_call=True)
        assert entered.is_set()
        deadline = time.monotonic() + 1
        while instance._lifecycle_failure is None and time.monotonic() < deadline:
            time.sleep(.001)
        failure = instance._lifecycle_failure
        assert isinstance(failure, DataflowError)
        assert failure.code == 'DEADLINE_EXCEEDED' and 'cancellation did not drain' in str(failure)
        assert not instance._closed and instance.thread.is_alive()
    finally:
        release.set()
        instance.close()
    assert not notices and not instance.thread.is_alive()
