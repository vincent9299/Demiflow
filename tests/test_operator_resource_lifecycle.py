"""Explicit resource lifetime stays on the real instance loop and original owner."""
import asyncio
from types import SimpleNamespace

import pytest

from demiflow.execution.kernels.async_instance import AsyncInstance
from demiflow.execution.contracts.dataflow_errors import DataflowError


def services():
    return SimpleNamespace(bounds=SimpleNamespace(timeout_ms=2000), check_stop=lambda: None)


@pytest.mark.parametrize('failure', [None, 'resource-start', 'actor-start', 'actor-close'])
def test_resources_start_before_actor_and_exit_after_actor_on_same_loop(failure):
    events, loops = [], []

    class Resources:
        def bind_tasks(self, create_task):
            self.create_task = create_task

        async def astart(self):
            loops.append(asyncio.get_running_loop())
            events.append('resource-start')
            self.done = asyncio.Event()
            async def service():
                try:
                    await self.done.wait()
                finally:
                    events.append('service-exited')
            self.task = self.create_task(service())
            if failure == 'resource-start':
                raise ValueError(failure)

        async def aclose(self):
            loops.append(asyncio.get_running_loop())
            events.append('resource-close')
            self.done.set()
            await self.task

    class Actor:
        async def astart(self):
            loops.append(asyncio.get_running_loop())
            events.append('actor-start')
            if failure == 'actor-start':
                raise ValueError(failure)

        async def aclose(self):
            loops.append(asyncio.get_running_loop())
            assert not resources.task.done()
            events.append('actor-close')
            if failure == 'actor-close' and events.count('actor-close') == 1:
                raise ValueError(failure)

        async def __call__(self, row):
            assert not resources.task.done()
            return row

    resources, actor = Resources(), Actor()
    instance = AsyncInstance(actor, services(), owner=actor, resources=resources)
    assert instance.owner is actor and instance.target is actor
    if failure in ('resource-start', 'actor-start'):
        with pytest.raises(ValueError, match=failure):
            instance.start()
    else:
        instance.start()
        assert instance({'value': 1}) == {'value': 1}
    thread = instance.thread
    if failure == 'actor-close':
        with pytest.raises(ValueError, match=failure):
            instance.close()
        assert thread.is_alive() and not instance._closed and not instance.loop.is_closed()
        assert not resources.task.done() and 'resource-close' not in events
    else:
        instance.close()
    instance.close()
    assert len(set(loops)) == 1 and loops[0].is_closed()
    assert not thread.is_alive()
    assert events[0] == 'resource-start'
    assert events[-3:] == ['actor-close', 'resource-close', 'service-exited']
    assert events.count('resource-start') == events.count('resource-close') == 1


def test_resource_unknown_close_keeps_original_loop_for_physical_retry():
    events = []

    class Resources:
        def bind_tasks(self, create_task):
            self.create_task = create_task

        async def astart(self):
            self.release = asyncio.Event()
            self.task = self.create_task(self.release.wait())

        async def aclose(self):
            events.append('close')
            if len(events) == 1:
                raise DataflowError('UNKNOWN_EFFECT', 'original resource has not exited')
            self.release.set()
            await self.task

    resources = Resources()
    target = lambda row: row
    instance = AsyncInstance(target, services(), resources=resources)
    instance.start()  # Resource starts even when the plain callable has no astart.
    thread, loop = instance.thread, instance.loop
    with pytest.raises(DataflowError, match='UNKNOWN_EFFECT'):
        instance.close()
    assert thread.is_alive() and instance.loop is loop and not loop.is_closed()
    assert not instance._closed and not resources.task.done()
    instance.close()
    assert events == ['close', 'close'] and not thread.is_alive() and loop.is_closed()
    instance.close()
    assert events == ['close', 'close']


def test_resident_resource_rebind_retires_original_work_before_new_authority():
    import time
    events = []
    first, second = services(), services()
    first.work, second.work = 'first', 'second'

    class Resources:
        def __init__(self):
            self.services = first

        def bind_tasks(self, create_task):
            self.create_task = create_task

        async def astart(self):
            self.exited = asyncio.Event()
            self.task = self.create_task(self.exited.wait())
            events.append(('start', self.services.work))

        async def detach_work(self, *, deadline):
            assert self.services is first
            events.append(('detach', self.services.work))
            self.exited.set()
            await self.task
            self.services = None

        async def rebind_work(self, current, *, deadline):
            assert self.services is None and self.task.done()
            self.services = current
            await self.astart()

        async def aclose(self):
            events.append(('close', self.services.work))
            self.exited.set()
            await self.task
            self.services = None

    resources = Resources()
    target = lambda row: (row, resources.services.work)
    instance = AsyncInstance(target, first, resident=True, resources=resources)
    instance.start()
    loop, thread, state_owner = instance.loop, instance.thread, instance.owner
    assert instance(1) == (1, 'first')

    async def detach(actor, *, deadline):
        assert actor is target
        events.append(('actor-detach', resources.services.work))

    instance.detach_work(detach, deadline=time.monotonic() + 2)
    assert instance.services is None and resources.services is None
    with pytest.raises(DataflowError, match='CANCELLED'):
        instance(2)
    instance.rebind_work(second, lambda actor: None, deadline=time.monotonic() + 2)
    assert instance(3) == (3, 'second')
    assert instance.loop is loop and instance.thread is thread and instance.owner is state_owner
    instance.close()
    assert events == [('start', 'first'), ('actor-detach', 'first'), ('detach', 'first'),
                      ('start', 'second'), ('close', 'second')]
    assert not thread.is_alive()
