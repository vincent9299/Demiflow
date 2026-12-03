"""Cleanup retains the original binding and independently retryable owners."""
import asyncio
import time
from types import SimpleNamespace
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.kernels.async_instance import AsyncInstance
from demiflow.execution.operator_bindings.work import OperatorAdapter


def kernel_for(actor):
    from test_runtime_v3_k import spec, program, InputPort, OperatorKernel
    from test_module_09_kernel_work_binding import bound_services as services
    from dataclasses import replace
    from demiflow.execution.compiler_support.dataflow_native import operator_execution_fields
    svc = services(programs={'fn': program(actor)})
    value = spec('MapOp', {'program': 'fn'}, inputs=[InputPort('input', 'incremental')])
    fields, effect = operator_execution_fields(value)
    value = replace(value, configuration={**value.configuration, **fields}, effect=effect)
    kernel = OperatorKernel(value, services=svc, partition_id='p0')
    return kernel


def test_private_kernel_detaches_before_close_and_retries_same_failed_owner():
    events, loops = [], []
    class Actor:
        async def aclose(self):
            events.append('close')
            loops.append(asyncio.get_running_loop())
            if events.count('close') == 1:
                raise DataflowError('UNKNOWN_EFFECT', 'client has not exited')
        def __call__(self, row):
            return row
    async def detach(target, *, deadline):
        events.append('detach')
        loops.append(asyncio.get_running_loop())
    kernel = kernel_for(Actor())
    kernel._adapter = replace(kernel._adapter, detach=detach)
    kernel.start()
    original = kernel._instance
    with pytest.raises(DataflowError, match='UNKNOWN_EFFECT'):
        kernel.close()
    assert not kernel._closed and kernel._instance is original
    assert kernel._instances == [original] and original.thread.is_alive()
    with pytest.raises(DataflowError, match='closed'):
        kernel.start()
    kernel.close()
    assert kernel._closed and kernel._instances == []
    assert events == ['detach', 'close', 'close'] and len(set(loops)) == 1
    assert not original.thread.is_alive()


def test_failed_detach_keeps_original_services_and_retries_before_close():
    events = []
    class Actor:
        def __call__(self, row):
            return row
        async def aclose(self):
            events.append('close')
    async def detach(target, *, deadline):
        events.append('detach')
        if len(events) == 1:
            raise DataflowError('UNKNOWN_EFFECT', 'binding still has live IO')
    kernel = kernel_for(Actor())
    kernel._adapter = replace(kernel._adapter, detach=detach)
    kernel.start()
    original = kernel._instance
    with pytest.raises(DataflowError, match='UNKNOWN_EFFECT'):
        kernel.close(cancel=False)
    assert events == ['detach'] and original.services is kernel._services
    assert not original._closed and not original._work_open
    kernel.close()
    assert events == ['detach', 'detach', 'close'] and kernel._closed


def test_start_failure_keeps_primary_error_and_pending_cleanup():
    primary = ValueError('original start failed')
    class Actor:
        attempts = 0
        def __call__(self, row):
            return row
        async def astart(self):
            raise primary
        async def aclose(self):
            self.attempts += 1
            if self.attempts == 1:
                raise RuntimeError('close failed')
    async def detach(target, *, deadline):
        pass
    kernel = kernel_for(Actor())
    kernel._adapter = replace(kernel._adapter, detach=detach)
    with pytest.raises(ValueError) as caught:
        kernel.start()
    assert caught.value is primary and 'close failed' in str(primary.__cause__)
    assert 'cleanup remains pending' in primary.__notes__[0]
    assert kernel._instance is not None and not kernel._closed
    kernel.close()
    assert kernel._closed


def test_shared_detach_does_not_wait_for_another_occurrences_call():
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from demiflow.execution.kernels.shared import SharedActor
    entered, release = Event(), Event()
    svc = SimpleNamespace(bounds=SimpleNamespace(timeout_ms=2000), check_stop=lambda: None,
                          work='w', assignment_epoch=1, assignment='a')
    async def target(value):
        entered.set()
        while not release.is_set():
            await asyncio.sleep(.001)
        return value
    owner = object()
    shared = SharedActor({'members': ('a', 'b')}, owner)
    first = shared.acquire('a', lambda x: x, svc, timeout=None, await_calls=True, lifecycle=None)
    second = shared.acquire('b', target, svc, timeout=None, await_calls=True, lifecycle=None)
    async def detach(target, *, deadline):
        pass
    first.start()
    try:
        with ThreadPoolExecutor(1) as pool:
            call = pool.submit(second, 1)
            assert entered.wait(1)
            first.detach_work(detach, deadline=time.monotonic() + .2)
            assert first._work_detached and not call.done()
            release.set()
            assert call.result(1) == 1
        second.detach_work(detach, deadline=time.monotonic() + 1)
    finally:
        release.set()
        first.close()
        second.close()


@pytest.mark.parametrize('field', ['output', 'finish', 'batch', 'call', 'task'])
@pytest.mark.parametrize('value,code', [(2**63-1, 'BUDGET_EXCEEDED'), (True, 'CORRUPT_ARTIFACT')])
def test_counters_fail_before_call_or_output_frontier_changes(field, value, code):
    from demiflow.execution.kernels.operator import OperatorKernel
    kernel = OperatorKernel.__new__(OperatorKernel)
    if field in ('output', 'finish'):
        kernel._recovery_buffering = False
        kernel._skip = 0
        kernel._emitted = value if field == 'output' else 7
        kernel._finish_cursor = {'emitted': value} if field == 'finish' else None
        before = kernel._emitted
        operation = lambda: list(kernel._emit(iter((object(),))))
    elif field == 'batch':
        kernel._batch_ordinal = value
        kernel._batch_membership = SimpleNamespace(bind=lambda *args: pytest.fail('membership changed'))
        operation = lambda: list(kernel._invoke_batch((object(),)))
    elif field == 'call':
        instance = SimpleNamespace(native_call_ordinal=value)
        kernel._slot_instance = lambda slot: instance
        operation = lambda: kernel._call_scope(0)
    else:
        kernel._task_frontier = value
        operation = lambda: kernel._task_record(object())
    with pytest.raises(DataflowError, match=code):
        operation()
    if field in ('output', 'finish'):
        assert kernel._emitted == before
    elif field == 'batch':
        assert kernel._batch_ordinal == value
    elif field == 'call':
        assert instance.native_call_ordinal == value
    else:
        assert kernel._task_frontier == value


def test_semantic_snapshot_permission_cannot_supply_missing_invocation_proof(monkeypatch):
    from demiflow.execution.kernels.operator import OperatorKernel
    from demiflow.execution.operator_bindings import state
    kernel = OperatorKernel.__new__(OperatorKernel)
    kernel._instances = [None]
    kernel._spec = SimpleNamespace(configuration={'execution_contract': {'snapshot_mode': 'none'}})
    queried = []
    monkeypatch.setattr(state, 'snapshot_ready', lambda *a, **k: queried.append(k) or True)
    assert not kernel.can_snapshot_pending and not queried
    kernel._spec.configuration['execution_contract']['pending_image'] = {'snapshot_pending': False}
    assert not kernel.can_snapshot_pending and not queried
    kernel._spec.configuration['execution_contract']['pending_image']['snapshot_pending'] = True
    assert kernel.can_snapshot_pending and queried == [{'spec': kernel._spec, 'pending': True}]


def test_unsupported_snapshot_marks_original_restriction_and_keeps_call_alive(monkeypatch):
    from demiflow.execution.kernels.operator import OperatorKernel
    from demiflow.execution.operator_bindings import state
    kernel = OperatorKernel.__new__(OperatorKernel)
    kernel._instances = [None]
    kernel._spec = SimpleNamespace(configuration={'execution_contract': {
        'snapshot_mode': 'versioned', 'pending_image': {'snapshot_pending': True}}})
    kernel._occurrence = 'original'
    kernel.recovery_restriction = None
    restricted = []
    kernel._services = SimpleNamespace(journal=SimpleNamespace(restrict_recovery=restricted.append))
    def unsupported(*a, **k):
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'No registered versioned state snapshot')
    monkeypatch.setattr(state, 'snapshot_ready', unsupported)
    assert not kernel.can_snapshot_pending and not kernel.can_snapshot_pending
    assert restricted == ['original'] and 'versioned' in kernel.recovery_restriction
    assert kernel._instances == [None]


@pytest.mark.parametrize('failure_stage', ['resource_bind', 'factory', 'work_bind'])
def test_partial_private_construction_retains_original_resources_for_retry(monkeypatch, failure_stage):
    from demiflow.execution.kernels import operator
    from demiflow.execution.operator_bindings import work
    primary, events = ValueError('original construction failed'), []
    class Actor:
        def __call__(self, row):
            return row
        async def astart(self):
            pytest.fail('failed construction reached start')
        async def aclose(self):
            events.append('actor-close')
    class Resources:
        closes = 0
        def bind_tasks(self, *, create_task):
            self.create_task = create_task
            if failure_stage == 'resource_bind':
                raise primary
        async def astart(self):
            pytest.fail('failed construction started resources')
        async def aclose(self):
            self.closes += 1
            events.append('resource-close')
            if self.closes == 1:
                raise RuntimeError('original resource still held')
    actor, resources = Actor(), Resources()
    kernel = kernel_for(actor)
    async def detach(target, *, deadline):
        assert target is actor
        events.append('detach')
    kernel._adapter = replace(kernel._adapter, detach=detach)
    monkeypatch.setattr(work, 'bind_explicit_resources', lambda declaration, **kw: (declaration, resources))
    resolve = operator._resolve_instance
    def factory(*args, **kwargs):
        if failure_stage == 'factory':
            raise primary
        return resolve(*args, **kwargs)
    monkeypatch.setattr(operator, '_resolve_instance', factory)
    def bind(target, *a, **kw):
        assert target is actor
        raise primary
    monkeypatch.setattr(work, 'bind_work', bind)
    with pytest.raises(ValueError) as caught:
        kernel.start()
    assert caught.value is primary and 'original resource still held' in str(primary.__cause__)
    held = kernel._instance
    assert held is not None and held.resources is resources and not held._closed
    assert resources.closes == 1
    kernel.close()
    assert resources.closes == 2 and kernel._closed and held._closed
    assert events == (['detach', 'actor-close'] if failure_stage == 'work_bind' else []) + [
        'resource-close', 'resource-close']


@pytest.mark.parametrize('failure_stage', ['resource_bind', 'work_bind'])
def test_partial_shared_member_keeps_other_member_and_original_resource_owner(monkeypatch, failure_stage):
    from demiflow.execution.kernels.shared import SharedActor
    from demiflow.execution.operator_bindings import work
    primary, events = ValueError('original shared member failed'), []
    class Actor:
        def __call__(self, row):
            return row
        async def aclose(self):
            events.append('actor-close')
    class Resources:
        closes = 0
        def bind_tasks(self, *, create_task):
            self.create_task = create_task
            if failure_stage == 'resource_bind':
                raise primary
        async def astart(self):
            pytest.fail('failed shared member started resources')
        async def aclose(self):
            self.closes += 1
            events.append('resource-close')
            if self.closes == 1:
                raise RuntimeError('shared resource still held')
    actor, resources = Actor(), Resources()
    kernel = kernel_for(actor)
    occurrence = kernel._occurrence
    from test_chunk_contract import work as original_work
    kernel._services.work = original_work()
    kernel._services.assignment_epoch = 3
    shared = SharedActor({'members': (occurrence, 'other'), 'owner': occurrence, 'state_owner': occurrence}, actor)
    other = shared.acquire('other', actor, kernel._services, timeout=None, await_calls=True, lifecycle=None)
    other.start()
    kernel._shared_actor = shared
    monkeypatch.setattr(work, 'bind_explicit_resources', lambda declaration, **kw: (declaration, resources))
    def bind(*a, **kw):
        raise primary
    monkeypatch.setattr(work, 'bind_work', bind)
    with pytest.raises(ValueError) as caught:
        kernel.start()
    assert caught.value is primary and shared.active == {'other'}
    assert not shared.base._closed and not events
    assert resources in shared.base.resources.members
    with pytest.raises(BaseExceptionGroup, match='physically closed'):
        other.close()
    assert not other._closed and not shared.base._closed
    other.close()
    assert other._closed and shared.base._closed
    assert events == ['actor-close', 'resource-close', 'resource-close']
