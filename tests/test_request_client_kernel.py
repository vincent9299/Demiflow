"""Actual standard kernel construction owns explicit resource lifecycles."""
import asyncio
import json
from pathlib import Path

import pytest

from demiflow import RequestClient, data
from demiflow.execution.contracts.request_shares import QuotaLimit, RequestPolicyDeclaration, RequestResourceDeclaration
from demiflow.execution.pipeline.run_context import ExecutionConfig, RunContext
from test_request_client_resource import server, fetch


class ClientActor:
    def __init__(self, client):
        self.client = client
        self.count = 0

    async def __call__(self, row):
        response = await self.client.request('GET', row['url'])
        self.count += 1
        return {'value': response.text, 'count': self.count}

    def snapshot_state(self):
        return {'count': self.count}

    def restore_state(self, state):
        self.count = state['count']


class SharedClientActor:
    def __init__(self, log):
        self.log = str(log)
        self.count = 0

    async def astart(self):
        with open(self.log, 'a') as out:
            out.write('start\n')

    async def __call__(self, row, *, client):
        response = await client.request('GET', row['url'])
        self.count += 1
        return {**row, 'value': response.text, 'count': self.count}

    def snapshot_state(self):
        return {'count': self.count}

    def restore_state(self, state):
        self.count = state['count']

    async def aclose(self):
        with open(self.log, 'a') as out:
            out.write('close:' + str(self.count) + '\n')


def config(origin, mode):
    return ExecutionConfig(worker_mode=mode, workers=4, partitions=1, batch_rows=1,
        request_policies={'policy': RequestPolicyDeclaration()},
        request_resources={'target': RequestResourceDeclaration('target', 'target',
            limit=QuotaLimit(2), origins=(origin,))})


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_public_function_resource_is_bound_for_each_original_action(tmp_path, mode):
    client = RequestClient('policy')
    with server() as (origin, calls):
        with RunContext.start(tmp_path / 'run', execution=config(origin, mode),
                              limits={'max_requests': 4}) as run:
            pipeline = data.from_items([{'url': origin + '/ok'}]).map(fetch, fn_kwargs={'client': client})
            assert pipeline.take_all(max_rows=4, max_bytes=65536) == [{'value': 'xx'}]
            assert pipeline.take_all(max_rows=4, max_bytes=65536) == [{'value': 'xx'}]
            assert run.journal.budget_consumed('requests') == 2
        assert len(calls) == 2 and client._runtime is None


def test_public_constructor_resource_keeps_actual_business_state_owner(tmp_path):
    client = RequestClient('policy')
    with server() as (origin, calls):
        with RunContext.start(tmp_path / 'run', execution=config(origin, 'thread')) as run:
            rows = data.from_items([{'url': origin + '/ok'}] * 2).map(ClientActor,
                fn_constructor_kwargs={'client': client}).take_all(max_rows=4, max_bytes=65536)
            assert rows == [{'value': 'xx', 'count': 1}, {'value': 'xx', 'count': 2}]
            assert run.journal.budget_consumed('requests') == 2
        assert len(calls) == 2 and client._runtime is None


def test_shared_actor_resources_use_one_original_lifecycle_and_scope(tmp_path, monkeypatch):
    client = RequestClient('policy')
    actor = SharedClientActor(tmp_path / 'lifecycle')
    from demiflow.execution.operator_bindings.request_client_runtime import RequestClientRuntime
    created = []
    original_start = RequestClientRuntime.astart
    async def observe_start(resource):
        existed = resource.manager is not None
        await original_start(resource)
        if not existed:
            created.append((id(resource), resource.occurrence, id(resource.manager)))
    monkeypatch.setattr(RequestClientRuntime, 'astart', observe_start)
    with server() as (origin, calls):
        # This scenario sends a short URL and a two-byte response. Declare that
        # actual bound: two default 16 MiB call windows plus explicit HTTP
        # resources cannot fit the unchanged 224 MiB usable host grant.
        with RunContext.start(tmp_path / 'run', execution=config(origin, 'thread'),
                              limits={'max_row_bytes': 65536}) as run:
            rows = (data.from_items([{'url': origin + '/ok'}])
                .map(actor, fn_kwargs={'client': client})
                .map(actor, fn_kwargs={'client': client})
                .take_all(max_rows=4, max_bytes=65536))
            assert rows == [{'url': origin + '/ok', 'value': 'xx', 'count': 2}]
            assert run.journal.budget_consumed('requests') == 2
        assert len(calls) == 2 and client._runtime is None
    assert Path(actor.log).read_text().splitlines() == ['start', 'close:2']
    # One actor lifecycle does not make two occurrence-bound HTTP resources one.
    assert len(created) == 2
    assert all(len({item[index] for item in created}) == 2 for index in range(3))



def test_shared_actor_default_windows_reject_before_any_http_or_lifecycle(tmp_path):
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    client = RequestClient('policy')
    actor = SharedClientActor(tmp_path / 'lifecycle')
    with server() as (origin, calls):
        with pytest.raises(DataflowError, match='Shared actor closure does not fit') as failure:
            with RunContext.start(tmp_path / 'run', execution=config(origin, 'thread')) as run:
                pipeline = (data.from_items([{'url': origin + '/ok'}])
                    .map(actor, fn_kwargs={'client': client})
                    .map(actor, fn_kwargs={'client': client}))
                try:
                    pipeline.take_all(max_rows=4, max_bytes=65536)
                finally:
                    assert run.journal.budget_consumed('requests') == 0
        assert failure.value.code == 'BUDGET_EXCEEDED'
        assert calls == [] and client._runtime is None
    assert not Path(actor.log).exists()


def test_shared_resource_failure_preserves_original_close_retry():
    from types import SimpleNamespace
    from demiflow.execution.kernels.shared import SharedActor
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from test_operator_resource_lifecycle import services
    events = []

    class Resources:
        def bind_tasks(self, *, create_task):
            self.create_task = create_task
        async def astart(self):
            self.release = asyncio.Event()
            self.task = self.create_task(self.release.wait())
        async def aclose(self):
            events.append('close')
            if len(events) == 1:
                raise DataflowError('UNKNOWN_EFFECT', 'actual shared resource still alive')
            self.release.set()
            await self.task

    service = services()
    service.work = 'work'
    service.assignment_epoch = 1
    service.assignment = 'allocation'
    target = lambda row: row
    shared = SharedActor({'members': ('one',), 'owner': 'one', 'state_owner': 'one'}, target)
    view = shared.acquire('one', target, service, timeout=None, await_calls=True,
                          lifecycle=None, resources=Resources())
    view.start()
    thread = shared.base.thread
    with pytest.raises(BaseExceptionGroup):
        view.close()
    assert not view._closed and thread.is_alive()
    view.close()
    assert view._closed and not thread.is_alive() and events == ['close', 'close']


def test_shared_occurrences_start_later_resources_on_same_base_loop():
    from demiflow.execution.kernels.shared import SharedActor
    from test_operator_resource_lifecycle import services
    events, loops = [], []
    class Resources:
        def __init__(self, name):
            self.name = name
        def bind_tasks(self, *, create_task):
            self.create_task = create_task
        async def astart(self):
            loops.append(asyncio.get_running_loop())
            self.release = asyncio.Event()
            self.task = self.create_task(self.release.wait())
            events.append(('start', self.name))
        async def aclose(self):
            self.release.set()
            await self.task
            events.append(('close', self.name))
    service = services()
    service.work, service.assignment_epoch, service.assignment = 'same-work', 1, 'same-allocation'
    target = lambda row: row
    shared = SharedActor({'members': ('one', 'two'), 'owner': 'one', 'state_owner': 'one'}, target)
    first = shared.acquire('one', target, service, timeout=None, await_calls=True,
                           lifecycle=None, resources=Resources('one'))
    first.start()
    second = shared.acquire('two', target, service, timeout=None, await_calls=True,
                            lifecycle=None, resources=Resources('two'))
    second.start()
    assert first.owner is second.owner is shared.base.owner is target
    assert len(loops) == 2 and loops[0] is loops[1] is shared.base.loop
    thread = shared.base.thread
    first.close()
    assert thread.is_alive() and events == [('start', 'one'), ('start', 'two')]
    second.close()
    assert not thread.is_alive() and events[-2:] == [('close', 'two'), ('close', 'one')]


async def fetch_batch(rows, *, client):
    from demiflow.execution.worker.row_scope import current_row_scope
    scope = current_row_scope()
    assert len(scope.record_ids) == len(rows) and scope.ordinal >= 0
    return [{'value': (await client.request('GET', row['url'])).text} for row in rows]


def test_public_batch_resource_uses_original_fixed_call_members(tmp_path):
    client = RequestClient('policy')
    with server() as (origin, calls):
        with RunContext.start(tmp_path / 'run', execution=config(origin, 'thread')) as run:
            rows = data.from_items([{'url': origin + '/ok'}] * 2).map_batches(fetch_batch,
                batch_size=2, batch_format='rows', fn_kwargs={'client': client}).take_all(
                    max_rows=4, max_bytes=65536)
            assert rows == [{'value': 'xx'}, {'value': 'xx'}]
            assert run.journal.budget_consumed('requests') == 2
        assert len(calls) == 2 and client._runtime is None
