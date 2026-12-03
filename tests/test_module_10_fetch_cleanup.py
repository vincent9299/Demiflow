"""Unknown HTTP cleanup retains original owners and cannot refund active routes."""
import asyncio
from types import SimpleNamespace

import pytest

from demiflow.collect.fetch_declaration import FetchDeclaration
from demiflow.collect.raw_contract import FetchPolicy
from demiflow.execution.operator_bindings.dataflow_fetch import FetchCall


@pytest.mark.asyncio
async def test_fetch_unknown_transport_keeps_route_and_pool_until_real_exit():
    value = FetchCall(FetchDeclaration('request', 'result', FetchPolicy(), 1))
    calls = []
    finish, entered = asyncio.Event(), asyncio.Event()
    class Transport:
        attempts = 0
        async def aclose(self):
            self.attempts += 1
            if self.attempts == 1:
                raise RuntimeError('transport exit unknown')
            entered.set()
            await finish.wait()
            calls.append('transport')
    class Control:
        async def detach(self): calls.append('route')
    class Pool:
        async def aclose(self): calls.append('pool')
    transfer, control, pool = Transport(), Control(), Pool()
    value.transfer, value.route, value.io = transfer, SimpleNamespace(control=control), pool
    value._route_attached = True
    with pytest.raises(RuntimeError, match='unknown'):
        await value.aclose()
    assert value.transfer is transfer and value.route.control is control and value.io is pool
    assert calls == []
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    with pytest.raises(DataflowError, match='closing'):
        await value({'request': None})
    first = asyncio.create_task(value.aclose())
    await entered.wait()
    first.cancel()
    await asyncio.sleep(0)
    first.cancel()
    await asyncio.sleep(0)
    assert not first.done() and not calls
    second = asyncio.create_task(value.aclose())
    finish.set()
    with pytest.raises(asyncio.CancelledError):
        await first
    await second
    assert calls == ['transport', 'route', 'pool'] and transfer.attempts == 2
    assert value.transfer is value.route is value.io is None


@pytest.mark.asyncio
async def test_connection_manager_close_repeated_cancel_does_not_abandon_actual_clients():
    from demiflow.collect.connection_manager import ConnectionManager
    value = ConnectionManager()
    entered, finish = asyncio.Event(), asyncio.Event()
    class Client:
        calls = 0
        async def aclose(self):
            self.calls += 1
            entered.set()
            await finish.wait()
    client = Client()
    value.clients['original'] = dict(client=client, capacity=1, lock=asyncio.Lock())
    value.reserved = 1
    first = asyncio.create_task(value.aclose())
    await entered.wait()
    first.cancel()
    await asyncio.sleep(0)
    first.cancel()
    await asyncio.sleep(0)
    assert not first.done() and value.reserved == 1 and value.clients
    second = asyncio.create_task(value.aclose())
    finish.set()
    with pytest.raises(asyncio.CancelledError):
        await first
    await second
    assert value.reserved == 0 and not value.clients and client.calls == 1


@pytest.mark.asyncio
async def test_search_session_closes_all_owners_and_keeps_failed_worker_for_retry():
    from demiflow.collect.native_search.runtime import NativeSearchSession
    value = object.__new__(NativeSearchSession)
    value.inflight, value.active_calls, value._session_close_task = {}, set(), None
    entered, finish = asyncio.Event(), asyncio.Event()
    calls = []
    class Worker:
        attempts = 0
        async def close(self):
            self.attempts += 1
            if self.attempts == 1:
                raise RuntimeError('descendant exit unknown')
            entered.set()
            await finish.wait()
            calls.append('worker')
    class Other:
        async def close(self): calls.append('other')
    class Proxy:
        async def aclose(self): calls.append('proxy')
    worker = Worker()
    value.workers, value.proxy_pool = [worker, Other()], Proxy()
    with pytest.raises(ExceptionGroup, match='Search session cleanup'):
        await value.aclose()
    assert calls == ['other', 'proxy'] and value.workers[0] is worker
    first = asyncio.create_task(value.aclose())
    await entered.wait()
    first.cancel()
    await asyncio.sleep(0)
    first.cancel()
    await asyncio.sleep(0)
    assert not first.done() and 'worker' not in calls
    second = asyncio.create_task(value.aclose())
    finish.set()
    with pytest.raises(asyncio.CancelledError):
        await first
    await second
    assert calls == ['other', 'proxy', 'other', 'worker', 'proxy'] and worker.attempts == 2


@pytest.mark.asyncio
async def test_search_close_keeps_original_callers_self_exit_exclusion():
    from demiflow.collect.native_search.runtime import NativeSearchSession
    value = object.__new__(NativeSearchSession)
    value.inflight, value.active_calls = {}, {asyncio.current_task()}
    value._session_close_task, value.workers = None, []
    closed = []
    class Proxy:
        async def aclose(self): closed.append(True)
    value.proxy_pool = Proxy()
    async with asyncio.timeout(1):
        await value.aclose()
    assert closed == [True] and value.closed
