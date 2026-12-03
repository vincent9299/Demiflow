"""Local request contexts admit only immediate sends and keep original deadlines."""
import asyncio
from types import SimpleNamespace

import pytest

from demiflow.services.request_limits import RequestGate
from demiflow.services.adaptive_requests import AdaptiveRequestGate


@pytest.mark.asyncio
@pytest.mark.parametrize('adaptive', [False, True])
async def test_reserve_is_an_immediate_context_without_a_delayed_ticket(adaptive):
    gate = AdaptiveRequestGate({'initial_concurrency': 1, 'max_concurrency': 1}) if adaptive else RequestGate(1)
    async with gate.reserve() as ticket:
        assert ticket is None
        assert gate.active == gate.admitted == 1
    assert gate.active == 0
    async with gate.enter():
        deadline = asyncio.get_running_loop().time() + .01
        with pytest.raises(TimeoutError):
            async with gate.reserve(deadline=deadline):
                pytest.fail('full gate admitted another request')
        assert gate.active == 1 and gate.admitted == 2
    assert gate.active == 0


@pytest.mark.asyncio
async def test_waiting_and_cancellation_do_not_spend_next_paced_request():
    gate = RequestGate(1, interval_s=.08)
    async with gate.enter():
        pass
    next_start = gate.next_start
    async def enter():
        async with gate.enter():
            pytest.fail('cancelled waiter reached HTTP')
    waiter = asyncio.create_task(enter())
    await asyncio.sleep(.01)
    waiter.cancel()
    await asyncio.gather(waiter, return_exceptions=True)
    assert gate.active == 0 and gate.admitted == 1 and gate.next_start == next_start
    gate.begin_action()
    assert gate.next_start == next_start


@pytest.mark.asyncio
async def test_search_waits_for_both_local_windows_before_spending_either():
    from demiflow.collect.search_routes import _RouteGate
    global_gate = RequestGate(1)
    owner = SimpleNamespace(http_gate=global_gate, check_admission=lambda: None,
                            check_route=lambda route: None)
    route = {'interval_s': .01, 'next_ready': 0}
    routed = _RouteGate(owner, route)
    started, release = asyncio.Event(), asyncio.Event()
    async def request():
        async with routed.enter():
            started.set()
            await release.wait()
    async with global_gate.enter():
        task = asyncio.create_task(request())
        await asyncio.sleep(.03)
        assert not started.is_set() and routed.gate.admitted == 0
        assert global_gate.admitted == 1
    await asyncio.wait_for(started.wait(), 1)
    assert routed.gate.active == global_gate.active == 1
    assert routed.gate.admitted == 1 and global_gate.admitted == 2
    assert route['next_ready'] == routed.gate.next_start
    release.set()
    await task
    assert routed.gate.active == global_gate.active == 0
