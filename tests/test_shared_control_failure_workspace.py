"""Actual journal concurrency, slow transport ACK and original K3 pumping."""
from collections import deque
from dataclasses import replace
from threading import Event
from types import SimpleNamespace
import time

from demiflow.execution.contracts.control_memory import FAILURE_REPLY_BYTES, journal_request_memory
from demiflow.execution.contracts.dataflow_failures import restore_failure
from demiflow.execution.hosts.endpoints import LocalHostEndpoint
from demiflow.execution.scheduler.control_budget import ControlBudget
from test_runtime_v3_journal_wakeup import event, service_env, wait_dispatched


def shared_budget():
    return ControlBudget(capacity_bytes=32 << 20, completion_bytes=FAILURE_REPLY_BYTES + (1 << 20),
                         optional_bytes=65536, failure_bytes=FAILURE_REPLY_BYTES)


def wait_until(predicate):
    deadline = time.monotonic() + 3
    while not predicate():
        assert time.monotonic() < deadline
        time.sleep(.005)


def completion(env, index):
    from demiflow.execution.contracts.dataflow import EffectCommand
    request = event(env, index)
    # Establish the original unsent effect; the tested return performs the
    # actual reserved -> unsent transition through the bounded service queue.
    env.service.effect(EffectCommand(event(env, index + 1000).operation_id, 'reserve',
                                    'effect', 'actor', '1' * 64, None, {}), lease=None)
    return replace(request, kind='effect', payload={
        'operation_id': request.operation_id, 'kind': 'release_unsent',
        'effect_id': 'effect', 'actor_id': 'actor', 'request_digest': '1' * 64})


def test_original_shared_failure_waits_for_ack_and_completion_still_progresses(tmp_path, monkeypatch):
    with service_env(tmp_path) as env:
        budget = shared_budget()
        env.service.bind_control_budget(budget)
        first, second = event(env, 1), event(env, 2)
        entered = Event()
        calls = []
        def fail(operation_id, *args, **kwargs):
            calls.append(operation_id)
            if operation_id == second.operation_id:
                entered.set()
            raise ValueError('original failure ' + operation_id)
        monkeypatch.setattr(env.service, 'reserve', fail)
        assert env.service.submit(first)
        wait_until(lambda: len(env.service.poll_replies(max_replies=8)) == 1)
        original, = env.service.poll_replies(max_replies=8)
        size = budget.usage()['failure']
        assert 0 < size < FAILURE_REPLY_BYTES
        assert env.service.submit(second) and entered.wait(1)
        time.sleep(.05)
        assert env.service.poll_replies(max_replies=8) == (original,)
        assert budget.usage()['failure'] == size
        demand = journal_request_memory(first, maximum=budget.capacity_bytes, shared_failures=True)
        assert budget.usage()['control'] == 2 * demand.peak_bytes
        done = completion(env, 3)
        assert env.service.submit(done)
        wait_until(lambda: len(env.service.poll_replies(max_replies=8)) == 2)
        returned = next(item for item in env.service.poll_replies(max_replies=8)
                        if item.reply.operation_id == done.operation_id)
        assert returned.reply.status == 'ok'
        env.service.acknowledge_reply(returned)
        assert budget.usage()['completion'] == 0
        env.service.acknowledge_reply(original)
        wait_dispatched(env.service)
        final, = env.service.poll_replies(max_replies=8)
        for reply in (original.reply, final.reply):
            error = restore_failure(dict(reply.payload))
            assert type(error) is ValueError
            assert str(error) == 'original failure ' + reply.operation_id
        assert calls == [first.operation_id, second.operation_id]
        assert budget.usage()['failure'] > 0
        env.service.acknowledge_reply(final)
        assert not any(budget.usage().values())


def test_close_releases_waiting_failure_only_after_original_thread_exit(tmp_path, monkeypatch):
    with service_env(tmp_path) as env:
        budget = shared_budget()
        env.service.bind_control_budget(budget)
        entered = Event()
        def fail(operation_id, *args, **kwargs):
            entered.set()
            raise OSError(5, 'bounded original error')
        monkeypatch.setattr(env.service, 'reserve', fail)
        assert env.service.submit(event(env, 1))
        wait_until(lambda: len(env.service.poll_replies(max_replies=8)) == 1)
        entered.clear()
        assert env.service.submit(event(env, 2)) and entered.wait(1)
        env.service.close(deadline_ms=0)
        for returned in env.service.poll_replies(max_replies=8):
            env.service.acknowledge_reply(returned)
        wait_until(env.service.physically_stopped)
        assert not any(budget.usage().values())


def test_k3_early_requests_use_original_queue_without_blocking_the_driver(tmp_path, monkeypatch):
    with service_env(tmp_path) as env:
        budget = shared_budget()
        env.service.bind_control_budget(budget)
        endpoint = LocalHostEndpoint.__new__(LocalHostEndpoint)
        endpoint._events = deque()
        endpoint._services = SimpleNamespace(journal_service=env.service, bounds=env.service._bounds)
        endpoint._allocation_id, endpoint._boot_id = 'allocation', 'boot'
        endpoint._check_event_identity = lambda value: None
        delivered = []
        endpoint.deliver_reply = delivered.append
        entered, release = Event(), Event()
        reserve = env.service.reserve
        def blocked(*args, **kwargs):
            entered.set()
            assert release.wait(3)
            return reserve(*args, **kwargs)
        monkeypatch.setattr(env.service, 'reserve', blocked)
        request = event(env, 1)
        started = time.monotonic()
        try:
            endpoint._early_event(request)
            assert time.monotonic() - started < .1
            assert entered.wait(1) and not delivered
            endpoint._early_event(completion(env, 2))
            wait_until(lambda: bool(env.service.poll_replies(max_replies=8)))
            endpoint.deliver_pending_journal_replies()
            assert len(delivered) == 1 and delivered[0].operation_id != request.operation_id
        finally:
            release.set()
        wait_dispatched(env.service)
        endpoint.deliver_pending_journal_replies()
        assert len(delivered) == 2 and delivered[1].operation_id == request.operation_id
        assert not any(budget.usage().values())


def test_existing_endpoint_queue_retries_full_control_lane_without_losing_return(tmp_path):
    with service_env(tmp_path) as env:
        budget = shared_budget()
        env.service.bind_control_budget(budget)
        blocked = budget.acquire(('original', 'occupied'), budget.capacities['control'])
        endpoint = LocalHostEndpoint.__new__(LocalHostEndpoint)
        endpoint._events = deque()
        endpoint._services = SimpleNamespace(journal_service=env.service, bounds=env.service._bounds)
        endpoint._allocation_id, endpoint._boot_id = 'allocation', 'boot'
        endpoint._check_event_identity = lambda value: None
        delivered = []
        endpoint.deliver_reply = delivered.append
        first = event(env, 1)
        endpoint._early_event(first)
        assert tuple(endpoint._events) == (first,)
        done = completion(env, 2)
        endpoint._early_event(done)
        wait_until(lambda: bool(env.service.poll_replies(max_replies=8)))
        endpoint.deliver_pending_journal_replies()
        assert tuple(endpoint._events) == (first,)
        assert delivered[0].operation_id == done.operation_id
        blocked.release()
        endpoint.deliver_pending_journal_replies()
        wait_dispatched(env.service)
        endpoint.deliver_pending_journal_replies()
        assert not endpoint._events and delivered[1].operation_id == first.operation_id
        assert not any(budget.usage().values())
