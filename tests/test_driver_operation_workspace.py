"""Serial driver work coexists with publication and actual control consumers."""
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.scheduler.control_budget import ControlBudget
from demiflow.execution.scheduler.dataflow_publication_budget import PublicationReservation, PHASE_SCHEMA
from demiflow.execution.scheduler.driver_control import bind_run_control
from test_runtime_v3_journal_wakeup import service_env, event, wait_dispatched
from test_shared_control_failure_workspace import completion, wait_until


@pytest.mark.parametrize('lane', ['operation', 'failure'])
def test_serial_workspace_wakes_on_actual_release_and_does_not_lose_early_release(lane, monkeypatch):
    budget = ControlBudget(capacity_bytes=4096, completion_bytes=512,
                           operation_bytes=1024, failure_bytes=1024)
    held = budget.acquire(('original', 1), 256, lane=lane)
    entered = Event()
    original_wait = budget._changed.wait
    def wait(timeout):
        entered.set()
        return original_wait(timeout)
    monkeypatch.setattr(budget._changed, 'wait', wait)
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(budget.wait_for_workspace, lane, timeout=2.)
        assert entered.wait(1)
        # Releasing some other lane cannot grant this original workspace.
        other = budget.acquire(('other', 1), 64)
        other.release()
        assert not future.done() and budget.acquire(('next', 1), 256, lane=lane) is None
        held.release()
        assert future.result(.5)
    # A release before the waiter enters its condition must not cost a sleep.
    monkeypatch.setattr(budget._changed, 'wait', lambda _: pytest.fail('lost an already released workspace'))
    assert budget.wait_for_workspace(lane)
    assert not any(budget.usage().values())


def test_driver_operation_cannot_borrow_publication_or_worker_residency():
    bounds = SimpleNamespace(max_control_bytes=8, max_resident_bytes=128)
    graph = SimpleNamespace(nodes=(
        SimpleNamespace(kind='transform', occurrence_id='map', kernel=SimpleNamespace(
            configuration={'driver_workspace_bytes': 32})),
        SimpleNamespace(kind='terminal', occurrence_id='output', kernel=SimpleNamespace(
            configuration={'publication_workspace': {'schema': PHASE_SCHEMA, 'resident_bytes': 48}})),
    ))
    stages = (SimpleNamespace(stage_id='compute', occurrences=('map',)),
              SimpleNamespace(stage_id='publish', occurrences=('output',)))
    grant = PublicationReservation(graph, stages, bounds)
    assert grant.operation_bytes == 32 and grant.base == 40 and grant.maximum == 88
    assert grant.reserved(('compute',)) == 40
    assert grant.reserved(('compute', 'publish')) == 88
    with pytest.raises(DataflowError, match='physically resident'):
        grant.admit(('compute', 'publish'), 41, 128, publishing=True)
    grant.admit(('compute', 'publish'), 40, 128, publishing=True)
    graph.nodes[0].kernel.configuration['driver_workspace_bytes'] = True
    with pytest.raises(DataflowError, match='sealed bytes'):
        PublicationReservation(graph, stages, bounds)


def test_operation_is_deducted_before_control_lanes_and_rebind_waits_for_owner(tmp_path):
    with service_env(tmp_path) as env:
        original = bind_run_control(env.run, capacity_bytes=2 << 20, raw_window_bytes=0)
        lanes = dict(original.capacities)
        budget = bind_run_control(env.run, capacity_bytes=66 << 20, raw_window_bytes=0,
                                  operation_bytes=64 << 20)
        assert budget is original
        assert {key: value for key, value in budget.capacities.items() if key != 'operation'} == lanes
        hold = budget.acquire(('original', 1), 64 << 20, lane='operation')
        assert budget.acquire(('original', 2), 1, lane='operation') is None
        assert budget.acquire(('original', 1), 64 << 20, lane='operation') is None
        with pytest.raises(DataflowError, match='actually retired'):
            bind_run_control(env.run, capacity_bytes=2 << 20, raw_window_bytes=0)
        with pytest.raises(DataflowError, match='independent reply'):
            bind_run_control(env.run, capacity_bytes=64 << 20, raw_window_bytes=0,
                             operation_bytes=64 << 20)
        hold.release()
        assert bind_run_control(env.run, capacity_bytes=2 << 20, raw_window_bytes=0) is original
        assert dict(original.capacities) == lanes


def test_real_service_serializes_operations_without_blocking_completion(tmp_path, monkeypatch):
    with service_env(tmp_path) as env:
        service = env.service
        budget = bind_run_control(env.run, capacity_bytes=4 << 20, raw_window_bytes=0,
                                  operation_bytes=1 << 20)
        service.bind_control_budget(budget)
        entered, second_attempt, second_entered, finish = Event(), Event(), Event(), Event()
        first, second = event(env, 1), event(env, 2)
        original = service.reserve
        waiting = Event()
        original_wait = budget.wait_for_workspace
        def wait_for_workspace(lane):
            waiting.set()
            return original_wait(lane)
        monkeypatch.setattr(budget, 'wait_for_workspace', wait_for_workspace)
        def reserve(operation_id, *args, **kwargs):
            if operation_id == second.payload['operation_id']:
                second_attempt.set()
            with service.driver_operation_workspace(512 << 10) as capacity:
                assert capacity == 512 << 10
                if operation_id == first.payload['operation_id']:
                    entered.set()
                    assert finish.wait(3)
                else:
                    second_entered.set()
                return original(operation_id, *args, **kwargs)
        monkeypatch.setattr(service, 'reserve', reserve)
        with pytest.raises(DataflowError, match='original dispatch'):
            with service.driver_operation_workspace(1):
                pytest.fail('unbound caller acquired operation memory')
        try:
            assert service.submit(first) and entered.wait(1)
            assert service.submit(second) and second_attempt.wait(1)
            assert waiting.wait(1)
            done = completion(env, 3)
            assert service.submit(done)
            wait_until(lambda: bool(service.poll_replies(max_replies=8)))
            reply, = service.poll_replies(max_replies=8)
            assert reply.reply.operation_id == done.operation_id and reply.reply.status == 'ok'
            assert not second_entered.is_set() and budget.usage()['operation'] == 512 << 10
            service.acknowledge_reply(reply)
        finally:
            finish.set()
        wait_dispatched(service)
        assert second_entered.is_set() and budget.usage()['operation'] == 0
        replies = service.poll_replies(max_replies=8)
        assert len(replies) == 2 and all(item.reply.status == 'ok' for item in replies)
        for item in replies:
            service.acknowledge_reply(item)
        assert not any(budget.usage().values())


def test_close_keeps_operation_bytes_until_actual_body_returns(tmp_path, monkeypatch):
    with service_env(tmp_path) as env:
        service = env.service
        budget = bind_run_control(env.run, capacity_bytes=4 << 20, raw_window_bytes=0,
                                  operation_bytes=1 << 20)
        service.bind_control_budget(budget)
        entered, finish = Event(), Event()
        def reserve(*args, **kwargs):
            with service.driver_operation_workspace(512 << 10):
                entered.set()
                assert finish.wait(3)
        monkeypatch.setattr(service, 'reserve', reserve)
        try:
            assert service.submit(event(env, 1)) and entered.wait(1)
            service.close(deadline_ms=0)
            assert not service.physically_stopped() and budget.usage()['operation'] == 512 << 10
        finally:
            finish.set()
        for worker in service._workers:
            worker.join(2)
            assert not worker.is_alive()
        assert service.physically_stopped() and budget.usage()['operation'] == 0
