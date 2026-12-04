"""Actual aliases, FIFO service coexistence and indivisible retained demand."""
from collections import deque
from threading import Lock
from types import SimpleNamespace
import sys

import pytest

from demiflow.execution.action_driver.control_residency import DriverControlResidency, _RETAINED_FIELDS
from demiflow.execution.contracts.control_memory import owned_control_memory, journal_request_memory
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.scheduler.driver_control import bind_run_control
from test_runtime_v3_journal_wakeup import event, service_env, wait_dispatched


def test_retained_aliases_are_one_allocation_but_distinct_equal_copies_are_not():
    text = 'x' * 20000
    alias = {'left': text, 'right': text}
    distinct = {'left': text, 'right': text.encode().decode()}
    assert distinct['left'] is not distinct['right']
    same = owned_control_memory(alias, maximum=1 << 20, unique=True)
    copied = owned_control_memory(distinct, maximum=1 << 20, unique=True)
    assert copied - same >= sys.getsizeof(text)
    # Copy admission still reserves independent future allocations.
    assert owned_control_memory(alias, maximum=1 << 20) == owned_control_memory(distinct, maximum=1 << 20)


def test_retained_empty_dict_keeps_real_table_capacity_and_rejects_business_size_hook():
    values = {str(index): None for index in range(1000)}
    for key in tuple(values):
        del values[key]
    assert not values and sys.getsizeof(values) > sys.getsizeof({})
    assert owned_control_memory(values, maximum=1 << 20, unique=True) >= sys.getsizeof(values)
    class Unknown:
        def __sizeof__(self):
            pytest.fail('Unknown business __sizeof__ must not execute')
    with pytest.raises(DataflowError, match='closed resident shape'):
        owned_control_memory({'unknown': Unknown()}, maximum=1 << 20, unique=True)
    with pytest.raises(DataflowError, match='resident room'):
        owned_control_memory(values, maximum=sys.getsizeof(values) - 1, unique=True)


def owner_with_history(env, length):
    run = SimpleNamespace(_object_resource_lock=Lock(), _driver_control_budget=None)
    budget = bind_run_control(run, capacity_bytes=1 << 20, raw_window_bytes=65536)
    execution = SimpleNamespace(_action=env.action, _polled_events=deque(),
        **{field: {} for field in _RETAINED_FIELDS})
    execution._works['original'] = 'x' * length
    owner = DriverControlResidency(execution, budget)
    env.service.bind_control_budget(budget)
    env.service._control_ingress = owner
    return owner, budget


def test_future_received_rpc_does_not_take_current_fifo_handler_or_unacked_reply_room(tmp_path):
    with service_env(tmp_path) as env:
        owner, budget = owner_with_history(env, 180000)
        one, two = event(env, 1), event(env, 2)
        try:
            assert owner.admit_event(one) and owner.admit_event(two)
            first, second = owner._events[id(one)], owner._events[id(two)]
            assert first.lane == second.lane == 'ingress'
            assert env.service.submit(one)
            wait_dispatched(env.service)
            assert first.lane == 'control' and second.lane == 'ingress'
            assert not env.service.submit(two)
            reply, = env.service.poll_replies(max_replies=8)
            assert reply.reply.operation_id == one.operation_id
            assert not first.released and not second.released
            assert env.run.journal.budget_consumed('requests') == 1
            env.service.acknowledge_reply(reply)
            assert first.released and env.service.submit(two)
            wait_dispatched(env.service)
            reply, = env.service.poll_replies(max_replies=8)
            assert reply.reply.operation_id == two.operation_id
            assert env.run.journal.budget_consumed('requests') == 2
            env.service.acknowledge_reply(reply)
            assert second.released
        finally:
            env.service._control_ingress = None
            owner.close()
        assert not any(budget.usage().values())


def test_no_release_can_fit_current_state_and_rpc_refuses_before_dispatch(tmp_path):
    with service_env(tmp_path) as env:
        owner, budget = owner_with_history(env, 240000)
        value = event(env, 1)
        demand = journal_request_memory(value, maximum=budget.capacity_bytes, shared_failures=True)
        assert demand.peak_bytes < budget.capacities['control']
        assert owner._retained.size + demand.peak_bytes > budget.capacities['control']
        try:
            assert owner.admit_event(value)
            original = owner._events[id(value)]
            assert not env.service._pending_payloads
            with pytest.raises(DataflowError, match='consumer and retained owners require'):
                env.service.submit(value)
            assert not original.released and original.lane == 'ingress'
            assert not env.service._pending_payloads
            assert env.run.journal.budget_consumed('requests') == 0
        finally:
            env.service._control_ingress = None
            owner.close()
        assert not any(budget.usage().values())


def test_completed_retained_walk_drops_identity_workspace_without_cycle_gc():
    import subprocess
    code = '''
import gc, tracemalloc
from demiflow.execution.contracts.control_memory import owned_control_memory
values = [str(index) * 20 for index in range(2000)]
owned_control_memory(values, maximum=1 << 20, unique=True)  # Load the closed platform types first.
gc.disable()
tracemalloc.start()
for _ in range(12):
    owned_control_memory(values, maximum=1 << 20, unique=True)
current, peak = tracemalloc.get_traced_memory()
assert peak > 100000, (current, peak)
assert current < 32000, (current, peak)
'''
    result = subprocess.run([sys.executable, '-B', '-c', code], capture_output=True, text=True, timeout=10)
    assert result.returncode == 0, result.stdout + result.stderr


def test_deferred_receive_returns_only_exited_handler_peak_and_readmits_before_retry(tmp_path):
    from dataclasses import replace
    from demiflow.execution.contracts.control_memory import owned_control_memory
    with service_env(tmp_path) as env:
        owner, budget = owner_with_history(env, 0)
        value = replace(event(env, 1), kind='progress', payload={'rows': list(range(64))})
        try:
            assert owner.admit_event(value) and owner.prepare_event(value)
            original = owner._events[id(value)]
            peak = original.size
            owner.execution._polled_events.append(value)
            owner.defer_event(value)
            assert owner._events[id(value)] is original and not original.released
            assert owner._received_values[id(original)] is value
            assert 0 < original.size < peak
            assert original.size == owned_control_memory(value, maximum=budget.capacity_bytes, unique=True)
            blocker = budget.acquire(('held', 'handler'), budget.capacities['control'] - budget.usage()['control'])
            assert not owner.prepare_event(value)
            assert not original.released and owner.execution._polled_events[0] is value
            blocker.release()
            assert owner.prepare_event(value) and original.size == peak
            owner.execution._polled_events.popleft()
            owner.finish_event(value)
            assert original.released
        finally:
            owner.close()
        assert not any(budget.usage().values())
