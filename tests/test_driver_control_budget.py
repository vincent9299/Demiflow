"""Original service lifetime, byte backpressure and independent release room."""
from dataclasses import replace
from threading import Event, Lock
import time

import pytest

from demiflow.execution.contracts.control_memory import json_memory, journal_request_memory
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.scheduler.control_budget import ControlBudget
from test_runtime_v3_journal_wakeup import service_env, event, wait_dispatched, authenticate


def test_competing_completion_cohorts_never_keep_partial_room():
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier
    budget = ControlBudget(capacity_bytes=4096, completion_bytes=2048)
    ready = Barrier(2)
    def reserve(action):
        ready.wait(2)
        return budget.acquire_completions(tuple(
            (('whole-completion', action, str(work)), 1024) for work in range(2)))
    with ThreadPoolExecutor(max_workers=2) as pool:
        attempts = [pool.submit(reserve, action) for action in ('a', 'b')]
        results = [attempt.result(2) for attempt in attempts]
    assert sum(value is not None for value in results) == 1
    holds = next(value for value in results if value is not None)
    assert len(holds) == 2 and budget.usage()['completion'] == 2048
    assert budget.acquire_completions(tuple((hold.key, hold.size) for hold in holds)) == holds
    with pytest.raises(DataflowError, match='FENCED'):
        budget.acquire_completions(((holds[0].key, 512),))
    holds[0].release()
    assert budget.acquire_completions(((('c', '1'), 1024), (('c', '2'), 1024))) is None
    assert budget.usage()['completion'] == 1024
    holds[1].release()
    last = budget.acquire_completions(((('c', '1'), 1024), (('c', '2'), 1024)))
    for hold in last:
        hold.release()
    assert not any(budget.usage().values())


def budget_for(request, *, optional=65536):
    demand = journal_request_memory(request, maximum=64 << 20)
    peak = demand.peak_bytes
    # One ordinary RPC, plus independent room for a completion RPC. Neither
    # lane borrows the optional tail when diagnostics happen to be off.
    budget = ControlBudget(capacity_bytes=2 * peak + optional + 65536 + 8192,
                           completion_bytes=peak + 65536, optional_bytes=optional)
    return budget, demand


def test_original_request_and_unread_reply_share_one_hold_until_real_ack(tmp_path):
    with service_env(tmp_path) as env:
        request = event(env, 1)
        budget, demand = budget_for(request)
        env.service.bind_control_budget(budget)
        assert env.service.submit(request)
        wait_dispatched(env.service)
        assert budget.usage()['control'] == demand.peak_bytes
        assert env.service.submit(request)  # exact transport retransmission
        assert budget.usage()['control'] == demand.peak_bytes
        assert not env.service.submit(event(env, 2))
        reply, = env.service.poll_replies(max_replies=8)
        assert env.run.journal.budget_consumed('requests') == 1
        env.service.acknowledge_reply(reply)
        assert budget.usage()['control'] == 0
        assert env.service.submit(event(env, 2))
        wait_dispatched(env.service)
        second, = env.service.poll_replies(max_replies=8)
        env.service.acknowledge_reply(second)
        assert env.run.journal.budget_consumed('requests') == 2


def test_rejected_program_rpc_replies_without_dispatch_and_keeps_original_hold(tmp_path, monkeypatch):
    with service_env(tmp_path, active_work=False) as env:
        service = env.service
        lease = service._leases['allocation']
        service.register_worker(lease, (), business_enabled=False, program_loading=False)
        first = event(env, 1)
        # The physical loading RPC has the original five fields; work/cut
        # scope fields are added only after a logical work is bound.
        request = replace(first, schema='demiflow.dataflow_event.v3', work_id=None, assignment_epoch=None,
            kind='artifact', payload={'operation_id': first.operation_id,
            'kind': 'begin_staging', 'ref': None, 'owner': 'original-store', 'size_bytes': 32})
        budget, _ = budget_for(request)
        service.bind_control_budget(budget)
        monkeypatch.setattr(service, 'dispatch', lambda request: pytest.fail('denied RPC executed'))
        monkeypatch.setattr(service, '_failure_reply', lambda *args: pytest.fail('driver waited for failure formatting'))
        assert service.submit(request)
        held = budget.usage()['control']
        assert held > 0
        assert service.submit(request)  # Exact redelivery keeps one refusal.
        assert not service._inflight and service._queue.empty()
        assert budget.usage()['control'] == held
        reply, = service.poll_worker_replies(max_replies=8,
            allocation_id=lease.allocation_id, boot_id=lease.boot_id)
        assert reply.reply.operation_id == request.operation_id
        assert reply.reply.status == 'error' and reply.reply.error_code == 'FENCED'
        assert reply.reply.payload is None
        assert service._pending_payloads == {request.operation_id: request}
        assert not service._worker_binding(lease.allocation_id)['program_loading']
        assert env.run.journal.budget_consumed('requests') == 0
        service.acknowledge_reply(reply)
        assert not service._pending_payloads and budget.usage()['control'] == 0


def test_full_ordinary_lane_does_not_take_completion_or_optional_room(tmp_path):
    with service_env(tmp_path) as env:
        request = event(env, 1)
        budget, demand = budget_for(request)
        env.service.bind_control_budget(budget)
        tail = budget.acquire(('diagnostic', 'action-1'), 65536, lane='optional')
        assert env.service.submit(request)
        wait_dispatched(env.service)
        assert not env.service.submit(event(env, 2))
        completion = authenticate(env, replace(event(env, 3), kind='effect', payload={
            'operation_id': event(env, 3).operation_id, 'kind': 'release_unsent',
            'effect_id': 'effect', 'actor_id': 'actor', 'request_digest': '1' * 64}))
        assert journal_request_memory(completion, maximum=64 << 20).completion
        assert env.service.submit(completion)
        wait_dispatched(env.service)
        replies = env.service.poll_replies(max_replies=8)
        assert len(replies) == 2
        assert budget.usage()['completion'] > 0
        for reply in replies:
            env.service.acknowledge_reply(reply)
        assert budget.usage() == {'control': 0, 'completion': 0, 'optional': 65536}
        tail.release()
        assert budget.usage()['optional'] == 0


def test_close_unknown_ack_cannot_refund_live_service_dispatch(tmp_path, monkeypatch):
    with service_env(tmp_path) as env:
        request = event(env, 1)
        budget, demand = budget_for(request)
        env.service.bind_control_budget(budget)
        entered, release = Event(), Event()
        dispatch = env.service.dispatch_reply

        def blocked(value):
            entered.set()
            assert release.wait(4)
            return dispatch(value)

        monkeypatch.setattr(env.service, 'dispatch_reply', blocked)
        try:
            assert env.service.submit(request)
            assert entered.wait(2)
            env.service.close(deadline_ms=1)
            unknown, = env.service.poll_replies(max_replies=8)
            assert unknown.reply.error_code == 'UNKNOWN_EFFECT'
            env.service.acknowledge_reply(unknown)
            assert budget.usage()['control'] == demand.peak_bytes
            assert not env.service.physically_stopped()
        finally:
            release.set()
        deadline = time.monotonic() + 3
        while not env.service.physically_stopped() and time.monotonic() < deadline:
            time.sleep(.01)
        assert env.service.physically_stopped()
        assert budget.usage()['control'] == 0


def test_three_blocked_primary_threads_cannot_starve_real_completion_dispatch(tmp_path, monkeypatch):
    with service_env(tmp_path) as env:
        request = event(env, 1)
        peak = journal_request_memory(request, maximum=64 << 20).peak_bytes
        budget = ControlBudget(capacity_bytes=5 * peak, completion_bytes=peak + 65536)
        env.service.bind_control_budget(budget)
        entered, release, lock = Event(), Event(), Lock()
        waiting = []
        dispatch = env.service.dispatch_reply

        def blocked(value):
            if value.kind == 'reserve':
                with lock:
                    waiting.append(value.operation_id)
                    if len(waiting) == 3:
                        entered.set()
                assert release.wait(4)
            return dispatch(value)

        monkeypatch.setattr(env.service, 'dispatch_reply', blocked)
        try:
            for index in range(3):
                assert env.service.submit(event(env, index))
            assert entered.wait(2)
            completion = authenticate(env, replace(event(env, 4), kind='effect', payload={
                'operation_id': event(env, 4).operation_id, 'kind': 'release_unsent',
                'effect_id': 'effect', 'actor_id': 'actor', 'request_digest': '1' * 64}))
            assert env.service.submit(completion)
            deadline = time.monotonic() + 2
            replies = ()
            while not replies and time.monotonic() < deadline:
                replies = env.service.poll_replies(max_replies=8)
                time.sleep(.005)
            reply, = replies
            assert reply.reply.operation_id == completion.operation_id
            assert not release.is_set()
            env.service.acknowledge_reply(reply)
            assert budget.usage()['completion'] == 0
        finally:
            release.set()
        wait_dispatched(env.service)
        for reply in env.service.poll_replies(max_replies=8):
            env.service.acknowledge_reply(reply)
        assert budget.usage()['control'] == 0


def test_lane_contract_does_not_change_with_optional_activity():
    budget = ControlBudget(capacity_bytes=1000, completion_bytes=200, optional_bytes=100)
    original = dict(budget.capacities)
    first = budget.acquire(('request', 'one'), 700)
    assert budget.acquire(('request', 'two'), 1) is None
    completion = budget.acquire(('release', 'one'), 200, lane='completion')
    optional = budget.acquire(('diagnostic', 'one'), 100, lane='optional')
    assert budget.capacities == original
    assert budget.acquire(('request', 'one'), 700) is first
    with pytest.raises(DataflowError, match='changed'):
        budget.acquire(('request', 'one'), 699)
    with pytest.raises(DataflowError, match='exceeds'):
        budget.acquire(('request', 'large'), 701)
    other = ControlBudget(capacity_bytes=1000, completion_bytes=200)
    with pytest.raises(DataflowError, match='another'):
        other.release(first)
    first.release()
    first.release()
    assert budget.usage() == {'control': 0, 'completion': 200, 'optional': 100}
    completion.release()
    optional.release()


def test_memory_walk_counts_structure_unicode_and_copies_without_user_hooks(tmp_path):
    ascii_size = json_memory({'x': 'a' * 100}, maximum=10000)
    assert ascii_size == json_memory({'x': '\U0001f642' * 100}, maximum=10000)
    # Four bytes per codepoint is conservative for both actual string layouts.
    with pytest.raises(DataflowError, match='resident budget'):
        json_memory({'x': [''] * 100}, maximum=10000)
    class Unknown:
        def items(self):
            pytest.fail('User method must not be called')
    with pytest.raises(DataflowError, match='known JSON'):
        json_memory(Unknown(), maximum=10000)
    with service_env(tmp_path) as env:
        request = event(env, 1)
        demand = journal_request_memory(request, maximum=64 << 20)
        assert demand.workspace_bytes == 4 * json_memory(request.payload, maximum=64 << 20)
        unknown = replace(request, kind='native_request', payload={'operation': 'write'})
        assert journal_request_memory(unknown, maximum=64 << 20) is None


def test_unproven_owner_is_not_falsely_reported_as_zero_cost(tmp_path):
    with service_env(tmp_path) as env:
        request = event(env, 1)
        budget, _ = budget_for(request)
        env.service.bind_control_budget(budget)
        # The original read_action remains functional, but its owner has not
        # yet supplied this slice's pure reply bound: diagnostics must be off.
        unknown = authenticate(env, replace(request, kind='read_action', payload={
            'operation_id': request.payload['operation_id'], 'action_id': env.action.action_id}))
        assert env.service.submit(unknown)
        wait_dispatched(env.service)
        reply, = env.service.poll_replies(max_replies=8)
        assert reply.reply.status == 'ok'
        assert not env.service._control_shapes_known
        env.service.acknowledge_reply(reply)


def test_control_bootstrap_uses_original_carrier_bound_and_same_optional_tail(tmp_path):
    from threading import Lock
    from types import SimpleNamespace
    from demiflow.execution.scheduler.driver_control import bind_run_control
    from demiflow.execution.hosts.configuration import driver_control_raw_window
    from demiflow.execution.pipeline.run_context import RunContext
    with RunContext.start(tmp_path / "run") as run:
        local = SimpleNamespace(provider='local', worker_mode='thread')
        remote = SimpleNamespace(provider='native_remote', worker_mode=None)
        assert driver_control_raw_window(local) == 0
        assert driver_control_raw_window(remote) > 1 << 20
        budget = bind_run_control(run, capacity_bytes=1 << 20, raw_window_bytes=driver_control_raw_window(local))
        original = dict(budget.capacities)
        assert sum(original.values()) == 1 << 20
        tail = budget.acquire(('diagnostic','prior-action'), original['optional'], lane='optional')
        assert bind_run_control(run, capacity_bytes=1 << 20, raw_window_bytes=0) is budget
        assert budget.capacities == original and budget.usage()['optional'] == tail.size
        with pytest.raises(DataflowError, match='RESOURCE_INFEASIBLE'):
            bind_run_control(run, capacity_bytes=1 << 20, raw_window_bytes=driver_control_raw_window(remote))
        assert budget.capacities == original and not tail.released
        tail.release()


def test_reserved_slot_rejection_keeps_original_ingress_owner(tmp_path):
    with service_env(tmp_path) as env:
        from types import SimpleNamespace
        budget, _ = budget_for(event(env, 1))
        env.service.bind_control_budget(budget)
        env.service._bounds = replace(env.service._bounds, max_pending_events=2)
        one, two = event(env, 1), event(env, 2)
        assert env.service.submit(one)
        wait_dispatched(env.service)
        calls = []
        def claim(value, **options):
            calls.append(value)
            pytest.fail('Reserved-slot rejection must not transfer and refund queued input')
        env.service._control_ingress = SimpleNamespace(claim_event=claim, reject_event=lambda value: None)
        assert not env.service.submit(two) and not calls
        reply, = env.service.poll_replies(max_replies=4)
        env.service.acknowledge_reply(reply)
        env.service._control_ingress = None
        assert not any(budget.usage().values())


def test_original_one_mib_carrier_coexists_with_driver_metadata_and_one_rpc(tmp_path):
    from threading import Lock
    from types import SimpleNamespace
    from demiflow.execution.scheduler.driver_control import bind_run_control
    from demiflow.execution.hosts.configuration import driver_control_raw_window
    from demiflow.execution.pipeline.run_context import RunContext
    with RunContext.start(tmp_path / "run") as run:
        policy = SimpleNamespace(provider='local', worker_mode='process')
        raw = driver_control_raw_window(policy)
        budget = bind_run_control(run, capacity_bytes=1 << 20, raw_window_bytes=raw,
            control_retained_bytes=112708 + 132048)
        assert sum(budget.capacities.values()) == 1 << 20
        # Real original metadata and artifact-RPC peaks from the small-budget
        # integration failure. This checks coexistence, not a larger run budget.
        metadata = budget.acquire(('driver', 'metadata'), 112708)
        receive = budget.acquire(('driver', 'raw'), 4096 + 3 * raw, lane='ingress')
        rpc = budget.acquire(('driver', 'rpc'), 133354, lane='ingress')
        assert metadata is not None and receive is not None and rpc is not None
        assert budget.transfer(rpc, lane='control', size=132048)
        reply = budget.acquire(('driver', 'return'), 65536, lane='completion')
        assert reply is not None
        for held in (metadata, receive, rpc, reply):
            held.release()
        assert not any(budget.usage().values())
