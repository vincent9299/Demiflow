"""Real service threads/journal; readiness is never a control reply authority."""
from collections import deque
from contextlib import contextmanager
from dataclasses import replace
import hashlib
import select
import socket
import threading
import time
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow import ArtifactRef, WorkerEvent, WorkerLease, PartitionWork
from demiflow.execution.journal.dataflow_authority import DriverJournalService
from demiflow.execution.pipeline.run_context import RunAction, RunContext
from demiflow.planning.dataflow_policy import resolve_runtime_policy


@contextmanager
def service_env(tmp_path, *, bindings=None, active_work=True):
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    with RunContext.start(tmp_path / 'run') as run:
        action = RunAction(run, 'action-1', {'kind': 'test'})
        run.journal.bind_execution_action(run.fence, action.action_id, action.declaration)
        service = DriverJournalService(action, store=None, bounds=replace(bounds, max_pending_events=8))
        if bindings is not None:
            from demiflow.execution.journal.driver_operator_ports import bind_operator_bindings
            bind_operator_bindings(service, bindings)
        digest = hashlib.sha256(b'grant').hexdigest()
        work = PartitionWork('demiflow.partition_work.v1', hashlib.sha256(b'work').hexdigest(), 'stage', 'p0', (), ())
        service.register_worker(WorkerLease('allocation', 'boot', 'stage', ('p0',), 'host',
            'endpoint', ArtifactRef(digest, 0, 'local', digest, 'application/json'),
            int(time.time() * 1000) + 60000), (),
            **(dict(work=work, assignment_epoch=1) if active_work else {}))
        try:
            yield SimpleNamespace(run=run, action=action, service=service, bounds=bounds, work=work)
        finally:
            service.close(deadline_ms=1000)
            run.journal.complete_execution_action(run.fence, action.action_id, {'done': True})


def event(env, index):
    return authenticate(env, WorkerEvent('demiflow.dataflow_event.v4', 'reserve',
        hashlib.sha256(str(index).encode()).hexdigest(), env.run.ref.run_id, env.run.attempt,
        env.run.fence, 'allocation', 'boot', 0, 'scope', env.run.attempt, None,
        {'operation_id': hashlib.sha256(str(index).encode()).hexdigest(), 'amounts': {'requests': 1}},
        work_id=env.work.work_id, assignment_epoch=1))


def authenticate(env, value):
    from demiflow.execution.contracts.dataflow_codec import worker_rpc_id
    from demiflow.execution.contracts.dataflow import thaw_json
    return replace(value, payload=thaw_json(value.payload), operation_id=worker_rpc_id(
        run_id=value.run_id, action_id=env.action.action_id, attempt=value.attempt, fence=value.fence,
        allocation_id=value.allocation_id, boot_id=value.boot_id, work_id=value.work_id,
        assignment_epoch=value.assignment_epoch, kind=value.kind, payload=thaw_json(value.payload)))


def waitable(service):
    value = getattr(service, 'reply_waitable', lambda: None)()
    assert value is not None, 'completed journal replies must wake the driver selector'
    return value


def wait_dispatched(service):
    with service._queue.all_tasks_done:
        assert service._queue.all_tasks_done.wait_for(
            lambda: service._queue.unfinished_tasks == 0, timeout=2)


def test_real_journal_completion_wakes_after_an_empty_poll(tmp_path):
    with service_env(tmp_path) as env:
        service = env.service
        descriptor = waitable(service)
        assert service.poll_replies(max_replies=8) == ()
        assert not select.select([descriptor], [], [], 0)[0]
        request = event(env, 1)
        assert service.submit(request)
        assert select.select([descriptor], [], [], 2)[0] == [descriptor]
        replies = service.poll_replies(max_replies=8)
        assert len(replies) == 1 and replies[0].reply.operation_id == request.operation_id
        assert replies[0].reply.status == 'ok'
        assert env.run.journal.budget_consumed('requests') == 1
        assert select.select([descriptor], [], [], 0)[0] == [descriptor]
        service.acknowledge_reply(replies[0])
        assert not select.select([descriptor], [], [], 0)[0]


def test_partial_drain_retains_readiness_without_duplicate_results(tmp_path):
    with service_env(tmp_path) as env:
        service = env.service
        descriptor = waitable(service)
        requests = [event(env, index) for index in range(3)]
        for request in requests:
            assert service.submit(request)
        wait_dispatched(service)
        seen = []
        for remaining in (2, 1, 0):
            assert select.select([descriptor], [], [], 0)[0] == [descriptor]
            replies = service.poll_replies(max_replies=1)
            assert len(replies) == 1 and replies[0].reply.status == 'ok'
            seen.append(replies[0].reply.operation_id)
            service.acknowledge_reply(replies[0])
            assert bool(select.select([descriptor], [], [], 0)[0]) == bool(remaining)
        assert set(seen) == {request.operation_id for request in requests} and len(set(seen)) == 3
        assert service.poll_replies(max_replies=8) == ()
        assert env.run.journal.budget_consumed('requests') == 3


def test_driver_waits_on_original_journal_completion_while_rpc_is_inflight(tmp_path, monkeypatch):
    from demiflow.execution.action_driver.dataflow import DataflowExecution

    with service_env(tmp_path) as env:
        service = env.service
        entered, release = threading.Event(), threading.Event()
        dispatch = service.dispatch

        def gated_dispatch(request):
            entered.set()
            assert release.wait(2)
            return dispatch(request)

        monkeypatch.setattr(service, 'dispatch', gated_dispatch)
        assert not service.has_pending_replies()
        request = event(env, 1)
        assert service.submit(request) and entered.wait(2)
        assert service.has_pending_replies()
        assert not select.select([waitable(service)], [], [], 0)[0]
        driver = DataflowExecution.__new__(DataflowExecution)
        driver._services = SimpleNamespace(journal_service=service)

        def unrelated_mailbox(**kwargs):
            pytest.fail('original journal completion cannot wake this worker mailbox')

        driver._endpoints = {'worker': SimpleNamespace(wait_control=unrelated_mailbox)}
        driver._wait_endpoint_index = 0
        timer = threading.Timer(.02, release.set)
        timer.start()
        try:
            driver._wait_for_control(1)
            assert select.select([waitable(service)], [], [], 0)[0]
            replies = service.poll_replies(max_replies=8)
            assert len(replies) == 1 and replies[0].reply.operation_id == request.operation_id
            assert service.has_pending_replies()  # Waiting never acknowledges.
            service.acknowledge_reply(replies[0])
            assert not service.has_pending_replies()
        finally:
            release.set()
            timer.join(2)


def test_failed_socket_send_keeps_the_sibling_reply_until_its_original_delivery(tmp_path):
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.contracts.dataflow_codec import decode_wire
    from demiflow.execution.hosts.endpoints import DataflowLocalConnector, LocalHostEndpoint
    from demiflow.execution.hosts.worker_bootstrap import recv_message

    with service_env(tmp_path) as env:
        service = env.service
        lease = service._leases['allocation']
        other = replace(lease, allocation_id='other-allocation', boot_id='other-boot')
        service.register_worker(other, (), work=env.work, assignment_epoch=1)
        first = event(env, 1)
        second = authenticate(env, replace(event(env, 2), allocation_id=other.allocation_id, boot_id=other.boot_id,
                         payload={'operation_id': hashlib.sha256(b'2').hexdigest(), 'amounts': {'requests': 1}}))
        for request in (first, second):
            assert service.submit(request)
            wait_dispatched(service)

        driver = DataflowExecution.__new__(DataflowExecution)
        driver._services = SimpleNamespace(journal_service=service)
        driver._bounds = env.bounds
        driver._control_residency = None
        driver._polled_events = deque()
        driver._completed_save = None
        driver._control_poll_rotation = 0
        driver._update_checkpoint_wait_clock = lambda: None
        driver._endpoints = {}
        connector = DataflowLocalConnector()
        bad_send, bad_recv = socket.socketpair()
        good_send, good_recv = socket.socketpair()
        with bad_send, bad_recv, good_send, good_recv:
            bad_recv.close()
            good_recv.settimeout(1)
            for owner, channel in ((lease, bad_send), (other, good_send)):
                endpoint = LocalHostEndpoint.__new__(LocalHostEndpoint)
                endpoint._connector = connector
                endpoint._services = SimpleNamespace(bounds=env.bounds, policy=SimpleNamespace(control_timeout_ms=1000))
                endpoint._control_residency = None
                endpoint._transport_deadline = None
                endpoint._allocation_id, endpoint._boot_id = owner.allocation_id, owner.boot_id
                endpoint.poll = lambda **_: ()
                driver._endpoints[owner.allocation_id] = endpoint
                connector.driver_socks[owner.allocation_id] = channel
                connector._bounds_by_allocation[owner.allocation_id] = env.bounds

            with pytest.raises(OSError):
                driver._poll_control(time.monotonic() + 1)
            assert set(service._pending_payloads) == {first.operation_id, second.operation_id}
            assert [item.reply.operation_id for item in service.poll_replies(max_replies=8)] == [
                first.operation_id, second.operation_id]

            _, delivered = driver._poll_control(time.monotonic() + 1, draining=True)
            assert [item.reply.operation_id for item in delivered] == [second.operation_id]
            frame = recv_message(good_recv)
            assert decode_wire(frame['wire'].encode(), type_name='ControlReply',
                               bounds=env.bounds).operation_id == second.operation_id
            assert set(service._pending_payloads) == {first.operation_id}
            assert service.poll_replies(max_replies=8)[0].reply.operation_id == first.operation_id


def test_append_racing_last_drain_rearms_the_same_waitable(tmp_path, monkeypatch):
    with service_env(tmp_path) as env:
        service = env.service
        descriptor = waitable(service)
        assert service.submit(event(env, 1))
        wait_dispatched(service)
        draining, release, dispatched = threading.Event(), threading.Event(), threading.Event()
        actual_drain, actual_dispatch = service._drain_reply_waitable_locked, service.dispatch

        def gated_drain():
            draining.set()
            assert release.wait(2)
            actual_drain()

        def observed_dispatch(request):
            answer = actual_dispatch(request)
            dispatched.set()
            return answer

        monkeypatch.setattr(service, '_drain_reply_waitable_locked', gated_drain)
        monkeypatch.setattr(service, 'dispatch', observed_dispatch)
        # The second request is admitted before the consumer takes the lock.
        allow_dispatch = threading.Event()
        prepared = threading.Event()
        def gated_dispatch(request):
            # Authentication shares the authority lock with ACK. Complete it
            # before the drain takes that lock, then race the reply append.
            answer = actual_dispatch(request)
            prepared.set()
            assert allow_dispatch.wait(2)
            dispatched.set()
            return answer
        monkeypatch.setattr(service, 'dispatch', gated_dispatch)
        assert service.submit(event(env, 2))
        assert prepared.wait(2)
        consumed = []
        def consume():
            consumed.extend(service.poll_replies(max_replies=1))
            service.acknowledge_reply(consumed[0])
        reader = threading.Thread(target=consume)
        reader.start()
        try:
            assert draining.wait(2)
            allow_dispatch.set()
            assert dispatched.wait(2)  # Append is now contending with the final drain lock.
            release.set()
            reader.join(2)
            assert not reader.is_alive() and len(consumed) == 1
            wait_dispatched(service)
            assert select.select([descriptor], [], [], 0)[0] == [descriptor]
            monkeypatch.setattr(service, '_drain_reply_waitable_locked', actual_drain)
            second = service.poll_replies(max_replies=1)
            assert second[0].reply.operation_id == event(env, 2).operation_id
            service.acknowledge_reply(second[0])
            assert not select.select([descriptor], [], [], 0)[0]
        finally:
            allow_dispatch.set()
            release.set()
            reader.join(2)


def test_closed_service_discards_late_result_and_closes_only_its_pair(tmp_path, monkeypatch):
    with service_env(tmp_path) as env:
        service = env.service
        sockets = (waitable(service), service._reply_writer)
        finished, release = threading.Event(), threading.Event()
        original = service.dispatch

        def delayed(request):
            reply = original(request)
            finished.set()
            assert release.wait(2)
            return reply

        monkeypatch.setattr(service, 'dispatch', delayed)
        request = event(env, 1)
        assert service.submit(request)
        try:
            assert finished.wait(2)
            service.close(deadline_ms=0)
            assert service.reply_waitable() is None
            assert all(sock.fileno() == -1 for sock in sockets)
            assert not service.physically_stopped()
            replies = service.poll_replies(max_replies=8)
            assert len(replies) == 1 and replies[0].reply.error_code == 'UNKNOWN_EFFECT'
            assert replies[0].reply.operation_id == request.operation_id
            service.acknowledge_reply(replies[0])
            release.set()
            for worker in service._workers:
                worker.join(2)
            assert service.physically_stopped()
            assert service.poll_replies(max_replies=8) == ()
            assert env.run.journal.budget_consumed('requests') == 1
        finally:
            release.set()
            for worker in service._workers:
                worker.join(2)


def test_native_close_failure_still_closes_both_notification_descriptors(tmp_path):
    from demiflow.execution.contracts.driver_operators import DriverOperatorBindings
    def fail(deadline):
        raise ValueError('owned native close failure')
    bindings = DriverOperatorBindings(handle=lambda *args: pytest.fail('close cannot dispatch business'),
        close=fail, physically_stopped=lambda: False, retained_bytes=4096)
    with service_env(tmp_path, bindings=bindings) as env:
        service = env.service
        sockets = (waitable(service), service._reply_writer)
        with pytest.raises(ValueError, match='owned native close failure'):
            service.close(deadline_ms=1000)
        assert all(sock.fileno() == -1 for sock in sockets)
        assert service.reply_waitable() is None
        assert not service.physically_stopped()
        service.close(deadline_ms=0)


@pytest.mark.parametrize('where', ['configure_socket', 'start_second_thread'])
def test_partial_initialization_releases_owned_descriptors_and_threads(tmp_path, monkeypatch, where):
    import demiflow.execution.journal.dataflow_authority as authority
    pairs, threads = [], []
    original_pair, original_start = socket.socketpair, threading.Thread.start

    class FailedSetup:
        def __init__(self, sock):
            self.sock = sock
        def setblocking(self, flag):
            raise OSError('owned socket setup failure')
        def close(self):
            self.sock.close()

    def capture_pair():
        pair = original_pair()
        pairs.append(pair)
        return (pair[0], FailedSetup(pair[1])) if where == 'configure_socket' else pair

    def start(thread):
        threads.append(thread)
        if len(threads) == 2:
            raise RuntimeError('owned thread startup failure')
        return original_start(thread)

    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    with RunContext.start(tmp_path / 'run') as run:
        action = RunAction(run, 'action-1', {'kind': 'test'})
        with monkeypatch.context() as patch:
            patch.setattr(authority.socket, 'socketpair', capture_pair)
            if where == 'start_second_thread':
                patch.setattr(threading.Thread, 'start', start)
            with pytest.raises((OSError, RuntimeError), match='owned .* failure'):
                DriverJournalService(action, store=None, bounds=bounds)
        assert len(pairs) == 1 and all(sock.fileno() == -1 for sock in pairs[0])
        assert all(not thread.is_alive() for thread in threads)


@pytest.mark.parametrize('provider,worker_mode', [('local', 'process'), ('local', 'thread'), ('ray_core', 'process')])
def test_original_pump_waits_through_public_reply_and_endpoint_owners(tmp_path, monkeypatch, provider, worker_mode):
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    import demiflow.execution.action_driver.dataflow as runtime
    with service_env(tmp_path) as env:
        peer, sender = socket.socketpair()
        try:
            # Isolate control-loop wiring; real Dataset/native tests cover the business path.
            endpoint = SimpleNamespace(_sock=peer if worker_mode == 'process' else None,
                                       poll=lambda **kwargs: (), deliver_reply=lambda reply: None)
            driver = object.__new__(DataflowExecution)
            driver._closed, driver._started = False, True
            driver._terminal = driver._storage_pause_round = None
            driver._control_residency = None
            driver._operator_checkpoint = None
            driver._chunk_domains = {}
            driver._deliver_request_share_notices = driver._deliver_execution_share_notices = lambda n: None
            driver._confirmed_readonly = False
            driver._waiting_for_fit = False  # Same initial state as the production pump.
            driver._cancelled, driver._publication_future, driver._checkpoint_deadline = False, None, None
            driver._cut = driver._capture_round = driver._restore_image = None
            driver._awaiting_capture_image = driver._awaiting_release_image = None
            driver._check_stop = driver._renew_workers = driver._advance_cut = lambda: None
            driver._retire_confirmed_whole_completions = lambda: None
            driver._retry_source_windows = driver._dispatch_pending_whole = lambda: None
            driver._checkpoint_progress = lambda: 0
            from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
            policy, _ = resolve_runtime_policy({}, {}, provider=provider)
            driver._physical = SimpleNamespace(policy=policy)
            driver._checkpoint = object.__new__(DataflowCheckpointCoordinator)
            driver._checkpoint._physical = driver._physical
            driver._checkpoint._lock = threading.Lock()
            driver._checkpoint._pending = None
            driver._checkpoint_pending_work_count = lambda: 0
            driver._checkpoint_at = time.monotonic()
            driver._bounds = env.bounds
            driver._services = SimpleNamespace(journal_service=env.service)
            driver._endpoints = {'allocation': endpoint}
            driver._polled_events = deque()
            driver._completed_save = None
            driver._control_poll_rotation = driver._wait_endpoint_index = 0
            driver._update_checkpoint_wait_clock = lambda: None
            driver._policy = SimpleNamespace(provider=provider)
            driver._state, driver._confirmed_rows = 'running', 0
            observed = []
            endpoint.wait_control = lambda *, deadline_ms: observed.append(("endpoint", (), deadline_ms))

            def ready(readers, writers, errors, timeout):
                observed.append(('select', tuple(readers), timeout))
                return [], [], []

            monkeypatch.setattr(select, 'select', ready)
            monkeypatch.setattr(runtime.time, 'sleep', lambda timeout: observed.append(('sleep', (), timeout)))
            driver.pump(deadline_ms=2)
            assert observed[0] == ('select', (waitable(env.service),), 0)
            assert len(observed) == 2 and observed[1][:2] == ('endpoint', ())
            assert 0 < observed[1][2] <= 2  # Only the remaining original deadline.
        finally:
            peer.close()
            sender.close()



@pytest.mark.parametrize('failed', [False, True])
def test_completed_saver_wakes_original_driver_without_a_worker_event(failed):
    from concurrent.futures import Future
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    driver = DataflowExecution.__new__(DataflowExecution)
    driver._services = SimpleNamespace(journal_service=SimpleNamespace())
    future = Future()
    original_slot = dict(future=future, thread=None)
    driver._publication_future, driver._completed_save = None, original_slot
    def unrelated_mailbox(**kwargs):
        pytest.fail('A local saver completion cannot wake this worker mailbox')
    driver._endpoints = {'worker': SimpleNamespace(wait_control=unrelated_mailbox)}
    driver._wait_endpoint_index = 0
    error = RuntimeError('original saver failure')
    result = object()
    def finish():
        if failed:
            future.set_exception(error)
        else:
            future.set_result(result)
    timer = threading.Timer(.02, finish)
    timer.start()
    try:
        driver._wait_for_control(1)
        assert future.done() and driver._completed_save is original_slot
        # Waiting only wakes the owner; it does not consume success or failure.
        if failed:
            assert future.exception() is error
        else:
            assert future.result() is result
    finally:
        timer.join(2)
