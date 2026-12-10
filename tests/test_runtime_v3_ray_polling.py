"""Mailbox ownership under delayed external Ray transport (unit carrier only)."""
from collections import deque
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.hosts import ray_endpoints as hosts
from demiflow.execution.contracts.dataflow_errors import DataflowError


class Ref:
    def __init__(self, value=None, ready=False, error=None):
        self.value, self.ready, self.error = value, ready, error


@pytest.fixture
def endpoint(monkeypatch):
    calls, waits = [], []
    ref = Ref()
    class ActorError(Exception):
        pass
    def remote(limit):
        calls.append(limit)
        return ref
    actor = NS(pull_events=NS(remote=remote), handle=NS(remote=lambda command, **options: Ref({'receipt':{}}, True)))
    def wait(refs, timeout):
        waits.append(timeout)
        return [r for r in refs if r.ready], [r for r in refs if not r.ready]
    def get(ref, timeout=None):
        assert ref.ready, 'driver blocked in get instead of checking readiness'
        if ref.error:
            raise ref.error
        return ref.value
    monkeypatch.setattr(hosts, 'ray', NS(wait=wait, get=get), raising=False)
    monkeypatch.setattr(hosts, 'RayActorError', ActorError, raising=False)
    monkeypatch.setattr(hosts, 'GetTimeoutError', TimeoutError, raising=False)
    ep = hosts.RayHostEndpoint.__new__(hosts.RayHostEndpoint)
    ep._pending_pull, ep._pull_limit, ep._pull_started = None, 0, 0.0
    ep._pending_work_send = ep._pending_control_bytes = ep._pending_k3_command = None
    ep._control_residency = ep._frame_admission = None
    ep._cleanup_completed = ep._receive_buffers_retired = ep._stopping = False
    ep._stop_pending = ep._transport_deadline = None
    ep._capture_confirmations = {}
    ep._checkpoint_captures = {}
    ep._transport_endpoint = None
    ep._events, ep._allocation_id = deque(), 'owned'
    ep._services = NS(bounds=NS(max_pending_events=4), policy=NS(control_timeout_ms=1000),
                      journal_service=NS(poll_worker_replies=lambda **options: (),
                                         control_account_bound=lambda: False))
    ep._boot_id = 'boot'
    ep._connector = NS(_actor=lambda allocation: actor)
    ep._k3_envelope = lambda kind, payload: {'kind':kind, 'payload':payload}
    ep._accept_final_observations = lambda result: None
    # This unit carrier uses scalar tokens; authenticated WorkerEvent and
    # checkpoint identity are exercised by the original endpoint contract tests.
    ep._check_event_identity = lambda event: None
    ep._consume_host_confirmation = lambda event: False
    ep._early_event = ep._events.append
    return NS(endpoint=ep, ref=ref, actor=actor, calls=calls, waits=waits,
              error=ActorError, get=get, wait=wait)


def test_empty_pending_polls_keep_one_read_without_blocking_get(endpoint):
    ep = endpoint.endpoint
    for _ in range(20):
        assert ep.poll(max_events=4, deadline_ms=100) == ()
    assert endpoint.calls == [4]
    assert endpoint.waits == [0.0] * 20
    endpoint.ref.value, endpoint.ref.ready = ('first', 'second'), True
    assert ep.poll(max_events=4, deadline_ms=100) == ('first', 'second')
    assert ep._pending_pull is None and endpoint.calls == [4]


def test_work_dispatch_does_not_block_the_original_ray_event_pump(endpoint):
    ep = endpoint.endpoint
    work_send = type(endpoint.ref)(None)
    sent = []

    def receive(command):
        sent.append(command)
        return work_send

    endpoint.actor.receive = NS(remote=receive)
    command = {'kind': 'assign_work'}
    ep._send_business_frames(((command, b''),), batch=True)
    ep._send_business_frames(((command, b''),), batch=True)
    assert sent == [command]
    assert ep.poll(max_events=4, deadline_ms=100) == ()
    endpoint.ref.value, endpoint.ref.ready = ('other worker event',), True
    assert ep.poll(max_events=4, deadline_ms=100) == ('other worker event',)
    assert ep._pending_work_send[0] is work_send
    work_send.ready = True
    assert ep.poll(max_events=4, deadline_ms=100) == ('other worker event',)
    assert ep._pending_work_send is None


def test_smaller_pull_window_keeps_already_owned_remainder_in_order(endpoint):
    ep = endpoint.endpoint
    assert ep.poll(max_events=4, deadline_ms=100) == ()
    endpoint.ref.value, endpoint.ref.ready = (1, 2, 3, 4), True
    for expected in (1, 2, 3, 4):
        assert ep.poll(max_events=1, deadline_ms=100) == (expected,)
    assert endpoint.calls == [4] and not ep._events


def test_control_completion_consumes_existing_read_without_second_mailbox_owner(endpoint, monkeypatch):
    ep = endpoint.endpoint
    assert ep.poll(max_events=4, deadline_ms=100) == ()
    def wait(refs, timeout):
        if endpoint.ref in refs and timeout > 0:
            endpoint.ref.value, endpoint.ref.ready = ('final-progress',), True
        return endpoint.wait(refs, timeout)
    monkeypatch.setattr(hosts.ray, 'wait', wait)
    assert ep._send_k3('Drain', {}) == {}
    assert ep._cleanup_completed and ep._pending_pull is None
    assert tuple(ep._events) == ('final-progress',) and endpoint.calls == [4]


def test_original_read_deadline_is_not_extended_by_repeated_polls(endpoint, monkeypatch):
    ep = endpoint.endpoint
    assert ep.poll(max_events=4, deadline_ms=100) == ()
    monkeypatch.setattr(hosts.time, 'monotonic', lambda: ep._pull_started + 1.01)
    with pytest.raises(DataflowError, match='UNKNOWN_EFFECT'):
        ep.poll(max_events=4, deadline_ms=100)
    assert endpoint.calls == [4]


@pytest.mark.parametrize('where', ['submit', 'receive'])
def test_actor_loss_never_retries_or_claims_an_empty_mailbox(endpoint, where):
    ep = endpoint.endpoint
    def fail(limit):
        raise endpoint.error('actual carrier loss')
    if where == 'submit':
        endpoint.actor.pull_events.remote = fail
    else:
        endpoint.ref.ready, endpoint.ref.error = True, endpoint.error('actual carrier loss')
    with pytest.raises(DataflowError, match='UNKNOWN_EFFECT'):
        ep.poll(max_events=4, deadline_ms=100)
    assert len(endpoint.calls) <= 1


def test_oversized_mailbox_reply_is_rejected_before_retention(endpoint):
    endpoint.ref.ready, endpoint.ref.value = True, tuple(range(5))
    with pytest.raises(DataflowError, match='requested event credit'):
        endpoint.endpoint.poll(max_events=4, deadline_ms=100)
    assert not endpoint.endpoint._events


def test_transport_refuses_before_remote_submission_when_original_receive_room_is_full(endpoint, tmp_path):
    import time
    from test_control_release_progress import owner_for
    from test_runtime_v3_journal_wakeup import service_env
    with service_env(tmp_path) as env:
        owner,budget=owner_for(env)
        endpoint.endpoint._control_residency=owner
        calls=[]
        method=NS(remote=lambda *args,**kwargs:calls.append((args,kwargs)))
        blocker=budget.acquire(('held','raw'),budget.capacities['ingress'],lane='ingress')
        try:
            with pytest.raises(DataflowError,match='original receive room'):
                endpoint.endpoint._transport_response(method,deadline=time.monotonic()+1)
            assert calls==[] and budget.usage()['ingress']==blocker.size
        finally:
            blocker.release();owner.close()
        assert not any(budget.usage().values())


def test_transport_get_uses_bounded_original_response_and_retires_only_scalar_copy(endpoint, tmp_path, monkeypatch):
    import time
    from demiflow.execution.hosts.dataflow_worker_host import HostedDataflowWorker
    from test_control_release_progress import owner_for
    from test_runtime_v3_journal_wakeup import service_env
    with service_env(tmp_path) as env:
        owner,budget=owner_for(env)
        ep=endpoint.endpoint
        ep._control_residency=owner
        calls=[]
        host=HostedDataflowWorker.__new__(HostedDataflowWorker)
        host._runtime=NS(receive=lambda command:calls.append(command))
        def remote(command,**kwargs):
            assert kwargs=={'encoded':True} and budget.usage()['ingress']>3*(1<<20)
            return Ref(host.receive(command,**kwargs),True)
        endpoint.actor.receive=NS(remote=remote)
        def get(ref,timeout):
            assert owner._raw and type(ref.value) is bytes
            return endpoint.get(ref)
        monkeypatch.setattr(hosts.ray,'get',get)
        before=budget.usage()
        assert ep._transport_rpc({'kind':'bind_transport'},deadline=time.monotonic()+1) is None
        assert calls==[{'kind':'bind_transport'}] and budget.usage()==before
        owner.close()


def test_transport_failure_preserves_original_unknown_outcome_without_retry(endpoint, tmp_path, monkeypatch):
    import time
    from demiflow.execution.hosts.dataflow_worker_host import HostedDataflowWorker
    from test_control_release_progress import owner_for
    from test_runtime_v3_journal_wakeup import service_env
    with service_env(tmp_path) as env:
        owner,budget=owner_for(env)
        ep=endpoint.endpoint
        ep._control_residency=owner
        calls=[]
        host=HostedDataflowWorker.__new__(HostedDataflowWorker)
        def fail(command):
            calls.append(command)
            raise DataflowError('UNKNOWN_EFFECT','Original operation has an unresolved physical outcome')
        host._runtime=NS(receive=fail)
        endpoint.actor.receive=NS(remote=lambda command,**kwargs:Ref(host.receive(command,**kwargs),True))
        monkeypatch.setattr(hosts.ray,'get',lambda ref,timeout:endpoint.get(ref))
        with pytest.raises(DataflowError,match='UNKNOWN_EFFECT.*unresolved physical outcome'):
            ep._transport_rpc({'kind':'retire_transport_peer'},deadline=time.monotonic()+1)
        assert len(calls)==1 and not owner._frames and not owner._raw
        owner.close()
        assert not any(budget.usage().values())


def test_transport_unknown_get_keeps_its_actual_raw_owner_until_original_cleanup(endpoint, tmp_path, monkeypatch):
    import time
    from test_control_release_progress import owner_for
    from test_runtime_v3_journal_wakeup import service_env
    with service_env(tmp_path) as env:
        owner,budget=owner_for(env)
        endpoint.endpoint._control_residency=owner
        calls=[]
        method=NS(remote=lambda **kwargs:calls.append(kwargs) or Ref())
        def get(ref,timeout):
            raise TimeoutError('original Ray response still unresolved')
        monkeypatch.setattr(hosts.ray,'get',get)
        with pytest.raises(DataflowError,match='UNKNOWN_EFFECT'):
            endpoint.endpoint._transport_response(method,deadline=time.monotonic()+1)
        assert calls==[{'encoded':True}] and len(owner._raw)==1
        held=next(iter(owner._raw.values()))
        assert not held.released and owner._received_values[id(held)] is not None
        owner.close()
        assert held.released and not any(budget.usage().values())
