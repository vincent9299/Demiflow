"""Closing admission preserves charged senders and passive sealed routing."""
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.request_shares import (
    QuotaLimit, RateLimit, RequestBindings, RequestPolicyDeclaration, RequestResourceDeclaration,
)
from demiflow.execution.journal.dataflow_authority import DriverJournalService
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.planning.dataflow_policy import execution_limits, resolve_runtime_policy
from test_runtime_v3_request_shares import Clock, authority, binding, lease, returned


def test_close_waits_for_real_exit_even_after_full_idle_return():
    clock = Clock()
    state = authority(clock=clock, limit=QuotaLimit(1, RateLimit(2, 10)))
    sender = binding(state, 'a')
    state.register_sender(sender)
    grant, = lease(state, sender, 1)
    state.begin_close()
    assert state.close() is False
    with pytest.raises(DataflowError, match='closing'):
        state.register_sender(binding(state, 'b'))
    with pytest.raises(DataflowError, match='closing'):
        lease(state, sender, 1)  # Even replay cannot supply a new admission.
    assert state.poll_waiter_wakeups(max_replies=1) == ()
    assert len(state.poll_reclaims(max_replies=1)) == 1
    returned(state, sender, 2, grant, idle=1, stop=True)
    assert state.close() is False  # Idle-share return is not physical exit.
    state.confirm_sender_exit(sender)
    cooling = tuple(state._quotas[grant.quota_key].cooling)
    assert cooling == ((clock.at + 10, 2),)
    assert state.close() is True
    clock.advance(100)
    assert state.close() is True
    assert state.next_wakeup() is None
    assert state.poll_reclaims(max_replies=1) == ()
    assert tuple(state._quotas[grant.quota_key].cooling) == cooling


def test_close_cannot_bypass_unconfirmed_prior_senders():
    clock = Clock()
    state = authority(clock=clock, quota_epoch=2, prior_quota_epoch=1, limit=QuotaLimit(1, RateLimit(2, 10)))
    assert state.close() is False
    clock.advance(1000)
    assert state.close() is False
    state.confirm_prior_sender_exit(prior_quota_epoch=1)
    assert state.close() is True
    assert all(tuple(q.cooling) == ((clock.at + 10, 2),) for q in state._quotas.values())


def test_noquota_projection_uses_original_configuration_and_explicit_empty(tmp_path):
    journal = RunJournal(tmp_path)
    journal.initialize({}, attempts=True)
    journal.claim_execution({'run_id': 'run', 'limits': {}}, 'fence')
    config = ExecutionConfig(request_policies={'p': RequestPolicyDeclaration(), 'q': RequestPolicyDeclaration()},
        request_resources={'target': RequestResourceDeclaration('target', 'site', origins=('https://site.test',))})
    assert config.has_request_quotas is False
    context = SimpleNamespace(journal=journal, fence='fence', attempt=1, execution=config)
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    service = DriverJournalService(SimpleNamespace(context=context, action_id='action'), store=None, bounds=bounds)
    try:
        projected = service.request_bindings(('p',))
        assert set(projected.policies) == {'p'}
        assert projected.resources['target'] == config.request_resources['target']
        assert service._request_shares is None
        assert service.request_bindings(()) == RequestBindings({}, {}, {})
        with pytest.raises(DataflowError, match='sealed run'):
            service.request_bindings(('unknown',))
        for invalid in (['p'], ('p', 'p'), ('q', 'p')):
            with pytest.raises(DataflowError, match='canonical tuple'):
                service.request_bindings(invalid)
        context.execution = None  # Ordinary run has no request configuration.
        assert service.request_bindings(()) == RequestBindings({}, {}, {})
        assert context.execution is None and service._request_shares is None
        with pytest.raises(DataflowError, match='sealed run'):
            service.request_bindings(('p',))
        context.attempt = 2
        with pytest.raises(DataflowError, match='current owner'):
            service.request_bindings(('p',))
        with pytest.raises(DataflowError, match='current owner'):
            service.request_bindings(())
    finally:
        context.attempt = 1
        service.close(deadline_ms=1000)


def _service(tmp_path, *, shares=None):
    import time
    from demiflow.execution.contracts.dataflow import ArtifactRef, WorkerLease
    journal = RunJournal(tmp_path)
    journal.initialize({}, attempts=True)
    journal.claim_execution({'run_id': 'run', 'limits': execution_limits({})}, 'fence')
    context = SimpleNamespace(journal=journal, fence='fence', attempt=1,
                              ref=SimpleNamespace(run_id='run'), execution=ExecutionConfig())
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    service = DriverJournalService(SimpleNamespace(context=context, action_id='action-1'),
                                   store=None, bounds=bounds, request_shares=shares)
    worker = WorkerLease('a', 'boot-a', 'stage', ('p0',), 'host', 'endpoint',
        ArtifactRef('a' * 64, 0, 'local', 'a' * 64, 'application/json'), int(time.time() * 1000) + 60000)
    service.register_worker(worker, ())
    return service, journal


def test_closed_service_accepts_only_original_sender_returns(tmp_path):
    from dataclasses import replace
    from demiflow.execution.contracts.request_shares import RequestShareReturn
    from test_runtime_v3_request_shares import request
    state = authority()
    sender = binding(state, 'a')
    state.register_sender(sender)
    service, journal = _service(tmp_path, shares=state)
    grant, = service.request_share(sender, request(state, sender, 1))
    service.close(deadline_ms=1000)
    command = RequestShareReturn(sender.sender_id, state.quota_epoch, '2', grant.grant_id, 1, False)
    with pytest.raises(DataflowError, match='worker birth'):
        service.request_share(replace(sender, holder=('a', 'wrong-boot')), command)
    with pytest.raises(DataflowError, match='current action'):
        service.request_share(sender, request(state, sender, 2))
    assert service.request_share(sender, command) is None
    assert state.close() is False  # Real sender exit is still required.
    journal.claim_execution({'run_id': 'run', 'limits': execution_limits({})}, 'new-fence')
    with pytest.raises(DataflowError, match='current owner'):
        service.request_share(sender, command)


def test_close_drains_admitted_cleanup_without_replacing_unknown_reply(tmp_path, monkeypatch):
    import threading
    from dataclasses import asdict, replace
    from demiflow.execution.contracts.dataflow import WorkerEvent, PartitionWork
    from demiflow.execution.contracts.dataflow_codec import worker_rpc_id
    import demiflow.execution.journal.dataflow_authority as module
    ready, proceed = threading.Event(), threading.Event()
    take = module.DriverJournalService._take_control_event
    def gated(self, worker_index):
        ready.set()
        assert proceed.wait(3)
        return take(self, worker_index)
    monkeypatch.setattr(module, '_MAX_SERVICE_WORKERS', 1)
    monkeypatch.setattr(module.DriverJournalService, '_take_control_event', gated)
    service, journal = _service(tmp_path)
    assert ready.wait(3)
    original_dispatch, completed = service.dispatch, []
    def observed(event):
        result = original_dispatch(event)
        completed.append((event.operation_id, result))
        return result
    monkeypatch.setattr(service, 'dispatch', observed)
    work = PartitionWork('demiflow.partition_work.v1', 'd' * 64, 'stage', 'p0', (), ())
    service.register_worker(service._leases['a'], (), work=work, assignment_epoch=1)
    payload = dict(operation_id='b' * 64, kind='inspect', owner='owner',
        ref=asdict(service._leases['a'].grant_ref), size_bytes=0, allocation_scope_id=None,
        scope_proposal=None, transfer_operation_id=None, checkpoint_id=None, checkpoint_capture_id=None)
    operation = worker_rpc_id(run_id='run', action_id='action-1', attempt=1, fence='fence',
        allocation_id='a', boot_id='boot-a', work_id=work.work_id, assignment_epoch=1,
        kind='artifact', payload=payload)
    cleanup = WorkerEvent('demiflow.dataflow_event.v4', 'artifact', operation, 'run', 1,
        'fence', 'a', 'boot-a', 0, 'scope', 1, None, payload, work.work_id, 1)
    request = {'operation_id': 'c' * 64, 'amounts': {'requests': 1}}
    request_id = worker_rpc_id(run_id='run', action_id='action-1', attempt=1, fence='fence',
        allocation_id='a', boot_id='boot-a', work_id=work.work_id, assignment_epoch=1,
        kind='reserve', payload=request)
    business = replace(cleanup, kind='reserve', operation_id=request_id, payload=request)
    try:
        assert service.submit(business) and service.submit(cleanup)
        service.close(deadline_ms=0)
        unknown = service.poll_replies(max_replies=8)
        assert {item.reply.error_code for item in unknown} == {'UNKNOWN_EFFECT'}
        assert len(unknown) == 2
        assert not service.submit(cleanup)
        proceed.set()
        for worker in service._workers:
            worker.join(3)
        assert service.physically_stopped()
        assert [operation for operation, _ in completed] == [cleanup.operation_id]
        assert completed[0][1].status == 'ok' and completed[0][1].payload['present'] is False
        assert journal.budget_consumed('requests') == 0
        assert service.poll_replies(max_replies=8) == unknown
        for item in unknown:
            service.acknowledge_reply(item)
        assert service.dispatch_reply(replace(cleanup, boot_id='wrong-boot', payload=payload)).error_code == 'FENCED'
    finally:
        proceed.set()
        service.close(deadline_ms=0)
        for worker in service._workers:
            worker.join(3)
