"""Run request shares use the same authority across actions and real worker exits."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import replace
from threading import Event
import time

import pytest

from demiflow.execution.action_driver.services import make_driver_services
from demiflow.execution.contracts.dataflow import ArtifactRef, WorkerLease
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.request_shares import (
    QuotaLimit, QuotaRule, RateLimit, RequestBindings, RequestIdentity, RequestPolicyDeclaration,
    RequestResourceDeclaration, RequestSenderBinding, RequestShareRequest, RequestShareReturn, ShareWait,
    decode_request_share_payload, decode_request_share_reply, encode_request_share_payload,
    encode_request_share_reply, request_control_value, request_pool_membership,
)
from demiflow.execution.journal.dataflow_authority import DriverJournalService
from demiflow.execution.journal.request_shares import RequestShareState, lease_request_shares, return_request_shares
from demiflow.execution.pipeline.run_context import RunAction, RunContext
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from demiflow.secrets import Secret
from test_u2_resources_local import context, local_env, plan_payload, reconcile, sleep_argv


class Clock:
    at = 100.0

    def __call__(self):
        return self.at

    def advance(self, seconds):
        self.at += seconds


def authority(*, clock=None, quota_epoch=1, prior_quota_epoch=None, run=None, limit=QuotaLimit(1)):
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    return RequestShareState(run_id=run.ref.run_id if run else 'run',
        fence=run.fence if run else 'fence', quota_epoch=run.attempt if run else quota_epoch,
        prior_quota_epoch=prior_quota_epoch, clock=Clock() if clock is None else clock, bounds=bounds,
        policies={'request-policy': RequestPolicyDeclaration()},
        resources={'target': RequestResourceDeclaration('target', 'service', limit=limit,
                                                       origins=('https://native.example',))})


def binding(state, member, action='action-1', policies=('request-policy',)):
    return RequestSenderBinding(state.run_id, state.quota_epoch, state.fence, action,
                                'sender-' + member, (member, 'boot-' + member), policies, 'work', 1)


def request(state, sender, sequence, *, identity=None, concurrency=1):
    if identity is None:
        identity = RequestIdentity('request-policy', None, None, 'target', None)
    matching = state.keys.matching(identity)
    rate = {key: rule.rate.starts for key, rule in matching.items() if rule.rate is not None}
    return RequestShareRequest(sender.sender_id, state.quota_epoch, str(sequence), identity, concurrency, rate)


def lease(state, sender, sequence, **options):
    command = request(state, sender, sequence, **options)
    return lease_request_shares(state, binding=sender, identity=command.identity,
        desired_concurrency=command.desired_concurrency, desired_rate_shares=command.desired_rate_shares,
        operation_id=command.operation_id)


def returned(state, sender, sequence, grant, *, idle=0, stop=False):
    return return_request_shares(state, binding=sender, grant_id=grant.grant_id, idle_concurrency=idle,
                                 return_rate=stop, operation_id=str(sequence))


def test_canonical_payloads_and_public_secret_references(monkeypatch):
    state = authority(limit=QuotaLimit(1, RateLimit(2, 0.5)))
    sender = binding(state, 'a')
    state.register_sender(sender)
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    command = request(state, sender, 1)
    plain = encode_request_share_payload(command, bounds=bounds)
    assert decode_request_share_payload('request_share_request', plain, bounds=bounds) == command
    grant = state.dispatch_authenticated(sender, command)
    encoded = encode_request_share_reply(grant, bounds=bounds)
    assert decode_request_share_reply(encoded, bounds=bounds) == grant
    assert decode_request_share_reply(encode_request_share_reply(ShareWait('cooldown', 500), bounds=bounds),
                                      bounds=bounds) == ShareWait('cooldown', 500)
    with pytest.raises(DataflowError, match='Unknown or missing'):
        decode_request_share_payload('request_share_request', dict(plain, arbitrary=1), bounds=bounds)
    with pytest.raises(DataflowError, match='operation sequence'):
        decode_request_share_payload('request_share_request', dict(plain, operation_id='01'), bounds=bounds)
    with pytest.raises(DataflowError, match='integer'):
        decode_request_share_payload('request_share_request', dict(plain, desired_concurrency=True), bounds=bounds)
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        decode_request_share_payload('request_share_request', plain, bounds=replace(bounds, max_control_bytes=8))
    with pytest.raises(DataflowError, match='canonical grant set'):
        decode_request_share_reply(encoded * 2, bounds=bounds)
    monkeypatch.setenv('DEMI_TEST_SHARE_SECRET', 'this-is-not-part-of-the-configuration')
    declaration = RequestResourceDeclaration('account', 'credential', credential_ref=Secret('DEMI_TEST_SHARE_SECRET'),
                                             origins=('https://EXAMPLE.test:443',))
    assert request_control_value(declaration)['credential_ref'] == {'secret_env': 'DEMI_TEST_SHARE_SECRET'}
    assert 'this-is-not-part-of-the-configuration' not in str(request_control_value(declaration))
    assert declaration.origins == ('https://example.test:443',)


def test_run_intersection_canonical_aliases_and_joint_grant():
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    three, one = QuotaLimit(3), QuotaLimit(1)
    resources = {
        'account': RequestResourceDeclaration('account', 'shared-account', limit=three),
        'key-alias': RequestResourceDeclaration('account', 'shared-account', limit=three),
        'other-account': RequestResourceDeclaration('account', 'other-account', limit=three),
        'egress': RequestResourceDeclaration('egress', '192.0.2.5', limit=one, egress_identity_kind='ip'),
        'egress-alias': RequestResourceDeclaration('egress', '::ffff:192.0.2.5', limit=one,
                                                  egress_identity_kind='ip', proxy='socks5://example.test:1080'),
        'other-egress': RequestResourceDeclaration('egress', 'other', limit=one, egress_identity_kind='entry'),
        'site-a': RequestResourceDeclaration('target', 'site-a', limit=three, origins=('https://a.example',)),
        'site-b': RequestResourceDeclaration('target', 'site-b', limit=one, origins=('https://b.example',)),
        'instance': RequestResourceDeclaration('replica', 'replica-a', limit=three,
                                               endpoint='https://a.example/v1/generate'),
        'accounts': RequestResourceDeclaration('pool', 'account-pool', limit=three,
                                               members=('account',), member_kind='account'),
        'replicas': RequestResourceDeclaration('pool', 'replica-pool', limit=three,
                                               members=('instance',), member_kind='replica'),
    }
    policies = {
        'p1': RequestPolicyDeclaration(quotas={'combined': QuotaRule({'egress': 'egress', 'target': 'site-a'}, one)},
                                       accounts=('accounts',), egresses=('egress',), services=('replicas',)),
        'p2': RequestPolicyDeclaration(accounts=('key-alias',), egresses=('egress-alias',),
                                       namespace='separate', services=('instance',)),
        'wait': RequestPolicyDeclaration(accounts=('key-alias',), egresses=('egress-alias',)),
        'other': RequestPolicyDeclaration(accounts=('other-account',), egresses=('other-egress',)),
    }
    state = RequestShareState(run_id='run', fence='fence', quota_epoch=1, policies=policies,
                              resources=resources, bounds=bounds)
    a = binding(state, 'a', policies=('p1', 'p2'))
    b = binding(state, 'b', policies=('wait',))
    c = binding(state, 'c', policies=('other',))
    for sender in (a, b, c):
        state.register_sender(sender)
    first = RequestIdentity('p1', 'account', 'egress', 'site-a', 'instance', ('accounts', 'replicas'))
    alias = RequestIdentity('p2', 'key-alias', 'egress-alias', 'site-a', 'instance', ('replicas', 'accounts'))
    a_grants = lease(state, a, 1, identity=first)
    assert len(a_grants) == 7
    assert lease(state, a, 2, identity=alias) == a_grants
    assert set(state.keys.matching(first)) == set(state.keys.matching(alias))
    with pytest.raises(DataflowError, match='applicable pool'):
        state.keys.matching(replace(alias, pools=('replicas',)))
    with pytest.raises(DataflowError, match='must name its declared target'):
        state.keys.matching(replace(first, target='https://a.example'))
    with pytest.raises(DataflowError, match='actual service replica endpoint'):
        state.keys.matching(replace(alias, target='site-b'))
    with pytest.raises(DataflowError, match='exceed the control count'):
        RequestShareState(run_id='run', fence='fence', quota_epoch=1, policies=policies, resources=resources,
                          bounds=replace(bounds, max_nodes=2))
    with pytest.raises(DataflowError, match='alter the exact member'):
        RequestBindings(policies, resources, {})
    assert state.bindings.member_pools == request_pool_membership(resources)
    assert lease(state, b, 1, identity=RequestIdentity('wait', 'key-alias', 'egress-alias', 'site-b',
                                                      None, ('accounts',))) == ShareWait('capacity')
    c_grants = lease(state, c, 1, identity=RequestIdentity('other', 'other-account', 'other-egress', 'site-b', None))
    assert len(c_grants) == 3, 'the denied sender could not hold the independently available site-b share'
    conflicting = dict(resources, **{'key-alias': replace(resources['key-alias'], limit=QuotaLimit(4))})
    with pytest.raises(DataflowError, match='conflicting limits'):
        RequestShareState(run_id='run', fence='fence', quota_epoch=1, policies=policies, resources=conflicting,
                          bounds=bounds)


def test_rate_can_transfer_before_the_original_concurrent_response_finishes():
    clock = Clock()
    state = authority(clock=clock, limit=QuotaLimit(2, RateLimit(1, 2)))
    a, b = binding(state, 'a'), binding(state, 'b', 'action-2')
    state.register_sender(a)
    state.register_sender(b)
    (first,) = lease(state, a, 1)
    assert lease(state, a, 1) == (first,)
    with pytest.raises(DataflowError, match='changed its payload'):
        lease(state, a, 1, concurrency=2)
    assert lease(state, b, 1) == ShareWait('capacity', 2000)
    assert state.next_wakeup(action_id='action-1') == 102.0
    assert state.poll_reclaims(max_replies=1, action_id='action-1') == ()
    clock.advance(2)
    assert state.poll_reclaims(max_replies=1, action_id='action-2') == ()
    ((owner, reclaim),) = state.poll_reclaims(max_replies=1, action_id='action-1')
    assert owner == a and reclaim.dimensions == ('rate',)
    assert reclaim.grant_id == first.grant_id
    assert state.poll_reclaims(max_replies=1, action_id='action-1') == ()
    clock.advance(0.5)
    reported = clock.at
    returned(state, a, 2, first, stop=True)
    returned(state, a, 2, first, stop=True)
    with pytest.raises(DataflowError, match='changed its payload'):
        returned(state, a, 2, first, idle=1)
    assert lease(state, b, 1) == ShareWait('capacity', 2000)
    assert lease(state, b, 2) == ShareWait('cooldown', 2000)
    assert state.next_wakeup(action_id='action-2') == reported + 2
    clock.advance(1.75)
    assert lease(state, b, 3) == ShareWait('cooldown', 250)
    clock.advance(0.25)
    (second,) = lease(state, b, 4)
    assert second.grant_id != first.grant_id and (second.concurrency, second.rate_shares) == (1, 1)
    returned(state, a, 3, first, idle=1)  # Original in-flight response physically closed after B received rate.
    with pytest.raises(DataflowError, match='stale'):
        returned(state, a, 2, first, stop=True)


def test_fenced_sender_retains_capacity_until_original_birth_physically_exits():
    state = authority()
    a, b = binding(state, 'a'), binding(state, 'b', 'action-2')
    state.register_sender(a)
    state.register_sender(b)
    (first,) = lease(state, a, 1)
    state.fence_sender(a)
    state.fence_sender(a)
    with pytest.raises(DataflowError, match='Old work or lost sender'):
        lease(state, a, 2)
    assert lease(state, b, 1) == ShareWait('capacity')
    state.confirm_holder_exit(('a', 'wrong-boot'))
    assert lease(state, b, 2) == ShareWait('capacity')
    state.confirm_holder_exit(a.holder)
    state.fence_sender(a)
    (second,) = lease(state, b, 3)
    assert second.grant_id != first.grant_id
    with pytest.raises(DataflowError, match='no registered original owner'):
        returned(state, a, 2, first, idle=1)


def test_old_work_can_return_exact_grant_but_cannot_acquire():
    state = authority()
    a = binding(state, 'a')
    state.register_sender(a)
    (first,) = lease(state, a, 1)
    current = replace(a, work_id='next-work', assignment_epoch=2)
    state.register_sender(current)
    with pytest.raises(DataflowError, match='Old work or lost sender'):
        lease(state, a, 2)
    with pytest.raises(DataflowError, match='stale or changed'):
        state.register_sender(a)
    with pytest.raises(DataflowError, match='different owner birth'):
        state.register_sender(replace(a, holder=('a', 'wrong-boot')))
    with pytest.raises(DataflowError, match='exceeds the remaining'):
        returned(state, a, 2, first, idle=2)
    with pytest.raises(DataflowError, match='differs from the work that received it'):
        returned(state, current, 2, first, idle=1)
    with pytest.raises(DataflowError, match='differs from the work that received it'):
        returned(state, replace(a, work_id='forged-older-work'), 2, first, idle=1)
    returned(state, a, 2, first, idle=1)
    (second,) = lease(state, current, 3)
    assert second.grant_id != first.grant_id


def test_recovery_needs_prior_exit_and_cools_from_that_proof_once():
    clock = Clock()
    with pytest.raises(DataflowError, match='invalid bounds or epochs'):
        authority(quota_epoch=2)
    state = authority(clock=clock, quota_epoch=3, prior_quota_epoch=2, limit=QuotaLimit(1, RateLimit(1, 2)))
    b = binding(state, 'b')
    state.register_sender(b)
    with pytest.raises(DataflowError, match='lack original exit'):
        lease(state, b, 1)
    with pytest.raises(DataflowError, match='original authority epoch'):
        state.confirm_prior_sender_exit(prior_quota_epoch=1)
    state.confirm_prior_sender_exit(prior_quota_epoch=2)
    assert lease(state, b, 1) == ShareWait('cooldown', 2000)
    clock.advance(1)
    state.confirm_prior_sender_exit(prior_quota_epoch=2)
    assert lease(state, b, 2) == ShareWait('cooldown', 1000)
    clock.advance(1)
    assert len(lease(state, b, 3)) == 1


def worker_lease(sender):
    return WorkerLease(*sender.holder, 'stage', ('partition',), 'local', 'endpoint',
                       ArtifactRef('a' * 64, 0, 'store', 'grant', 'application/json'),
                       int(time.time() * 1000) + 60_000)


def test_original_driver_services_use_one_run_share_owner_across_actions(tmp_path, monkeypatch):
    monkeypatch.setenv('DEMIFLOW_RESOURCE_ROOT', str(tmp_path / 'resources'))
    with RunContext.start(tmp_path / 'run') as run, ExitStack() as cleanup:
        state = run.request_shares = authority(run=run)
        policy, bounds = resolve_runtime_policy({}, run.limits, provider='local')
        a, b = binding(state, 'a'), binding(state, 'b', 'action-2')
        with run.action({'kind': 'test', 'test': 'first'}) as first:
            services = make_driver_services(first, policy=policy, bounds=bounds)
            cleanup.callback(services.journal_service.close, deadline_ms=1000)
            cleanup.callback(services.store.close)
            first_control = services.journal_service
            first_control.register_worker(worker_lease(a), ('node',))
            with pytest.raises(DataflowError, match='no registered original owner'):
                first_control.request_share(a, request(state, a, 1))
            first_control.bind_request_sender(a)
            (first_grant,) = first_control.request_share(a, request(state, a, 1))
            first.complete({'done': True})
        with run.action({'kind': 'test', 'test': 'second'}) as second:
            services = make_driver_services(second, policy=policy, bounds=bounds)
            cleanup.callback(services.journal_service.close, deadline_ms=1000)
            cleanup.callback(services.store.close)
            second_control = services.journal_service
            second_control.register_worker(worker_lease(b), ('node',))
            second_control.bind_request_sender(b)
            with pytest.raises(DataflowError, match='no current action'):
                second_control.request_share(a, request(state, a, 2))
            with pytest.raises(DataflowError, match='does not match its original sender'):
                second_control.request_share(b, replace(request(state, b, 1), sender_id=a.sender_id))
            assert second_control.request_share(b, request(state, b, 1)) == ShareWait('capacity')
            assert second_control.request_share(b, request(state, b, 2)) == ShareWait('capacity')
            first_control.request_share(a, RequestShareReturn(a.sender_id, state.quota_epoch, '2',
                                                               first_grant.grant_id, 1, False))
            (second_grant,) = second_control.request_share(b, request(state, b, 3))
            assert second_grant.grant_id != first_grant.grant_id
            second.complete({'done': True})


def test_real_local_process_retirement_releases_exact_sender_shares(local_env, monkeypatch):
    run, pool, unit, provider, resources, manager = local_env
    state = authority(run=run)
    _, bounds = resolve_runtime_policy({}, run.limits, provider='local')
    action = RunAction(run, 'action-1', {'kind': 'test'})
    a, b = binding(state, 'a'), binding(state, 'b')
    control = DriverJournalService(action, store=None, bounds=bounds, request_shares=state)
    try:
        receipt = manager.apply(context(run, 'start-worker', 0),
                                plan_payload('scope-1', ['a'], sleep_argv(30), cpu=1, mem=1024))
        reconcile(manager, run)
        assert resources.read_allocation('scope-1', 'a')['phase'] == 'RUNNING'
        child = provider._spawned['a']
        assert child.poll() is None and pool.snapshot()['charged']['cpu_millis'] == 1
        for sender in (a, b):
            control.register_worker(worker_lease(sender), ('node',))
            control.bind_request_sender(sender)
        (original,) = control.request_share(a, request(state, a, 1))
        assert control.request_share(b, request(state, b, 1)) == ShareWait('capacity')
        with pytest.raises(DataflowError, match='cleanup is not confirmed'):
            control.retire_worker(worker_lease(a))
        assert control.request_share(b, request(state, b, 2)) == ShareWait('capacity')
        release = {'allocation_id': 'a', 'mode': 'DRAINED', 'engine_receipt_ref': 'cut', 'terminate_deadline_ms': 3000,
                   'reason': 'test_physical_exit'}
        manager.apply(context(run, 'retire-worker', receipt['desired_revision']),
                      {'scope_id': 'scope-1', 'desired_workers': [], 'retirements': [release]})
        reconcile(manager, run)
        assert child.poll() is not None and resources.read_allocation('scope-1', 'a')['cleanup'] == 'CONFIRMED'
        register, require_cleanup = state.register_sender, control._require_confirmed_worker_cleanup
        registration, retirement = Event(), Event()

        def pause_registration(binding):
            registration.set()
            assert retirement.wait(2)
            register(binding)

        def observe_concurrent_retirement(allocation_id, **kwargs):
            proof = require_cleanup(allocation_id, **kwargs)
            # The retirement has confirmed physical exit and is about to
            # contend for the same authority lock as the paused registration.
            assert control._lock.locked()
            retirement.set()
            return proof

        monkeypatch.setattr(state, 'register_sender', pause_registration)
        monkeypatch.setattr(control, '_require_confirmed_worker_cleanup', observe_concurrent_retirement)
        with ThreadPoolExecutor(max_workers=2) as calls:
            late_binding = calls.submit(control.bind_request_sender, a)
            assert registration.wait(2)
            retirement_call = calls.submit(control.retire_worker, worker_lease(a))
            late_binding.result(timeout=3)
            retirement_call.result(timeout=3)
        with pytest.raises(DataflowError, match='no current worker birth'):
            control.request_share(a, request(state, a, 2))
        (after_exit,) = control.request_share(b, request(state, b, 3))
        assert after_exit.grant_id != original.grant_id
    finally:
        control.close(deadline_ms=1000)
