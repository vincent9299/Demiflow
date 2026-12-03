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
from demiflow.planning.dataflow_policy import resolve_runtime_policy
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
        context.attempt = 2
        with pytest.raises(DataflowError, match='current owner'):
            service.request_bindings(('p',))
    finally:
        context.attempt = 1
        service.close(deadline_ms=1000)
