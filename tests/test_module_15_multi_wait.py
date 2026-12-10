"""Multi-identity waits preserve sender FIFO and original quota/hold ownership."""
from dataclasses import replace
import pytest
from demiflow.execution.contracts import request_shares as contract
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.journal.request_shares import RequestShareState
from demiflow.execution.scheduler.control_budget import ControlBudget
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from test_runtime_v3_request_shares import binding, returned, Clock

pytestmark = pytest.mark.skipif(not hasattr(contract, 'RequestShareCancel'), reason='requires original M16 v2 contract')


def state():
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    quota = contract.QuotaLimit(1, None)
    return RequestShareState(run_id='run', quota_epoch=1, fence='fence', bounds=bounds, clock=Clock(),
        policies={'request-policy': contract.RequestPolicyDeclaration()},
        resources={name: contract.RequestResourceDeclaration('target', name, limit=quota,
                    origins=('https://' + name + '.example',)) for name in ('a','b')})


def request(state, sender, seq, target, *, wait=None, budget=None):
    command = contract.RequestShareRequest(sender.sender_id, 1, str(seq),
        contract.RequestIdentity('request-policy', None, None, target, None), 1, {},
        wait_id=str(seq if wait is None else wait), schema='demiflow.request_share_request.v2')
    return state.dispatch_authenticated(sender, command, control_budget=budget)


def cancel(state, sender, seq, wait):
    return state.dispatch_authenticated(sender, contract.RequestShareCancel(sender.sender_id, 1, str(seq), str(wait)))


def test_independent_b_succeeds_while_a_keeps_its_original_wait():
    shares = state(); a, b = binding(shares, 'a'), binding(shares, 'b')
    shares.register_sender(a); shares.register_sender(b)
    grant, = request(shares, a, 1, 'a')
    assert isinstance(request(shares, b, 1, 'a'), contract.ShareWait)
    independent, = request(shares, b, 2, 'b')
    assert set(shares._senders[b.sender_id].waits) == {'1'}
    returned(shares, a, 2, grant, idle=1)
    notice, = shares.poll_waiter_wakeups(max_replies=8)
    assert notice[1].wait_id == '1'
    assert len(request(shares, b, 3, 'a', wait=1)) == 1
    assert not shares._senders[b.sender_id].waits
    assert independent in tuple(h.grant for h in shares._senders[b.sender_id].grants.values())


def test_interleaved_waits_cancel_only_one_and_do_not_duplicate_fifo_or_quota():
    shares = state(); a, b = binding(shares, 'a'), binding(shares, 'b')
    shares.register_sender(a); shares.register_sender(b)
    first, = request(shares, a, 1, 'a'); second, = request(shares, a, 2, 'b')
    request(shares, b, 1, 'a'); request(shares, b, 2, 'b'); request(shares, b, 3, 'a')
    assert shares._waiting_count == 3
    for quota in shares._quotas.values():
        assert tuple(quota.waiters) == (b.sender_id,)
    cancel(shares, b, 4, 1)
    assert set(shares._senders[b.sender_id].waits) == {'2','3'}
    returned(shares, a, 3, first, idle=1); returned(shares, a, 4, second, idle=1)
    assert {notice.wait_id for _, notice in shares.poll_waiter_wakeups(max_replies=8)} == {'2','3'}
    assert len(request(shares, b, 5, 'a', wait=3)) == 1
    assert set(shares._senders[b.sender_id].waits) == {'2'}


def test_cancel_before_late_query_cannot_revive_wait_or_affect_grants():
    shares = state(); sender = binding(shares, 'a'); shares.register_sender(sender)
    cancel(shares, sender, 2, 1)
    with pytest.raises(DataflowError, match='Retired or unseen'):
        request(shares, sender, 3, 'a', wait=1)
    assert not shares._senders[sender.sender_id].grants
    grant, = request(shares, sender, 4, 'a')
    cancel(shares, sender, 5, 4)
    assert shares._senders[sender.sender_id].grants[grant.quota_key].concurrency == 1
    with pytest.raises(DataflowError):
        cancel(shares, replace(sender, work_id='old'), 6, 4)


def test_wait_count_and_same_original_control_memory_are_released_on_retirement():
    shares = state(); shares._bounds = replace(shares._bounds, max_pending_events=2)
    budget = ControlBudget(capacity_bytes=1 << 20, completion_bytes=1 << 18)
    a, b = binding(shares, 'a'), binding(shares, 'b')
    shares.register_sender(a); shares.register_sender(b)
    request(shares, a, 1, 'a')
    request(shares, b, 1, 'a', budget=budget); request(shares, b, 2, 'a', budget=budget)
    assert budget.usage()['control'] == shares._waiting_bytes > 0
    with pytest.raises(DataflowError, match='original control window'):
        request(shares, b, 3, 'a', budget=budget)
    shares.fence_sender(b)
    assert budget.usage()['control'] == shares._waiting_bytes == shares._waiting_count == 0
    assert shares._senders[a.sender_id].grants  # No physical exit was inferred.


def test_same_run_actions_share_quota_but_keep_their_original_control_budgets():
    shares=state()
    blocker=binding(shares,'blocker')
    first=replace(binding(shares,'first'),action_id='first-action')
    second=replace(binding(shares,'second'),action_id='second-action')
    for sender in (blocker,first,second):shares.register_sender(sender)
    budgets=[ControlBudget(capacity_bytes=1<<20,completion_bytes=1<<18) for _ in range(2)]
    grant,=request(shares,blocker,1,'a')
    request(shares,first,1,'a',budget=budgets[0])
    request(shares,second,1,'a',budget=budgets[1])
    assert all(b.usage()['control']>0 for b in budgets)
    with pytest.raises(DataflowError,match='control owner'):
        request(shares,first,2,'a',wait=1,budget=budgets[1])
    cancel(shares,first,2,1)
    assert budgets[0].usage()['control']==0 and budgets[1].usage()['control']>0
    returned(shares,blocker,2,grant,idle=1)
    assert len(request(shares,second,2,'a',wait=1,budget=budgets[1]))==1
    assert not any(b.usage()['control'] for b in budgets)


def test_legacy_single_wait_still_uses_valid_original_control_hold_identity():
    shares=state();a,b=binding(shares,'a'),binding(shares,'b')
    shares.register_sender(a);shares.register_sender(b)
    request(shares,a,1,'a')
    budget=ControlBudget(capacity_bytes=1<<20,completion_bytes=1<<18)
    command=contract.RequestShareRequest(b.sender_id,1,'1',
        contract.RequestIdentity('request-policy',None,None,'a',None),1,{})
    assert isinstance(shares.dispatch_authenticated(b,command,control_budget=budget),contract.ShareWait)
    shares.cancel_wait(b)
    assert budget.usage()['control']==0
