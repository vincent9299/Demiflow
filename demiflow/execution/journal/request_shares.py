"""Run authority for transient request shares. The durable effect ledger is separate."""

from collections import OrderedDict, deque
from collections.abc import Mapping
from dataclasses import dataclass, field
import math
import threading
import time

from demiflow.execution.contracts.dataflow import Bounds
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError, identifier, identity
from demiflow.execution.contracts.request_quota_keys import RequestQuotaKeys
from demiflow.execution.contracts.request_shares import (
    QuotaGrant, QuotaLimit, RequestBindings, RequestResourceDeclaration, RequestSenderBinding,
    RequestShareReclaim, RequestShareRequest, RequestShareReturn, RequestShareWakeup, ShareWait,
    check_request_bindings_bounds, encode_request_share_payload, encode_request_share_reply,
    request_operation_sequence, request_pool_membership,
)


@dataclass
class _Sender:
    binding: RequestSenderBinding
    active: bool = True
    last_sequence: int = 0
    last_digest: str | None = None
    last_reply: object = None
    waits: OrderedDict = field(default_factory=OrderedDict)
    grants: dict = field(default_factory=dict)


@dataclass
class _Wait:
    identity: object
    keys: frozenset
    operation_id: str
    wait_id: str | None
    size: int
    hold: object = None
    budget: object = None
    wake_pending: bool = False
    wake_sent: bool = False


@dataclass
class _Held:
    grant: QuotaGrant
    binding: RequestSenderBinding
    concurrency: int
    rate: int
    may_yield_at: float | None
    reclaim: set[str] = field(default_factory=set)
    pending: set[str] = field(default_factory=set)

    @property
    def available(self):
        return not self.reclaim and (
            self.grant.concurrency is None or self.concurrency > 0
        ) and (self.grant.rate_shares is None or self.rate > 0)


@dataclass
class _Quota:
    limit: QuotaLimit
    holders: dict[str, _Held] = field(default_factory=dict)
    waiters: OrderedDict = field(default_factory=OrderedDict)
    cooling: deque = field(default_factory=deque)


def _fenced(message):
    return DataflowError('FENCED', message)


class RequestShareState:
    """One owner per run attempt, initialized once by the bound run lifecycle."""

    def __init__(self, *, run_id, quota_epoch, fence, policies, resources, bounds, prior_quota_epoch=None,
                 clock=time.monotonic):
        try:
            identifier(run_id)
            identifier(fence)
        except RecoveryContractError:
            raise DataflowError('INVALID_CONTRACT', 'Request quota authority requires a bounded run identity') from None
        if (type(quota_epoch) is not int or not 1 <= quota_epoch < 2**63 or type(bounds) is not Bounds
                or (quota_epoch > 1 and prior_quota_epoch is None)
                or (prior_quota_epoch is not None and
                    (type(prior_quota_epoch) is not int or not 1 <= prior_quota_epoch < quota_epoch))):
            raise DataflowError('INVALID_CONTRACT', 'Request quota authority has invalid bounds or epochs')
        if (not isinstance(policies, Mapping) or not isinstance(resources, Mapping)
                or any(type(item) is not RequestResourceDeclaration for item in resources.values())):
            raise DataflowError('INVALID_CONTRACT', 'Request quota authority requires typed declarations')
        if len(policies) + len(resources) > bounds.max_nodes:
            raise DataflowError('BUDGET_EXCEEDED', 'Run request declarations exceed the control count')
        bindings = RequestBindings(policies, resources, request_pool_membership(resources))
        check_request_bindings_bounds(bindings, bounds)
        self.bindings = bindings
        self.keys = RequestQuotaKeys(run_id, bindings)
        self.run_id, self.quota_epoch, self.fence = run_id, quota_epoch, fence
        self._quotas = {key: _Quota(limit) for key, limit in self.keys.limits.items()}
        self._senders = {}
        self._next_grant = 1
        self._bounds = bounds
        self._clock = clock
        self._prior_quota_epoch = prior_quota_epoch
        self._recovering = prior_quota_epoch is not None
        self._closing = False
        self._closed = False
        self._lock = threading.Lock()
        self._waiting_bytes = 0
        self._waiting_count = 0

    def begin_close(self):
        """Stop new admission while original senders still own their shares."""
        with self._lock:
            if self._closing:
                return
            self._closing = True
            for sender in self._senders.values():
                self._clear_waiting(sender)
                for key, held in sender.grants.items():
                    if held.concurrency:
                        self._mark_reclaim(self._quotas[key], sender.binding.sender_id, held, 'concurrency')
                    if held.rate:
                        self._mark_reclaim(self._quotas[key], sender.binding.sender_id, held, 'rate')

    def close(self):
        """Return true only after original exit evidence settles every sender."""
        self.begin_close()
        with self._lock:
            if self._senders or self._recovering:
                return False
            # Keep the original cooling facts, even after the authority closes.
            self._closed = True
            return True

    def _check_binding(self, binding):
        if (type(binding) is not RequestSenderBinding
                or (binding.run_id, binding.quota_epoch, binding.fence) != (self.run_id, self.quota_epoch, self.fence)
                or set(binding.policy_refs) - self.bindings.policies.keys()):
            raise _fenced('Request sender is outside this run authority')

    def register_sender(self, binding):
        """Install the current authorized work of a supervisor-observed sender."""
        self._check_binding(binding)
        with self._lock:
            if self._closing:
                raise _fenced('Request share authority is closing')
            sender = self._senders.get(binding.sender_id)
            if sender is None:
                if len(self._senders) >= self._bounds.max_pending_events:
                    raise DataflowError('BUDGET_EXCEEDED', 'Run request sender count exceeds the control window')
                self._senders[binding.sender_id] = _Sender(binding)
                return
            if sender.binding.holder != binding.holder:
                raise _fenced('Request sender belongs to a different owner birth')
            previous = sender.binding
            if (previous.action_id == binding.action_id and previous.assignment_epoch is not None
                    and (binding.assignment_epoch is None or binding.assignment_epoch < previous.assignment_epoch
                         or (binding.assignment_epoch == previous.assignment_epoch
                             and binding.work_id != previous.work_id))):
                raise _fenced('Cannot install stale or changed request sender work')
            if previous != binding:
                self._clear_waiting(sender)
                for key, held in sender.grants.items():
                    if held.concurrency:
                        self._mark_reclaim(self._quotas[key], binding.sender_id, held, 'concurrency')
                    if held.rate:
                        self._mark_reclaim(self._quotas[key], binding.sender_id, held, 'rate')
            sender.binding = binding
            sender.active = True

    def _sender(self, binding, *, current_work):
        self._check_binding(binding)
        sender = self._senders.get(binding.sender_id)
        if sender is None or sender.binding.holder != binding.holder:
            raise _fenced('Request sender has no registered original owner birth')
        if current_work and (sender.binding != binding or not sender.active):
            raise _fenced('Old work or lost sender cannot acquire request shares')
        return sender

    def _receipt(self, sender, binding, command):
        sequence = request_operation_sequence(command.operation_id)
        payload = encode_request_share_payload(command, bounds=self._bounds)
        digest = identity([type(command).__name__, binding.action_id, binding.work_id, binding.assignment_epoch, payload])
        if sequence < sender.last_sequence:
            raise _fenced('Request share control sequence is stale')
        if sequence == sender.last_sequence:
            if digest != sender.last_digest:
                raise DataflowError('INVALID_CONTRACT', 'Request share control sequence changed its payload')
            return sequence, digest, True
        return sequence, digest, False

    @staticmethod
    def _save_receipt(sender, sequence, digest, result):
        sender.last_sequence = sequence
        sender.last_digest = digest
        sender.last_reply = result
        return result

    def _drop_wait(self, sender, key):
        wait = sender.waits.pop(key, None)
        if wait is None:
            return
        self._waiting_bytes -= wait.size
        self._waiting_count -= 1
        if wait.hold is not None:
            wait.hold.release()
        for quota_key in wait.keys:
            if not any(quota_key in other.keys for other in sender.waits.values()):
                quota = self._quotas[quota_key]
                quota.waiters.pop(sender.binding.sender_id, None)
                self._wake_waiters(quota)

    def _clear_waiting(self, sender):
        for key in tuple(sender.waits):
            self._drop_wait(sender, key)

    def _wake_waiters(self, quota):
        if self._closing:
            return
        for sender_id in quota.waiters:
            sender = self._senders[sender_id]
            if sender.active:
                for wait in sender.waits.values():
                    if not wait.wake_sent and any(self._quotas[key] is quota for key in wait.keys):
                        wait.wake_pending = True

    def cancel_wait(self, binding, command=None):
        """Retire one v2 wait, or the original work's entire wait set."""
        with self._lock:
            sender = self._sender(binding, current_work=True)
            if command is None:
                self._clear_waiting(sender)
                return
            from demiflow.execution.contracts.request_shares import RequestShareCancel
            if type(command) is not RequestShareCancel or (command.sender_id, command.quota_epoch) != (
                    binding.sender_id, binding.quota_epoch):
                raise _fenced('Wait cancellation differs from its original sender and epoch')
            sequence, digest, replay = self._receipt(sender, binding, command)
            if replay:
                return sender.last_reply
            self._drop_wait(sender, command.wait_id)
            # This one original sequence is also a bounded retirement watermark:
            # an unseen wait may only start at its own current operation ID.
            return self._save_receipt(sender, sequence, digest, None)

    def fence_sender(self, binding):
        """Stop further grant admission. A disconnected sender is still charged."""
        with self._lock:
            self._check_binding(binding)
            sender = self._senders.get(binding.sender_id)
            if sender is None:
                return
            if sender.binding != binding:
                raise _fenced('Cannot fence a request sender from a different binding')
            sender.active = False
            self._clear_waiting(sender)

    def _add_cooling(self, quota, now, amount):
        if not amount:
            return
        until = now + quota.limit.rate.period_s
        cooling = quota.cooling
        if len(cooling) >= self._bounds.max_pending_events:
            # Merge only toward the later expiry. The bound can delay reuse
            # without freeing any starts sooner than their original period.
            prior_until, prior_amount = cooling.pop()
            until, amount = max(until, prior_until), amount + prior_amount
        cooling.append((until, amount))

    def confirm_prior_sender_exit(self, *, prior_quota_epoch):
        """Advance only after the original owner proves all earlier senders physically exited."""
        with self._lock:
            if (type(prior_quota_epoch) is not int or self._prior_quota_epoch is None
                    or prior_quota_epoch != self._prior_quota_epoch):
                raise _fenced('Request share recovery lacks the original authority epoch')
            if not self._recovering:
                return
            now = self._clock()
            for quota in self._quotas.values():
                if quota.limit.rate is not None:
                    self._add_cooling(quota, now, quota.limit.rate.starts)
            self._recovering = False

    def confirm_sender_exit(self, binding):
        """The host owner calls this after all of this exact sender's I/O can no longer run."""
        with self._lock:
            sender = self._sender(binding, current_work=False)
            now = self._clock()
            self._retire(sender, now)
            self._advance(now)

    def require_child_sender_drained(self, binding):
        """A child work handoff cannot reuse still-held HTTP shares."""
        with self._lock:
            sender = self._sender(binding, current_work=True)
            if sender.grants or sender.waits:
                raise DataflowError('CAPACITY_PENDING', 'Original child sender has live shares or waits', retryable=True)

    def confirm_child_sender_exit(self, binding):
        """Idempotent only after the caller's original durable child exit proof."""
        self._check_binding(binding)
        with self._lock:
            if binding.sender_id not in self._senders:
                return
            sender = self._sender(binding, current_work=False)
            self._retire(sender, self._clock())
            self._advance(self._clock())

    def confirm_holder_exit(self, holder):
        """The original worker retirement path returns all senders of the exact boot."""
        with self._lock:
            now = self._clock()
            for sender in tuple(self._senders.values()):
                if sender.binding.holder == holder:
                    self._retire(sender, now)
            self._advance(now)

    def _retire(self, sender, now):
        for key, held in sender.grants.items():
            quota = self._quotas[key]
            self._add_cooling(quota, now, held.rate)
            del quota.holders[sender.binding.sender_id]
            if held.concurrency:
                self._wake_waiters(quota)
        self._clear_waiting(sender)
        del self._senders[sender.binding.sender_id]

    @staticmethod
    def _fair_part(quota, sender_id, limit, dimension):
        order = list(quota.waiters)
        if sender_id not in quota.waiters:
            order.append(sender_id)
        order.extend(other for other, held in quota.holders.items()
                     if other not in quota.waiters and other != sender_id and getattr(held, dimension)
                     and dimension not in held.reclaim)
        per_sender, extra = divmod(limit, len(order))
        return per_sender + int(order.index(sender_id) < extra)

    def _plan_share(self, quota, sender_id, *, concurrency, rate):
        concurrency_grant, rate_grant = None, None
        if quota.limit.concurrency is not None:
            remaining = quota.limit.concurrency - sum(held.concurrency for held in quota.holders.values())
            concurrency_grant = min(concurrency, remaining,
                                    self._fair_part(quota, sender_id, quota.limit.concurrency, 'concurrency'))
            if concurrency_grant <= 0:
                return None
        if quota.limit.rate is not None:
            remaining = (quota.limit.rate.starts
                         - sum(held.rate for held in quota.holders.values())
                         - sum(amount for _, amount in quota.cooling))
            rate_grant = min(rate, remaining, self._fair_part(quota, sender_id, quota.limit.rate.starts, 'rate'))
            if rate_grant <= 0:
                return None
        return concurrency_grant, rate_grant

    @staticmethod
    def _mark_reclaim(quota, sender_id, held, dimension):
        if dimension in held.reclaim:
            return
        held.reclaim.add(dimension)
        held.pending.add(dimension)
        if dimension == 'rate' and sender_id in quota.waiters:
            quota.waiters.move_to_end(sender_id)

    def _advance(self, now):
        for quota in self._quotas.values():
            if quota.cooling and quota.cooling[0][0] <= now:
                while quota.cooling and quota.cooling[0][0] <= now:
                    quota.cooling.popleft()
                self._wake_waiters(quota)
            if not quota.waiters:
                continue
            for sender_id, held in quota.holders.items():
                if not any(waiter != sender_id for waiter in quota.waiters):
                    continue
                if held.concurrency and held.concurrency > self._fair_part(
                        quota, sender_id, quota.limit.concurrency, 'concurrency'):
                    self._mark_reclaim(quota, sender_id, held, 'concurrency')
                if held.rate and now >= held.may_yield_at:
                    self._mark_reclaim(quota, sender_id, held, 'rate')

    def _wakeup(self, now, keys, *, action_id=None):
        deadlines = []
        for key in keys:
            quota = self._quotas[key]
            if not quota.waiters:
                continue
            if quota.cooling:
                deadlines.append(quota.cooling[0][0])
            for sender_id, held in quota.holders.items():
                sender = self._senders[sender_id]
                if action_id is not None and sender.binding.action_id != action_id:
                    continue
                if held.pending and sender.active:
                    return now
                if (held.rate and 'rate' not in held.reclaim
                        and any(waiter != sender_id for waiter in quota.waiters)):
                    deadlines.append(held.may_yield_at)
        return min(deadlines, default=None)

    def next_wakeup(self, *, action_id=None):
        """Absolute monotonic wakeup for the original control pump, or no timer."""
        with self._lock:
            if self._closed:
                return None
            now = self._clock()
            self._advance(now)
            if any(any(wait.wake_pending for wait in sender.waits.values()) and (action_id is None or action_id == sender.binding.action_id)
                   for sender in self._senders.values()):
                return now
            return self._wakeup(now, self._quotas, action_id=action_id)

    def poll_reclaims(self, *, max_replies, action_id=None):
        if type(max_replies) is not int or max_replies < 1:
            raise DataflowError('INVALID_CONTRACT', 'Request share reclaim limit must be positive')
        results = []
        with self._lock:
            if self._closed:
                return ()
            self._advance(self._clock())
            for sender in self._senders.values():
                if not sender.active or (action_id is not None and sender.binding.action_id != action_id):
                    continue
                for held in sender.grants.values():
                    if not held.pending:
                        continue
                    message = RequestShareReclaim(self.quota_epoch, held.grant.grant_id, tuple(held.pending))
                    encode_request_share_payload(message, bounds=self._bounds)
                    held.pending.clear()
                    results.append((held.binding, message))
                    if len(results) >= min(max_replies, self._bounds.max_pending_events):
                        return tuple(results)
        return tuple(results)

    def poll_waiter_wakeups(self, *, max_replies, action_id=None):
        if type(max_replies) is not int or max_replies < 1:
            raise DataflowError('INVALID_CONTRACT', 'Request share wakeup limit must be positive')
        results = []
        with self._lock:
            if self._closing:
                return ()
            self._advance(self._clock())
            for sender in self._senders.values():
                if action_id is not None and sender.binding.action_id != action_id:
                    continue
                for wait in sender.waits.values():
                    if not wait.wake_pending:
                        continue
                    extra = {} if wait.wait_id is None else {
                        'wait_id': wait.wait_id, 'schema': 'demiflow.request_share_wakeup.v2'}
                    message = RequestShareWakeup(self.quota_epoch, wait.operation_id, **extra)
                    results.append((sender.binding, message))
                    wait.wake_pending, wait.wake_sent = False, True
                    if len(results) >= min(max_replies, self._bounds.max_pending_events):
                        return tuple(results)
        return tuple(results)

    def _wait_key(self, sender, command):
        key = getattr(command, 'wait_id', None)
        old = sender.waits.get(key)
        if key is None:
            if any(other is not None for other in sender.waits):
                raise _fenced('Legacy single-wait control cannot replace versioned waits')
        elif None in sender.waits:
            raise _fenced('Versioned waits cannot replace a legacy single wait')
        elif old is None and key != command.operation_id:
            raise _fenced('Retired or unseen request wait cannot restart at a later operation')
        if old is not None and key is not None and old.identity != command.identity:
            raise _fenced('Request wait changed its full original identity')
        return key

    def _wait(self, sender, keys, now, command, key, budget):
        from demiflow.execution.contracts.control_memory import owned_control_memory
        from demiflow.execution.contracts.record_codec import admit_workspace
        old = sender.waits.get(key)
        if old is not None and old.budget is not budget:
            raise _fenced('Request wait cannot change its original action control owner')
        keys = frozenset(keys)
        size = 512 + owned_control_memory((vars(sender.binding), vars(command.identity), tuple(keys),
                                          command.operation_id, key), maximum=self._bounds.max_control_bytes)
        total = self._waiting_bytes + size - (old.size if old is not None else 0)
        if self._waiting_count + int(old is None) > self._bounds.max_pending_events or total > self._bounds.max_control_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'Request waits exceed the original control window')
        admit_workspace(total, self._bounds)
        hold = old.hold if old is not None else None
        if budget is not None:
            if hold is None:
                hold = budget.acquire(('request-wait', sender.binding.sender_id, 'legacy' if key is None else key), size)
                if hold is None:
                    raise DataflowError('CAPACITY_PENDING', 'Original control account cannot retain request wait', retryable=True)
            elif size > hold.size and not hold.grow(size - hold.size):
                raise DataflowError('CAPACITY_PENDING', 'Original control account cannot grow request wait', retryable=True)
            elif size < hold.size:
                hold.shrink_to(size)
        self._waiting_bytes = total
        self._waiting_count += int(old is None)
        sender.waits[key] = _Wait(command.identity, keys, command.operation_id, key, size, hold, budget)
        for quota_key in keys:
            self._quotas[quota_key].waiters.setdefault(sender.binding.sender_id, None)
        if old is not None:
            for quota_key in old.keys - keys:
                if not any(quota_key in wait.keys for wait in sender.waits.values()):
                    self._quotas[quota_key].waiters.pop(sender.binding.sender_id, None)
                    self._wake_waiters(self._quotas[quota_key])
        self._advance(now)
        relevant = self._wakeup(now, keys)
        retry = None
        if relevant is not None and relevant > now:
            retry = min(2**63 - 1, max(1, math.ceil((relevant - now) * 1000)))
        return ShareWait('cooldown' if any(self._quotas[item].cooling for item in keys) else 'capacity', retry)

    def _lease(self, binding, command, control_budget=None):
        if command.identity.policy_ref not in binding.policy_refs:
            raise _fenced('Request sender work does not authorize this policy')
        matching = self.keys.matching(command.identity)
        expected_rate = {key for key, limit in matching.items() if limit.rate is not None}
        if (command.desired_rate_shares.keys() != expected_rate
                or (command.desired_concurrency is not None) !=
                any(limit.concurrency is not None for limit in matching.values())):
            raise DataflowError('INVALID_CONTRACT', 'Request share demand does not cover the exact quota dimensions')
        with self._lock:
            if self._closing:
                raise _fenced('Request share authority is closing')
            sender = self._sender(binding, current_work=True)
            if self._recovering:
                raise DataflowError('UNKNOWN_EFFECT', 'Previous request senders lack original exit evidence')
            sequence, digest, replay = self._receipt(sender, binding, command)
            if replay:
                return sender.last_reply
            wait_key = self._wait_key(sender, command)
            now = self._clock()
            self._advance(now)
            waiting = []
            result = {}
            new = {}
            for key, limit in matching.items():
                held = sender.grants.get(key)
                if held is not None:
                    if held.binding == binding and held.available:
                        result[key] = held.grant
                    else:
                        waiting.append(key)
                    continue
                quota = self._quotas[key]
                size = self._plan_share(quota, binding.sender_id, concurrency=command.desired_concurrency,
                                        rate=command.desired_rate_shares.get(key))
                if size is None:
                    waiting.append(key)
                else:
                    new[key] = size
            if waiting:
                reply = self._wait(sender, waiting, now, command, wait_key, control_budget)
                return self._save_receipt(sender, sequence, digest, reply)
            for index, (key, (concurrency, rate)) in enumerate(new.items(), self._next_grant):
                limit = matching[key].rate
                result[key] = QuotaGrant(str(index), self.quota_epoch, binding.holder, binding.sender_id,
                                         key, concurrency, rate, limit.period_s if limit is not None else None)
            reply = tuple(result[key] for key in sorted(result))
            encode_request_share_reply(reply, bounds=self._bounds)
            self._drop_wait(sender, wait_key)
            for key in new:
                grant = result[key]
                may_yield = now + grant.period_s / grant.rate_shares if grant.rate_shares is not None else None
                held = _Held(grant, binding, grant.concurrency or 0, grant.rate_shares or 0, may_yield)
                self._quotas[key].holders[binding.sender_id] = sender.grants[key] = held
            self._next_grant += len(new)
            return self._save_receipt(sender, sequence, digest, reply)

    def _return(self, binding, command):
        with self._lock:
            sender = self._sender(binding, current_work=False)
            sequence, digest, replay = self._receipt(sender, binding, command)
            if replay:
                return sender.last_reply
            held = next((value for value in sender.grants.values()
                         if value.grant.grant_id == command.grant_id), None)
            if held is None:
                raise _fenced('Returned request share has no original live grant')
            if (held.binding.action_id, held.binding.work_id, held.binding.assignment_epoch) != (
                    binding.action_id, binding.work_id, binding.assignment_epoch):
                raise _fenced('Returned request share differs from the work that received it')
            if (command.idle_concurrency > held.concurrency or (command.return_rate and not held.rate)):
                raise DataflowError('INVALID_CONTRACT', 'Request return exceeds the remaining original shares')
            quota = self._quotas[held.grant.quota_key]
            now = self._clock()
            self._advance(now)
            if command.return_rate:
                self._add_cooling(quota, now, held.rate)
                held.rate = 0
                held.pending.discard('rate')
            held.concurrency -= command.idle_concurrency
            if not held.concurrency:
                held.pending.discard('concurrency')
            if not (held.concurrency or held.rate):
                del quota.holders[binding.sender_id]
                del sender.grants[held.grant.quota_key]
            if command.idle_concurrency:
                self._wake_waiters(quota)
            return self._save_receipt(sender, sequence, digest, None)

    def dispatch_authenticated(self, binding, command, *, control_budget=None):
        """The caller supplies a binding obtained from the original authority, never from the payload."""
        self._check_binding(binding)
        if control_budget is not None:
            from demiflow.execution.scheduler.control_budget import ControlBudget
            if type(control_budget) is not ControlBudget:
                raise DataflowError('INVALID_CONTRACT', 'Waits require the original action control account')
        from demiflow.execution.contracts import request_shares as contract
        cancel_type = getattr(contract, 'RequestShareCancel', None)
        if type(command) not in (RequestShareRequest, RequestShareReturn, cancel_type):
            raise DataflowError('INVALID_CONTRACT', 'Unknown request share authority command')
        if (command.sender_id, command.quota_epoch) != (binding.sender_id, binding.quota_epoch):
            raise _fenced('Request share payload does not match its original sender and epoch')
        if type(command) is RequestShareRequest:
            return self._lease(binding, command, control_budget)
        if type(command) is cancel_type:
            return self.cancel_wait(binding, command)
        return self._return(binding, command)


def lease_request_shares(state, *, binding, identity, desired_concurrency, desired_rate_shares, operation_id):
    """Atomically obtain every applicable quota, using the original run's sender binding."""
    state._check_binding(binding)
    return state.dispatch_authenticated(binding, RequestShareRequest(binding.sender_id, binding.quota_epoch,
        operation_id, identity, desired_concurrency, desired_rate_shares))


def return_request_shares(state, *, binding, grant_id, idle_concurrency, return_rate, operation_id):
    """Account for authenticated idle and stop-sending evidence from the original sender."""
    state._check_binding(binding)
    return state.dispatch_authenticated(binding, RequestShareReturn(binding.sender_id, binding.quota_epoch,
        operation_id, grant_id, idle_concurrency, return_rate))
