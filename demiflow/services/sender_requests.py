"""The trusted sender's local use and retirement of driver-owned request shares."""

import asyncio
from dataclasses import dataclass
import threading
import time
from typing import Callable

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.request_quota_keys import RequestQuotaKeys
from demiflow.execution.contracts.request_shares import (
    QuotaGrant, RequestShareRequest, RequestShareReturn, RequestShareReclaim, ShareWait, RequestShareCancel, RequestShareWakeup,
)


@dataclass(frozen=True)
class SenderRequestAccess:
    check_active: Callable[[], None]
    acquire: Callable[[RequestShareRequest], tuple[QuotaGrant, ...] | ShareWait]
    release: Callable[[RequestShareReturn], None]
    cancel_wait: Callable[[RequestShareCancel], None]


@dataclass
class _Share:
    grant: QuotaGrant
    release: Callable[[RequestShareReturn], None]
    requested_concurrency: int | None
    active: int = 0
    next_start: float = 0
    stopped: bool = False
    retired_rate: bool = False
    retired_concurrency: int = 0


@dataclass
class _Demand:
    waiter: asyncio.Event
    access: SenderRequestAccess
    identity: object
    limits: object
    wait_id: str | None = None
    operation_id: str | None = None
    retry_at: float | None = None
    notified: bool = True
    registered: bool = False
    retired: bool = False
    control_bytes: int = 0


@dataclass(frozen=True, eq=False)
class _Permit:
    owner: object
    sequence: int


class SenderRequestControl:
    def __init__(self, journal, run_id, bindings, bounds):
        self.keys = RequestQuotaKeys(run_id, bindings)
        self._sender, self._epoch = journal.request_share_sender()
        self._bound = bounds.max_pending_events
        self._control_bound = bounds.max_control_bytes
        self._grant_bound = len(self.keys.limits)
        self._lock = threading.Lock()
        self._shares = {}
        self._waiters = {}
        self._loops = {}
        self._early_reclaims = {}
        self._acquiring = None
        self._permit_owner = object()
        self._permits = {}
        self._permit_sequence = 0
        self._highest_grant_id = self._sequence = 0
        self._demands = {}
        self._job = self._failed = None
        self._return_scheduled = False
        self._desired_concurrency = 1
        journal.bind_request_share_receiver(self.reclaim)
        journal.bind_request_share_wakeup(self.wakeup)

    def attach(self, *, desired_concurrency=1):
        """Declare local demand; only the original authority can grant capacity.

        Later clients may need a larger share than an earlier serial client.
        Retire that old grant after its real calls close, then request again;
        never enlarge an installed grant or repeatedly retry a fair partial one.
        """
        if type(desired_concurrency) is not int or not 1 <= desired_concurrency < 2**63:
            raise DataflowError('INVALID_CONTRACT', 'Request sender demand must be a positive bounded integer')
        loop = asyncio.get_running_loop()
        with self._lock:
            self._loops[loop] = self._loops.get(loop, 0) + 1
            self._desired_concurrency = max(self._desired_concurrency, desired_concurrency)
            for key, share in self._shares.items():
                if self._needs_larger_request(share, self.keys.limits[key]):
                    share.stopped = True
            self._queue_returns()
            self._notify()

    def _needs_larger_request(self, share, limit):
        return (share.grant.concurrency is not None
                and share.requested_concurrency < self._desired_concurrency
                and share.grant.concurrency < min(self._desired_concurrency, limit.concurrency))

    async def detach(self):
        loop = asyncio.get_running_loop()
        while True:
            with self._lock:
                if self._loops[loop] > 1:
                    self._loops[loop] -= 1
                    return
                job = self._job
                if len(self._loops) == 1:
                    for demand in self._demands.values():
                        demand.retired = True
                    self._pump()
                    job = self._job
                    for share in self._shares.values():
                        share.stopped = True
                    if job is None and self._failed is None:
                        job = self._start_return()
                if job is None or job.get_loop() is not loop:
                    del self._loops[loop]
                    self._queue_returns()
                    return
            await asyncio.shield(job)

    def _next(self):
        self._sequence += 1
        return str(self._sequence)

    def _notify(self):
        for event, loop in self._waiters.items():
            loop.call_soon_threadsafe(event.set)

    def _check(self):
        if self._failed is not None:
            raise DataflowError('UNKNOWN_EFFECT', 'Request sender authority was not confirmed') from self._failed

    def reclaim(self, notice):
        if type(notice) is not RequestShareReclaim:
            raise DataflowError('INVALID_CONTRACT', 'Request reclaim requires the original closed notice')
        if notice.quota_epoch != self._epoch:
            raise DataflowError('FENCED', 'Request reclaim differs from the original sender epoch')
        with self._lock:
            for share in self._shares.values():
                if share.grant.grant_id == notice.grant_id:
                    self._check_reclaim_dimensions(share.grant, notice.dimensions)
                    # The quota key couples its required dimensions. Returning
                    # unused components never releases a started HTTP slot.
                    share.stopped = True
                    self._queue_returns()
                    self._notify()
                    return
            if int(notice.grant_id) > self._highest_grant_id:
                if self._acquiring is None:
                    raise DataflowError('FENCED', 'Future reclaim has no original in-flight acquisition')
                if notice.grant_id not in self._early_reclaims and len(self._early_reclaims) >= len(self._acquiring[1]):
                    raise DataflowError('BUDGET_EXCEEDED', 'Too many unmatched request reclaims')
                previous = self._early_reclaims.get(notice.grant_id, ())
                self._early_reclaims[notice.grant_id] = tuple(sorted(set(previous) | set(notice.dimensions)))

    @staticmethod
    def _check_reclaim_dimensions(grant, dimensions):
        if (('concurrency' in dimensions and grant.concurrency is None)
                or ('rate' in dimensions and grant.rate_shares is None)):
            raise DataflowError('FENCED', 'Reclaim dimension has no original grant')

    def wakeup(self, notice):
        if (type(notice) is not RequestShareWakeup or notice.quota_epoch != self._epoch
                or notice.schema != 'demiflow.request_share_wakeup.v2'):
            raise DataflowError('FENCED', 'Wakeup differs from the original versioned sender wait')
        with self._lock:
            for demand in self._demands.values():
                if (not demand.retired and demand.wait_id == notice.wait_id
                        and demand.operation_id == notice.operation_id):
                    demand.notified = True
                    self._notify()
                    return

    def _pump(self):
        """One original serial RPC, rotating bounded exact identities fairly."""
        if self._job is not None or self._return_scheduled or self._failed is not None:
            return
        now = time.monotonic()
        for event, demand in tuple(self._demands.items()):
            if not demand.retired:
                try:
                    demand.access.check_active()
                except BaseException:
                    demand.retired = True
                    self._notify()
            if demand.retired:
                if not demand.registered:
                    del self._demands[event]
                    continue
                command = RequestShareCancel(self._sender, self._epoch, self._next(), demand.wait_id)
                self._job = asyncio.create_task(self._cancel_wait(demand, command))
                return
            missing, _, _ = self._availability(demand.limits, now)
            if not missing or not (demand.notified or demand.retry_at is not None and demand.retry_at <= now):
                continue
            operation_id = self._next()
            if demand.wait_id is None:
                demand.wait_id = operation_id
            demand.operation_id, demand.notified, demand.retry_at = operation_id, False, None
            command = RequestShareRequest(self._sender, self._epoch, operation_id, demand.identity,
                self._desired_concurrency if any(limit.concurrency is not None for limit in demand.limits.values()) else None,
                {key: limit.rate.starts for key, limit in demand.limits.items() if limit.rate is not None},
                wait_id=demand.wait_id, schema='demiflow.request_share_request.v2')
            # Move only the submitted interest to the tail. A blocked identity
            # never holds the turn while independent keys can make progress.
            del self._demands[event]
            self._demands[event] = demand
            self._acquiring = (command, tuple(demand.limits))
            self._job = asyncio.create_task(self._request_shares(demand.access, command, demand.limits, demand))
            return

    async def _cancel_wait(self, demand, command):
        try:
            await self._control_call(demand.access.cancel_wait, command)
            with self._lock:
                demand.registered = False
                self._demands.pop(demand.waiter, None)
        except (Exception, asyncio.CancelledError) as exc:
            with self._lock:
                self._failed = exc
        finally:
            self._job_done()

    def _returnable(self):
        for share in self._shares.values():
            if not share.stopped:
                continue
            concurrency = (share.grant.concurrency or 0) - share.retired_concurrency - share.active
            rate = share.grant.rate_shares is not None and not share.retired_rate
            if concurrency or rate:
                return share, concurrency, rate
        return None

    def _queue_returns(self):
        if (self._failed is None and self._job is None and not self._return_scheduled
                and self._loops and self._returnable() is not None):
            loop = next(iter(self._loops))
            self._return_scheduled = True
            loop.call_soon_threadsafe(self._return_shares)

    def _return_shares(self):
        with self._lock:
            self._return_scheduled = False
            if asyncio.get_running_loop() not in self._loops:
                self._queue_returns()
                return
            if self._failed is None and self._job is None:
                self._start_return()

    def _start_return(self):
        pending = self._returnable()
        if pending is None:
            return None
        share, concurrency, rate = pending
        grant = share.grant
        command = RequestShareReturn(self._sender, self._epoch, self._next(), grant.grant_id,
                                     concurrency, rate)
        self._job = asyncio.create_task(self._complete_return(share, command))
        return self._job

    async def _complete_return(self, share, command):
        try:
            await self._control_call(share.release, command)
            with self._lock:
                share.retired_rate |= command.return_rate
                share.retired_concurrency += command.idle_concurrency
                if (share.retired_concurrency == (share.grant.concurrency or 0)
                        and (share.grant.rate_shares is None or share.retired_rate)):
                    del self._shares[share.grant.quota_key]
        except (Exception, asyncio.CancelledError) as exc:
            with self._lock:
                self._failed = exc
        finally:
            self._job_done()

    @staticmethod
    async def _control_call(callback, command):
        """A cancelled loop waiter cannot erase an in-flight authority reply."""
        task = asyncio.create_task(asyncio.to_thread(callback, command))
        cancelled = False
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                cancelled = True
        return task.result(), cancelled

    def _job_done(self):
        with self._lock:
            self._job = None
            self._queue_returns()
            self._pump()
            self._notify()

    def _availability(self, limits, now):
        missing = busy = False
        ready_at = now
        for key in limits:
            share = self._shares.get(key)
            if share is None:
                missing = True
            elif share.stopped or share.grant.concurrency is not None and share.active >= share.grant.concurrency:
                busy = True
            else:
                ready_at = max(ready_at, share.next_start)
        return missing, busy, ready_at

    async def _request_shares(self, access, command, limits, demand):
        try:
            reply, cancelled = await self._control_call(access.acquire, command)
            try:
                access.check_active()
                active = not cancelled
            except BaseException:
                active = False
            with self._lock:
                self._acquiring = None
                if isinstance(reply, ShareWait):
                    if self._early_reclaims:
                        raise DataflowError('FENCED', 'Early reclaim has no original acquisition grant')
                    demand.registered = True
                    demand.retired |= not active or demand.waiter not in self._waiters
                    if reply.retry_after_ms is not None:
                        demand.retry_at = time.monotonic() + reply.retry_after_ms / 1000
                    return
                if (type(reply) is not tuple or any(type(grant) is not QuotaGrant for grant in reply)
                        or len(reply) != len(limits) or set(limits) != {grant.quota_key for grant in reply}):
                    raise DataflowError('FENCED', 'Request share reply differs from its exact quota keys')
                demand.registered = False
                # Authority retires a successful wait. If an early reclaim
                # prevents local use, the next request starts a NEW wait.
                demand.wait_id = demand.operation_id = None
                demand.notified = True
                for grant in reply:
                    limit = limits[grant.quota_key]
                    if (grant.sender_id != self._sender or grant.quota_epoch != self._epoch
                            or (grant.concurrency is not None) != (limit.concurrency is not None)
                            or grant.concurrency is not None and (command.desired_concurrency is None
                                or not 1 <= grant.concurrency <= min(command.desired_concurrency, limit.concurrency))
                            or (grant.rate_shares is not None) != (limit.rate is not None)
                            or limit.rate is not None and (grant.rate_shares > limit.rate.starts
                                                          or grant.period_s != limit.rate.period_s)):
                        raise DataflowError('FENCED', 'Request share reply differs from its granted dimensions')
                    existing = self._shares.get(grant.quota_key)
                    if existing is not None:
                        if existing.grant != grant:
                            raise DataflowError('FENCED', 'Request share changed an existing grant')
                        continue
                    self._highest_grant_id = max(self._highest_grant_id, int(grant.grant_id))
                    early = self._early_reclaims.pop(grant.grant_id, ())
                    self._check_reclaim_dimensions(grant, early)
                    stopped = (bool(early) or not active or demand.waiter not in self._waiters)
                    share = _Share(grant, access.release, command.desired_concurrency, stopped=stopped)
                    share.stopped |= self._needs_larger_request(share, limit)
                    self._shares[grant.quota_key] = share
                if self._early_reclaims:
                    raise DataflowError('FENCED', 'Early reclaim differs from the actual acquired grants')
        except (Exception, asyncio.CancelledError) as exc:
            with self._lock:
                self._failed = exc
        finally:
            with self._lock:
                self._acquiring = None
            self._job_done()

    async def wait_ready(self, access, route, deadline):
        identity, limits = route
        event = asyncio.Event()
        loop = asyncio.get_running_loop()
        from demiflow.execution.contracts.request_shares import request_control_value
        from demiflow.execution.contracts.record_codec import json_copy_workspace
        # Include the complete identity, exact keys, control-envelope maximum
        # counters, and the bounded local demand/event/bookkeeping objects.
        control_bytes = 2048 + json_copy_workspace({
            'identity': request_control_value(identity), 'keys': list(limits)})
        with self._lock:
            if sum(d.control_bytes for d in self._demands.values()) + control_bytes > self._control_bound:
                raise DataflowError('BUDGET_EXCEEDED', 'Sender wait identities exceed original control memory')
            # Retired in-flight interests still own control memory until their
            # original reply/cancel settles; do not erase them on cancellation.
            if max(len(self._waiters), len(self._demands)) >= self._bound:
                raise DataflowError('BUDGET_EXCEEDED', 'Too many pending local request senders')
            self._waiters[event] = loop
            demand = self._demands[event] = _Demand(event, access, identity, limits, control_bytes=control_bytes)
        try:
            while True:
                access.check_active()
                with self._lock:
                    self._check()
                    now = time.monotonic()
                    if now >= deadline:
                        raise TimeoutError('Request quota deadline expired')
                    missing, busy, ready_at = self._availability(limits, now)
                    if not (missing or busy or ready_at > now):
                        return
                    self._pump()
                    wake_at = min(deadline, ready_at) if not (missing or busy) else deadline
                    if demand.retry_at is not None and demand.retry_at > now:
                        wake_at = min(wake_at, demand.retry_at)
                    event.clear()
                try:
                    async with asyncio.timeout_at(loop.time() + max(0, wake_at - time.monotonic())):
                        await event.wait()
                except TimeoutError:
                    continue
        finally:
            with self._lock:
                self._waiters.pop(event, None)
                demand.retired = True
                self._pump()
                self._notify()

    def try_start(self, access, route, deadline):
        _, limits = route
        access.check_active()
        with self._lock:
            self._check()
            now = time.monotonic()
            if now >= deadline:
                raise TimeoutError('Request quota deadline expired')
            missing, busy, ready_at = self._availability(limits, now)
            if missing or busy or ready_at > now:
                return None
            if len(self._permits) >= self._bound:
                raise DataflowError('BUDGET_EXCEEDED', 'Too many unclosed local HTTP permits')
            concurrent_shares = []
            for key in limits:
                share = self._shares[key]
                grant = share.grant
                if grant.concurrency is not None:
                    share.active += 1
                    concurrent_shares.append(share)
                if grant.rate_shares is not None:
                    share.next_start = now + grant.period_s / grant.rate_shares
            self._permit_sequence += 1
            permit = _Permit(self._permit_owner, self._permit_sequence)
            self._permits[permit.sequence] = (permit, tuple(concurrent_shares))
            return permit

    def local_closed(self, permit):
        with self._lock:
            if (type(permit) is not _Permit or permit.owner is not self._permit_owner
                    or not 0 < permit.sequence <= self._permit_sequence):
                raise DataflowError('FENCED', 'HTTP close has no original sender permit')
            owned = self._permits.get(permit.sequence)
            if owned is None:
                return
            if owned[0] is not permit:
                raise DataflowError('FENCED', 'HTTP close differs from the started permit')
            del self._permits[permit.sequence]
            for share in owned[1]:
                share.active -= 1
            self._queue_returns()
            self._notify()
