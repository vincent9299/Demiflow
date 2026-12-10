"""Physical-worker execution permits over 07's already granted shared slots.

Only the existing work service calls next_control/accept_reply. Invocation
threads perform short local operations and never wait for a driver RPC.
"""
from dataclasses import dataclass
import threading
import time

from ..contracts.dataflow_errors import DataflowError
from ..contracts.execution_shares import (
    ExecutionDemand, ExecutionGrant, ExecutionLimits, ExecutionShareRequest,
    ExecutionShareReturn, ExecutionShareReclaim,
)
from ..contracts.request_shares import ShareWait
from ..contracts.recovery_contract import identity


@dataclass
class _Grant:
    original: ExecutionGrant
    binding: tuple
    occurrence_id: str
    remaining: int
    active: int = 0
    disabled: bool = False


class _ExecutionSlots:
    def __init__(self, *, limits, declaration_ids, bounds, holder, quota_epoch, wake):
        if (not limits or len(limits) > bounds.max_nodes
                or any(type(value) is not ExecutionLimits for value in limits.values())
                or not set(declaration_ids) <= set(limits)
                or sum(value.replica for value in limits.values()) > bounds.max_pending_events):
            raise DataflowError('BUDGET_EXCEEDED', 'Execution permits exceed the original worker control window')
        self._limits = dict(limits)
        self._declarations = dict(declaration_ids)
        self._bounds, self._holder, self._epoch = bounds, tuple(holder), quota_epoch
        self._wake = wake
        self._lock = threading.RLock()
        self._binding = None
        self._open = True
        self._active = dict.fromkeys(limits, 0)
        self._grants = {}
        self._highest_grant = 0
        self._permits = {}
        self._sequence = self._control_sequence = self._generation = 0
        self._prefix = identity(['execution-permit', quota_epoch, *holder])
        self._demand = {}
        self._published = {}
        self._needs = set()
        self._waits = {}
        self._pending = None
        self._pending_wakeup = None

    @property
    def generation(self):
        with self._lock:
            return self._generation

    def bind_work(self, work, *, assignment_epoch):
        with self._lock:
            if not self._open:
                raise DataflowError('FENCED', 'Execution admission is closed')
            if self._binding is not None:
                raise DataflowError('FENCED', 'Previous execution work is still bound')
            self._binding = (work, assignment_epoch)
            self._demand.clear()
            self._published.clear()
            self._needs.clear()
            self._waits.clear()
            self._generation += 1

    def close_work(self, work, *, assignment_epoch):
        with self._lock:
            if self._binding != (work, assignment_epoch):
                raise DataflowError('FENCED', 'Execution close belongs to another work')
            self._binding = None
            self._demand.clear()
            self._published.clear()
            self._needs.clear()
            self._waits.clear()
            self._generation += 1

    def notify_demand(self, occurrence_id, reason, desired):
        self.set_demand(occurrence_id, reason=reason, desired=desired)

    def set_demand(self, occurrence_id, *, reason, desired):
        """Coalesce the actual input, output and permit state for this work."""
        with self._lock:
            if occurrence_id not in self._declarations or self._binding is None:
                return
            limit = self._limits[occurrence_id]
            if type(desired) is not int or not 0 <= desired <= limit.replica:
                raise DataflowError('INVALID_CONTRACT', 'Execution demand exceeds its original replica')
            previous = self._demand.get(occurrence_id)
            if previous is not None and (previous.reason, previous.desired) == (reason, desired):
                return
            revision = 1 if previous is None else previous.revision + 1
            self._demand[occurrence_id] = ExecutionDemand(self._epoch,
                self._declarations[occurrence_id], revision, reason, desired)
            if (reason == 'output_blocked') != (previous is not None and previous.reason == 'output_blocked'):
                # Previously deferred callbacks may run only after the same
                # output owner reopens. No granted/active count changes here.
                self._generation += 1
            if reason in ('output_blocked', 'input_wait'):
                self._needs.discard(occurrence_id)
            elif desired:
                self._needs.add(occurrence_id)
        self._wake()

    def try_begin(self, occurrence_id):
        with self._lock:
            if not self._open or self._binding is None:
                raise DataflowError('FENCED', 'Execution callback has no active work')
            if occurrence_id not in self._limits:
                raise DataflowError('FENCED', 'Callback is outside the sealed execution membership')
            limit = self._limits[occurrence_id]
            demand = self._demand.get(occurrence_id)
            if demand is not None and demand.reason == 'output_blocked':
                return None  # An idle original grant is not output capacity.
            if self._active[occurrence_id] >= limit.replica:
                return None
            declaration = self._declarations.get(occurrence_id)
            grant = None
            if declaration is not None:
                grant = next((value for value in self._grants.values()
                    if value.original.declaration_id == declaration and not value.disabled
                    and value.remaining > value.active), None)
                if grant is None:
                    self._needs.add(occurrence_id)
            if declaration is None or grant is not None:
                self._sequence += 1
                permit = self._prefix + '.' + str(self._sequence)
                self._permits[permit] = (occurrence_id, grant)
                self._active[occurrence_id] += 1
                if grant is not None:
                    grant.active += 1
                return permit
        self.notify_demand(occurrence_id, 'share_wait', limit.replica)
        self._wake()
        return None

    def finish(self, permit_id):
        with self._lock:
            prefix, separator, serial = str(permit_id).rpartition('.')
            if (not separator or prefix != self._prefix or not serial.isdecimal()
                    or str(int(serial)) != serial or not 1 <= int(serial) <= self._sequence):
                raise DataflowError('FENCED', 'Unknown execution permit')
            item = self._permits.pop(permit_id, None)
            if item is None:
                return
            occurrence, grant = item
            self._active[occurrence] -= 1
            if grant is not None:
                grant.active -= 1
            self._generation += 1
        self._wake()

    def callbacks_idle(self, occurrence_id):
        """No callback or actual child still owns this occurrence's permit."""
        with self._lock:
            if occurrence_id not in self._limits:
                raise DataflowError('FENCED', 'Callback is outside the sealed execution membership')
            return self._active[occurrence_id] == 0

    def _next_id(self):
        self._control_sequence += 1
        return str(self._control_sequence)

    def next_control(self):
        """One command at a time on the original physical service stream."""
        with self._lock:
            if self._pending is not None:
                return None
            for grant in self._grants.values():
                if grant.disabled and (idle := grant.remaining - grant.active) > 0:
                    command = ExecutionShareReturn(grant.original.grant_id, idle,
                                                   self._next_id(), self._epoch)
                    # Disabled capacity can never be reacquired while in transit.
                    self._pending = ('execution_share_return', None, command, grant.binding)
                    return self._pending
            if self._binding is None:
                return None
            for occurrence, demand in self._demand.items():
                published = self._published.get(occurrence)
                if published == (demand.reason, demand.desired):
                    continue  # Intermediate local revisions never left this owner.
                if (published is not None and published[0] in ('ready', 'share_wait')
                        and demand.reason in ('ready', 'share_wait', 'input_wait')
                        and not (demand.reason == 'input_wait' and self._limits[occurrence].group is not None)
                        and sum(grant.remaining for grant in self._grants.values()
                            if grant.original.declaration_id == demand.declaration_id and not grant.disabled)
                        >= self._limits[occurrence].replica):
                    # This replica already owns every slot it could request.
                    # Local callback/idle changes cannot change allocation.
                    # Competing requests reclaim these original grants without
                    # needing an idle report; returns above keep real active
                    # calls charged. A group consumer becoming input-idle must
                    # be published: its old demand can otherwise keep priority
                    # over the upstream callbacks it now needs. Backpressure is
                    # still published
                    # because it can prioritize the necessary consumer.
                    continue
                self._pending = ('execution_demand', occurrence, demand, self._binding)
                return self._pending
            for occurrence in sorted(self._needs):
                wait = self._waits.get(occurrence)
                if wait is not None and (wait[2] is None or time.monotonic() < wait[2]):
                    continue
                declaration = self._declarations[occurrence]
                held = sum(value.remaining for value in self._grants.values()
                           if value.original.declaration_id == declaration)
                owned = sum(value.remaining for value in self._grants.values()
                            if value.original.declaration_id == declaration and not value.disabled)
                desired = self._demand.get(occurrence)
                wanted = desired.desired if desired is not None else self._limits[occurrence].replica
                additional = min(wanted - owned, self._limits[occurrence].replica - held)
                if additional <= 0:
                    if wanted <= owned:
                        self._waits.pop(occurrence, None)
                        self._needs.discard(occurrence)
                    # Disabled active slots still belong to this holder until
                    # their real finish and original return ACK. Keep the need
                    # for that transition; disabling is not a grant refund.
                    continue
                command = ExecutionShareRequest(declaration, additional, self._next_id(), self._epoch)
                self._pending = ('execution_share_request', occurrence, command, self._binding)
                return self._pending
            return None

    def accept_reply(self, pending, result):
        with self._lock:
            if self._pending is not pending:
                raise DataflowError('FENCED', 'Execution reply has no original pending command')
            kind, occurrence, command, binding = pending
            if kind == 'execution_share_request':
                if type(result) is ExecutionGrant:
                    self._install(result, command=command, binding=binding, occurrence_id=occurrence)
                    self._waits.pop(occurrence, None)
                    self._needs.discard(occurrence)
                    self._generation += 1
                elif type(result) is ShareWait:
                    if binding == self._binding and self._pending_wakeup is not pending:
                        due = None if result.retry_after_ms is None else time.monotonic() + result.retry_after_ms / 1000
                        self._waits[occurrence] = (command.operation_id, binding, due)
                else:
                    raise DataflowError('INVALID_CONTRACT', 'Invalid execution share reply')
            elif kind == 'execution_share_return':
                if result is not None:
                    raise DataflowError('INVALID_CONTRACT', 'Execution return expects an empty reply')
                grant = self._grants[command.grant_id]
                if grant.remaining - grant.active < command.idle_slots:
                    raise DataflowError('INTERNAL_PROTOCOL', 'Returned execution slots became active')
                grant.remaining -= command.idle_slots
                if not grant.remaining:
                    del self._grants[command.grant_id]
            else:
                if result is not None:
                    raise DataflowError('INVALID_CONTRACT', 'Execution demand expects an empty reply')
                if binding == self._binding:
                    self._published[occurrence] = (command.reason, command.desired)
            self._pending = self._pending_wakeup = None
        self._wake()

    def _install(self, grant, *, command, binding, occurrence_id):
        if (grant.holder != self._holder or grant.quota_epoch != self._epoch
                or grant.declaration_id != command.declaration_id or grant.slots > command.desired):
            raise DataflowError('FENCED', 'Execution grant differs from its physical request owner')
        previous = self._grants.get(grant.grant_id)
        if previous is not None:
            if previous.original != grant:
                raise DataflowError('FENCED', 'Execution grant identity was rewritten')
            return
        if int(grant.grant_id) <= self._highest_grant:
            return  # Retired grant retransmission cannot recreate capacity.
        if len(self._grants) >= self._bounds.max_pending_events:
            raise DataflowError('BUDGET_EXCEEDED', 'Execution grant table is full')
        self._highest_grant = int(grant.grant_id)
        self._grants[grant.grant_id] = _Grant(grant, binding, occurrence_id, grant.slots,
                                           disabled=not self._open or binding != self._binding)

    def receive_reclaim(self, reclaim, *, work_key, occurrence_id):
        if type(reclaim) is not ExecutionShareReclaim or reclaim.quota_epoch != self._epoch:
            raise DataflowError('FENCED', 'Execution reclaim has another quota epoch')
        with self._lock:
            grant = self._grants.get(reclaim.grant_id)
            if grant is None:
                if int(reclaim.grant_id) <= self._highest_grant:
                    return
                raise DataflowError('FENCED', 'Execution reclaim has an unknown grant')
            if (work_key != (grant.binding[0].work_id, grant.binding[1])
                    or occurrence_id != grant.occurrence_id):
                raise DataflowError('FENCED', 'Execution reclaim differs from its original grant owner')
            grant.disabled = True
            self._generation += 1
        self._wake()

    def receive_wakeup(self, wakeup, *, work_key, occurrence_id):
        with self._lock:
            if wakeup.quota_epoch != self._epoch:
                raise DataflowError('FENCED', 'Execution wakeup has another quota epoch')
            if self._binding is None or work_key != (self._binding[0].work_id, self._binding[1]):
                return
            pending = self._pending
            if (pending is not None and pending[0] == 'execution_share_request'
                    and pending[1] == occurrence_id and pending[3] == self._binding
                    and pending[2].operation_id == wakeup.operation_id):
                # The transport may resolve the reply Future then process its
                # following wakeup before the service thread accepts ShareWait.
                # Retain only this one already-pending request, never a history.
                self._pending_wakeup = pending
            wait = self._waits.get(occurrence_id)
            if wait is not None and wait[:2] == (wakeup.operation_id, self._binding):
                del self._waits[occurrence_id]
                self._generation += 1
        self._wake()

    def next_wakeup(self):
        with self._lock:
            times = [value[2] for value in self._waits.values() if value[2] is not None]
            return min(times) if times else None

    def retained_work_keys(self):
        with self._lock:
            bindings = [grant.binding for grant in self._grants.values()]
            if self._binding is not None:
                bindings.append(self._binding)
            if self._pending is not None:
                bindings.append(self._pending[3])
            return {(work.work_id, epoch) for work, epoch in bindings}

    def close_admission(self):
        with self._lock:
            self._open = False
            for grant in self._grants.values():
                grant.disabled = True
            self._generation += 1
        self._wake()
