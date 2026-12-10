"""Local safe points and coalescing over the Worker's one physical saver.

This is 09's lifecycle, not another scheduler or checkpoint authority. The
runner supplies existing kernel/source capture and persistence functions; 13
still verifies material and 15 alone confirms a recoverable version.
"""
from contextlib import contextmanager
from dataclasses import dataclass
import math
import threading
import time

from ..contracts.dataflow import thaw_json
from ..contracts.dataflow_errors import DataflowError
from ..contracts.operator_checkpoint import (
    CANDIDATE_SCHEMA, decode_operator_candidate, decode_operator_unit,
    operator_candidate_id, operator_unit_id,
)


@dataclass
class _Save:
    slot: object
    candidate: object
    candidate_id: str
    generation: int
    deadline: float
    handle: object = None
    result: object = None
    error: object = None
    state: str = 'capturing'
    notified: bool = False
    admission_sent: bool = False
    saving_owner: object = None
    output_only: bool = False
    retry_at: float = 0
    retry_workspace_generation: int = -1
    capture_started: bool = False


class OperatorCheckpointSlot:
    """One logical unit's mutation lock, dirty flag and in-flight capture.

    The lock covers this unit's state, including callback result installation.
    Explicit shared Actor members use one local lock; unrelated units do not.
    The runner must mark an
    active non-snapshotable iterator via ``safe``; releasing a Python lock does
    not prove a semantic safe point.

    ``flush_delay_seconds`` bounds coalescing before a batch becomes eligible,
    not storage completion. Full original buffers and final state bypass it.
    Zero retains immediate capture for explicit low-level callers. The active
    Work binds a nonzero delay and a passive, unit-local pressure predicate.
    """

    def __init__(self, unit, *, bounds, origin, capture, persist, close_capture, safe,
                 capture_bytes, confirmed_version=0, issued_version=None, accept_capture=None,
                 output_saver=None, on_confirm=None, flush_delay_seconds=0):
        self.unit = decode_operator_unit(unit, bounds=bounds)
        self.unit_id = operator_unit_id(self.unit, bounds=bounds)
        self.bounds, self.origin = bounds, dict(origin)
        if (type(capture_bytes) is not int or not 0 < capture_bytes <= bounds.max_resident_bytes
                or type(confirmed_version) is not int or not 0 <= confirmed_version < 2**63):
            raise DataflowError('INVALID_CONTRACT', 'Unit capture requires its sealed finite workspace/version')
        self.capture_bytes = capture_bytes
        self.capture, self.persist, self.close_capture, self.safe = capture, persist, close_capture, safe
        self.accept_capture = accept_capture
        self.output_saver = output_saver
        self.capture_ready = None
        self.on_confirm = on_confirm
        if (type(flush_delay_seconds) not in (int, float) or not math.isfinite(flush_delay_seconds)
                or not 0 <= flush_delay_seconds <= 1):
            raise DataflowError('INVALID_CONTRACT', 'Operator flush delay must be bounded by one second')
        # A live progress marker, not another frozen image or pending queue.
        # Work assembly enables batching inside the already admitted buffers.
        self.flush_delay_seconds = flush_delay_seconds
        self.flush_at = None
        self.flush_pressure = None
        if issued_version is None:
            issued_version = confirmed_version
        if type(issued_version) is not int or not confirmed_version <= issued_version < 2**63:
            raise DataflowError('INVALID_CONTRACT', 'Issued version must retain failed original candidates')
        self.version, self.issued = confirmed_version, issued_version
        self.generation = 0
        self.dirty = False
        self.final = False
        self.failed = False
        self.current = None
        self.last_confirmed = None
        self.lock = threading.RLock()
        self.mutating = 0
        self.group = None
        self._wake = None

    @contextmanager
    def mutation(self, *, changed=None):
        """Protect business state and coalesce actual successful progress.

        An original kernel poll may supply a passive change predicate, checked
        under this same lock after polling. Empty readiness checks must not
        manufacture a new version; input/finish mutations remain unconditional.
        """
        notify = False
        try:
            with self.lock:
                if self.final or self.failed:
                    raise DataflowError('FENCED', 'Finished or failed operator cannot mutate its state',
                        context={'occurrence_id': self.unit['occurrence_id'],
                                 'final': self.final, 'failed': self.failed})
                was_dirty = self.dirty
                self.mutating += 1
                try:
                    yield
                except BaseException as error:
                    if isinstance(error, DataflowError) and error.code == 'CAPACITY_PENDING':
                        self.dirty = True
                    else:
                        self.failed = True
                    raise
                else:
                    if changed is None or changed():
                        if self.generation >= 2**63 - 1:
                            raise DataflowError('BUDGET_EXCEEDED', 'Operator progress generation exhausted')
                        self.generation += 1
                        self.dirty = True
                finally:
                    if self.dirty and self.flush_at is None:
                        self.flush_at = time.monotonic() + self.flush_delay_seconds
                    self.mutating -= 1
                    # The first dirty tail arms its existing deadline. More
                    # small updates need no control wake before that deadline
                    # or pressure. A busy saver/registration already has its
                    # own receipt wake; an admitted capture still needs this
                    # original mutation's eventual safe point.
                    if not self.mutating and self.dirty and not self.failed:
                        task = self.current
                        if self.group is not None:
                            useful = True  # A peer may already need this shared boundary.
                        elif task is None:
                            useful = not was_dirty or OperatorCheckpoints._flush_ready(self)
                        else:
                            useful = (task.state == 'admitted'
                                or task.state == 'registering' and not task.admission_sent)
                        notify = useful and (not was_dirty or self.safe()
                            or self.output_saver is not None and self.output_saver.ready())
        finally:
            if notify and self._wake is not None:
                self._wake()

    def complete(self):
        """Mark a legal final local boundary; it still requires a durable save."""
        changed = False
        with self.lock:
            if self.failed or self.mutating:
                raise DataflowError('FENCED', 'Operator completion is not at its original safe point')
            if not self.final:
                if self.generation >= 2**63 - 1:
                    raise DataflowError('BUDGET_EXCEEDED', 'Operator progress generation exhausted')
                self.generation += 1
                self.final = self.dirty = True
                if self.flush_at is None:
                    self.flush_at = time.monotonic()
                changed = True
        if changed and self._wake is not None:
            self._wake()


class OperatorCheckpoints:
    """Fair local captures sharing one existing Saver and FrameWorkspace.

    ``saved`` is invoked by the control pump after real I/O exit. Waiting for
    upstream confirmation occupies only that unit's bounded save descriptor;
    the physical saver is available to another unit. Dirty progress made while
    saving produces one subsequent candidate after confirmation.
    ``deadline=None`` uses the existing Bounds timeout per capture/save,
    leaving work lifetime to its original executor. A supplied absolute
    deadline additionally limits this controller's entire lifetime.
    """

    def __init__(self, *, saver, workspace, bounds, deadline, saved, wake, register=None):
        self.saver, self.workspace, self.bounds = saver, workspace, bounds
        self.deadline, self.saved, self.wake = deadline, saved, wake
        self.register = register
        self.slots = {}
        self._order = []
        self._cursor = 0
        self._closed = False

    def add(self, slot):
        """Attach a unit already bound to this Worker's current original work."""
        if self._closed or slot.unit_id in self.slots or slot._wake is not None:
            raise DataflowError('FENCED', 'Unit checkpoint lifecycle cannot be rebound')
        if slot.bounds != self.bounds or len(self.slots) >= min(self.bounds.max_nodes, self.bounds.max_pending_events):
            raise DataflowError('BUDGET_EXCEEDED', 'Unit checkpoint table exceeds the original Worker bound')
        self.slots[slot.unit_id] = slot
        self._order.append(slot.unit_id)
        slot._wake = self.wake

    def schedule(self):
        """Capture one original state boundary without waiting for a busy lock."""
        if self._closed or self.saver.busy or not self._order:
            return False
        if self.deadline is not None and time.monotonic() >= self.deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'Operator checkpoint reached its original run deadline')
        if self.workspace.save_occupied:
            # Only an already captured group peer can use these held bytes.
            # Starting another capture still requires the original empty lane.
            return any(slot.group.submit_pending(self) for slot in self.slots.values()
                       if slot.group is not None and slot is slot.group.slots[0])
        for _ in self._order:
            unit_id = self._order[self._cursor]
            self._cursor = (self._cursor + 1) % len(self._order)
            slot = self.slots[unit_id]
            if slot.group is not None:
                if slot is slot.group.slots[0] and slot.group.schedule(self):
                    return True
            elif self._schedule_slot(slot):
                return True
        return False

    def add_group(self, members):
        """Bind one sealed shared-state boundary before any business mutation."""
        from .operator_checkpoint_group import OperatorCheckpointGroup
        slots = tuple(self.slots[member] for member in members)
        OperatorCheckpointGroup(slots)

    def _schedule_slot(self, slot, *, output_only=None):
        if self.register is not None and not self._admit(slot):
            return False
        if not slot.lock.acquire(blocking=False):
            return False
        try:
            if (not slot.dirty or slot.failed or slot.mutating
                    or slot.current is not None and slot.current.state != 'admitted'):
                return False
            if slot.current is None and not self._flush_ready(slot):
                return False
            output_only = (not slot.safe() or slot.capture_ready is not None
                and not slot.capture_ready()) if output_only is None else output_only
            if output_only and (slot.output_saver is None or not slot.output_saver.ready()):
                return False
            task = slot.current
            if task is None:
                task = self._new_candidate(slot)
            if (task.retry_at > time.monotonic() and task.generation == slot.generation
                    and task.retry_workspace_generation == self.workspace.queue_capacity()[0]):
                return False
            candidate, candidate_id = task.candidate, task.candidate_id
            if task.generation != slot.generation and task.handle is None:
                # A previously untransferred capture is now a different
                # legal local boundary. Long business work between them
                # must not consume the next encoding/I/O timeout.
                task.capture_started = False
            task.generation = slot.generation
            owner = task.saving_owner = slot.output_saver if output_only else slot
            task.output_only = output_only
            transferred = False
            if not task.capture_started:
                task.deadline = self._operation_deadline()
                task.capture_started = True
            if time.monotonic() >= task.deadline:
                raise DataflowError('DEADLINE_EXCEEDED', 'Operator capture exceeded its original operation deadline')
            try:
                # Snapshot uses the saver workspace while its physical I/O
                # slot is idle. The business thread retains its own peak.
                with self.workspace.save_scope(key=candidate_id,
                        retained_roots=lambda: task.handle is not None):
                    try:
                        self.workspace.claim('save', slot.capture_bytes)
                        task.handle = owner.capture(candidate)
                        self._hold_capture(task)
                    except BaseException as error:
                        from .snapshot import _clear_error_stacks
                        _clear_error_stacks(error)
                        raise
                # Immutable capture ownership is now explicit. No physical
                # writer exists yet; the capture's transient codec exited.
                self.workspace.release_save_roots(candidate_id)
                if owner.accept_capture is not None:
                    # Only admitted immutable material may replace live
                    # delta ownership. Once transfer begins, a failure is
                    # fatal to this attempt, even if labelled capacity.
                    transferred = True
                    owner.accept_capture(task.handle)
                self.saver.submit(task, operation=self._persist)
            except BaseException as error:
                from .snapshot import _clear_error_stacks
                _clear_error_stacks(error)
                transient = not transferred and isinstance(error, DataflowError) and error.code == 'CAPACITY_PENDING'
                slot.failed |= not transient
                if task.handle is not None:
                    try:
                        owner.close_capture(task.handle)
                    except BaseException:
                        slot.failed = True
                        raise
                    task.handle = None
                self.workspace.release_capture(candidate_id)
                self.workspace.release_save_roots(candidate_id)
                # A registered candidate cannot be silently discarded on
                # temporary capture pressure or replaced by a new version.
                if self.register is None:
                    slot.current = None
                if transient:
                    # Ignore this failed attempt's own release wake. A
                    # real business/workspace change can retry immediately;
                    # otherwise the same candidate waits a bounded delay.
                    task.retry_at = time.monotonic() + .05
                    task.retry_workspace_generation = self.workspace.queue_capacity()[0]
                    return False
                raise
            slot.issued = candidate['version']
            if not output_only:
                slot.dirty = False
                slot.flush_at = None
            task.state = 'output_saving' if output_only else 'saving'
            task.retry_at = 0
            return True
        finally:
            slot.lock.release()

    def next_wakeup(self):
        """Expose dirty-tail flush and capture retries to the existing pump."""
        if self._closed:
            return None
        due = None
        for slot in self.slots.values():
            task = slot.current
            if not slot.failed and slot.dirty and task is None and slot.flush_at is not None:
                # An expired deadline cannot make an unsafe continuation spin.
                # Its real safe-point/pressure notification can wake us sooner.
                value = max(slot.flush_at, time.monotonic() + .05)
                due = value if due is None else min(due, value)
            elif not slot.failed and task is not None and task.state == 'admitted' and task.retry_at:
                value = min(task.deadline, task.retry_at)
                due = value if due is None else min(due, value)
            elif not slot.failed and task is not None and task.state in ('saving', 'output_saving'):
                due = task.deadline if due is None else min(due, task.deadline)
        return due

    def waiting_for_memory(self):
        """Observe original capture retries without a business lock or queue.

        Buffered tails, RPCs and active writers already own their deadline or
        receipt wake. Only a capture rejected by temporary capacity can use a
        business workspace return. A racing rejection keeps its existing retry
        deadline, so this passive observation cannot lose its next attempt.
        """
        return not self._closed and any(task is not None and task.state == 'admitted' and task.retry_at
            for slot in self.slots.values() if not slot.failed for task in (slot.current,))

    @staticmethod
    def _flush_ready(slot):
        # Called under the original local mutation lock, before registration.
        # The oldest dirty deadline never slides when more rows arrive.
        return (slot.dirty and (slot.final or not slot.flush_delay_seconds or slot.flush_at is None
            or time.monotonic() >= slot.flush_at
            or slot.flush_pressure is not None and slot.flush_pressure()))

    def _operation_deadline(self):
        deadline = time.monotonic() + self.bounds.timeout_ms / 1000
        return deadline if self.deadline is None else min(deadline, self.deadline)

    def _new_candidate(self, slot, *, version=None):
        candidate = decode_operator_candidate(dict(schema=CANDIDATE_SCHEMA, unit=thaw_json(slot.unit),
            version=slot.issued + 1 if version is None else version, expected_version=slot.version, origin=slot.origin), bounds=self.bounds)
        task = _Save(slot, candidate, operator_candidate_id(candidate, bounds=self.bounds),
                     slot.generation, self._operation_deadline())
        slot.current = task
        return task

    def _admit(self, slot):
        # register enqueues an original control message; it never does a
        # blocking RPC. Even that enqueue occurs outside the business lock.
        if not slot.lock.acquire(blocking=False):
            return False
        try:
            if slot.failed or not slot.dirty:
                return False
            task = slot.current
            if task is None:
                if not self._flush_ready(slot):
                    return False
                if not slot.safe() and (slot.output_saver is None or not slot.output_saver.ready()):
                    return False
                task = self._new_candidate(slot)
                slot.issued = task.candidate['version']
                task.state = 'registering'
            if task.state == 'admitted':
                return True
            if task.state != 'registering' or task.admission_sent:
                return False
        finally:
            slot.lock.release()
        try:
            self.register(task.candidate)
        except DataflowError as error:
            if error.code != 'CAPACITY_PENDING':
                raise
            return False
        task.admission_sent = True
        return False

    def registered(self, candidate):
        """Accept original admission, or return False while this unit is busy."""
        candidate = decode_operator_candidate(candidate, bounds=self.bounds)
        slot = self.slots.get(operator_unit_id(candidate['unit'], bounds=self.bounds))
        if slot is None:
            raise DataflowError('FENCED', 'Registration names another original unit')
        if not slot.lock.acquire(blocking=False):
            return False
        try:
            task = slot.current
            if task is None:
                if candidate == slot.last_confirmed:
                    return True
                raise DataflowError('FENCED', 'Registration has no original local candidate')
            if task.candidate != candidate or task.state not in (
                    'registering', 'admitted', 'captured', 'saving', 'saved', 'output_saving', 'output_saved'):
                raise DataflowError('FENCED', 'Registration differs from its original candidate')
            if task.state == 'registering':
                task.state = 'admitted'
        finally:
            slot.lock.release()
        self.wake()
        return True

    def _hold_capture(self, task):
        """Keep the original frozen body's peak, including its metadata room."""
        maximum = task.slot.capture_bytes
        # Output-only saves retain their original full result-transfer window
        # until poll adopts the saved descriptors. Full snapshots may narrow
        # only their already frozen output/image bodies, never codec metadata.
        holding = maximum if task.output_only else getattr(task.handle, 'capture_bytes', maximum)
        actual = getattr(task.handle, 'retained_bytes', None)
        if (type(holding) is not int or not 0 < holding <= maximum
                or actual is not None and (type(actual) is not int or not 0 <= actual <= holding)):
            label = 'Shared' if task.slot.group is not None else 'Operator'
            raise DataflowError('BUDGET_EXCEEDED', label + ' capture exceeds its sealed holding proof')
        self.workspace.hold_capture(task.candidate_id, holding, from_save=True)

    def _persist(self, task):
        from .snapshot import _clear_error_stacks
        try:
            with self.workspace.save_scope(key=task.candidate_id,
                    retained_roots=lambda: task.handle is not None):
                try:
                    result = task.saving_owner.persist(task.handle, candidate=task.candidate, deadline=task.deadline)
                except BaseException as error:
                    _clear_error_stacks(error)
                    raise
        finally:
            # A failing close keeps handle/capture and its save workspace held.
            # Cleanup must retry after actual writer exit, never on a timer.
            task.saving_owner.close_capture(task.handle)
            task.handle = None
            if not task.output_only:
                self.workspace.release_capture(task.candidate_id)
            self.workspace.release_save_roots(task.candidate_id)
        # Measure the actual operation, not when the control pump next observes
        # its receipt. A busy pump must not turn a timely write into a timeout.
        if time.monotonic() >= task.deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'Operator save completed after its original operation deadline')
        return result

    def poll(self):
        """Consume physical save exit before reporting durable material to 13."""
        completion = self.saver.take_completed()
        if completion is not None:
            task, result, error = completion
            if not isinstance(task, _Save) or task.slot.current is not task:
                raise DataflowError('FENCED', 'Operator saver returned another capture owner')
            task.result, task.error = result, error
            task.state = 'failed' if error is not None else 'output_saved' if task.output_only else 'saved'
            if error is not None:
                task.slot.failed = True
                raise error
        for slot in self.slots.values():
            task = slot.current
            if (task is not None and task.state in ('saving', 'output_saving')
                    and time.monotonic() >= task.deadline):
                raise DataflowError('DEADLINE_EXCEEDED', 'Operator save exceeded its original operation deadline')
            if task is not None and task.state == 'output_saved':
                # Only this control pump owns staged descriptors. This pure
                # transfer does not touch the live buffer/kernel or acquire a
                # business lock. Its fixed metadata hold replaces the saved
                # result's capture hold before another unit uses the Saver.
                try:
                    task.saving_owner.saved(task.result, candidate=task.candidate)
                    task.result = task.saving_owner = None
                    self.workspace.release_capture(task.candidate_id)
                    task.state = 'admitted'
                    task.capture_started = False
                    self.wake()
                except BaseException:
                    slot.failed = True
                    raise
                return True
            if task is not None and task.state == 'saved' and not task.notified:
                try:
                    self.saved(task.candidate, task.result)
                except DataflowError as error:
                    if error.code == 'CAPACITY_PENDING':
                        continue
                    raise
                task.notified = True
                return True
        return completion is not None

    def confirm(self, candidate):
        """Install 13/15's receipt, or return False while this unit is busy."""
        candidate = decode_operator_candidate(candidate, bounds=self.bounds)
        unit_id = operator_unit_id(candidate['unit'], bounds=self.bounds)
        slot = self.slots.get(unit_id)
        if slot is None:
            raise DataflowError('FENCED', 'Confirmation names another original unit')
        if not slot.lock.acquire(blocking=False):
            return False
        try:
            task = slot.current
            if task is None:
                if candidate == slot.last_confirmed:
                    return True
                raise DataflowError('FENCED', 'Confirmation has no original local candidate')
            if (task.candidate != candidate or task.state != 'saved' or task.handle is not None):
                raise DataflowError('FENCED', 'Confirmation precedes original save exit or changed its binding')
            if slot.on_confirm is not None:
                try:
                    slot.on_confirm(candidate, task.result)
                except BaseException:
                    slot.failed = True
                    raise
            slot.version = candidate['version']
            slot.last_confirmed = candidate
            slot.current = None
        finally:
            slot.lock.release()
        self.wake()
        return True

    def stop(self, *, deadline):
        """Close admission and join real I/O before releasing failed captures."""
        self._closed = True
        self.saver.stop(deadline=deadline if self.deadline is None else min(deadline, self.deadline))
        for slot in self.slots.values():
            task = slot.current
            if task is not None and task.handle is not None:
                task.saving_owner.close_capture(task.handle)
                task.handle = None
                self.workspace.release_capture(task.candidate_id)
                if self.workspace.owns_save_roots(task.candidate_id):
                    self.workspace.release_save_roots(task.candidate_id)
            if task is not None and task.output_only:
                task.result = None
                self.workspace.release_capture(task.candidate_id)
