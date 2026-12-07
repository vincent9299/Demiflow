"""One local atomic capture boundary for an actual shared mutable owner.

Only the original control pump calls schedule. Member mutations use the same
short lock; immutable captures use the existing serial Saver and per-unit
messages. No additional thread, service, round or global checkpoint exists.
"""
import time

from ..contracts.dataflow_errors import DataflowError


class OperatorCheckpointGroup:
    def __init__(self, slots):
        if (len(slots) < 2 or len({slot.unit_id for slot in slots}) != len(slots)
                or any(slot.group is not None or slot.current is not None or slot.dirty for slot in slots)
                or any(slot.origin != slots[0].origin for slot in slots)
                or len({slot.version for slot in slots}) != 1):
            raise DataflowError('FENCED', 'Shared capture requires one original work and atomic restored version')
        self.slots = slots
        self.unit_ids = frozenset(slot.unit_id for slot in slots)
        self.waiting = False
        self.lock = slots[0].lock
        for slot in slots:
            slot.lock, slot.group = self.lock, self

    def submit_pending(self, controller):
        for slot in self.slots:
            task = slot.current
            if (not slot.failed and task is not None and task.state == 'captured'
                    and controller.workspace.can_save_capture(task.candidate_id)):
                self._submit(controller, task)
                return True
        return False

    def schedule(self, controller):
        if not self.lock.acquire(blocking=False):
            return False
        try:
            if any(slot.failed or slot.mutating for slot in self.slots):
                return False
            # A group's frozen captures are written serially while business
            # advances. Keep every handle charged until its actual writer exits.
            for slot in self.slots:
                task = slot.current
                if task is not None and task.state == 'captured':
                    self._submit(controller, task)
                    return True
            if any(slot.current is not None and slot.current.state in ('saving', 'saved')
                   for slot in self.slots):
                return False
            if all(slot.current is None for slot in self.slots):
                if not any(controller._flush_ready(slot) for slot in self.slots):
                    return False
                if len({slot.version for slot in self.slots}) != 1:
                    raise DataflowError('FENCED', 'Shared owner lost its atomic confirmed version')
                version = max(slot.issued for slot in self.slots) + 1
                for slot in self.slots:
                    task = controller._new_candidate(slot, version=version)
                    slot.issued, slot.dirty = version, True
                    task.state = 'registering' if controller.register is not None else 'admitted'
        finally:
            self.lock.release()
        if controller.register is not None:
            for slot in self.slots:
                controller._admit(slot)
        if not self.lock.acquire(blocking=False):
            return False
        try:
            if any(slot.current is None or slot.current.state != 'admitted' for slot in self.slots):
                return False
            self.waiting = True
            if any(not slot.safe() for slot in self.slots):
                # A live continuation can hand off its bounded output without
                # pretending that this is a recoverable shared state image.
                for slot in self.slots:
                    if slot.output_saver is not None and slot.output_saver.ready():
                        return controller._schedule_slot(slot, output_only=True)
                return False
            if any(task.retry_at > time.monotonic() and task.generation == slot.generation
                   and task.retry_workspace_generation == controller.workspace.queue_capacity()[0]
                   for slot in self.slots if (task := slot.current) is not None):
                return False
            return self._capture(controller)
        finally:
            self.lock.release()

    def _capture(self, controller):
        workspace = controller.workspace
        transferred = False
        try:
            for slot in self.slots:
                task = slot.current
                task.generation = slot.generation
                task.deadline = controller._operation_deadline()
                task.capture_started = True
                task.saving_owner, task.output_only = slot, False
                with workspace.save_scope(key=task.candidate_id,
                        retained_roots=lambda: task.handle is not None):
                    workspace.claim('save', slot.capture_bytes)
                    task.handle = slot.capture(task.candidate)
                    actual = getattr(task.handle, 'retained_bytes', None)
                    if actual is not None and (type(actual) is not int or not 0 <= actual <= slot.capture_bytes):
                        raise DataflowError('BUDGET_EXCEEDED', 'Shared capture exceeds its original member proof')
                    workspace.hold_capture(task.candidate_id, slot.capture_bytes, from_save=True)
                workspace.release_save_roots(task.candidate_id)
            # No live output is detached until every image was captured under
            # the same lock. A failure after transfer is fatal to this attempt.
            transferred = True
            for slot in self.slots:
                task = slot.current
                if slot.accept_capture is not None:
                    slot.accept_capture(task.handle)
                task.state, task.retry_at = 'captured', 0
                slot.dirty = False
                slot.flush_at = None
            self.waiting = False
            self._submit(controller, self.slots[0].current)
            return True
        except BaseException as error:
            from .snapshot import _clear_error_stacks
            _clear_error_stacks(error)
            failed_task = task
            transient = not transferred and isinstance(error, DataflowError) and error.code == 'CAPACITY_PENDING'
            for slot in self.slots:
                task = slot.current
                slot.failed |= not transient
                if task.handle is not None:
                    try:
                        slot.close_capture(task.handle)
                    except BaseException:
                        slot.failed = True
                        raise
                    task.handle = None
                workspace.release_capture(task.candidate_id)
            workspace.release_save_roots(failed_task.candidate_id)
            if not transient:
                raise
            for slot in self.slots:
                task = slot.current
                task.retry_at = time.monotonic() + .05
                task.retry_workspace_generation = workspace.queue_capacity()[0]
            return False

    @staticmethod
    def _submit(controller, task):
        # Waiting behind another group member's physical writer does not spend
        # this member's original I/O timeout before its I/O even begins.
        task.deadline = controller._operation_deadline()
        controller.saver.submit(task, operation=controller._persist)
        task.state = 'saving'
