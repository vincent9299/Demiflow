"""One physical allocation owns child trees; work only borrows narrow ports."""
import asyncio
import math
import time
from dataclasses import dataclass
from functools import wraps
from threading import RLock

from ..contracts.dataflow_errors import DataflowError
from .instance_control import OWNER_BYTES, MEMBER_BYTES


def _synchronized(method):
    @wraps(method)
    def call(self, *args, **kwargs):
        with getattr(self, 'owner', self)._lock:
            return method(self, *args, **kwargs)
    return call


@dataclass(frozen=True)
class _WorkBinding:
    work: object
    epoch: int
    journal: object


class ProcessOwner:
    """Retain the original allocation's children and actual IO accounting.

    bind_work returns a bounded work view, never another cleanup authority.
    poll_retired removes only physically closed, durably retired members.
    close attempts every independent member and retains all unknown results.
    """
    def __init__(self, *, assignment, constants, journal, check_stop, file_slots, control_memory, graph=None):
        self.assignment, self.constants, self.journal = assignment, constants, journal
        self.check_stop, self.file_slots, self.control_memory = check_stop, file_slots, control_memory
        self._lock = RLock()
        self._members = {}
        self._member_holds = {}
        self._launch_slots = {}
        self._limits = None
        if graph is not None:
            from .instance_control import lifecycle_limits
            self._limits = lifecycle_limits(graph, assignment.stages, bounds=assignment.bounds)
            if self._limits is None:
                raise DataflowError('UNSUPPORTED_CAPABILITY', 'Original instance child inventory is unknown')
        elif getattr(assignment, 'physical_binding', None) is not None:
            raise DataflowError('INVALID_CONTRACT', 'Composed instance processes require the original sealed graph')
        self._instance_hold = control_memory(OWNER_BYTES, owner='physical-process-owner')
        self._instance_hold.__enter__()
        self._work = None
        self._closing = False
        self._deadline = None

    @_synchronized
    def bind_work(self, work, *, assignment_epoch):
        """Borrow this instance after its original journal admits the same work."""
        if self._closing:
            raise DataflowError('FENCED', 'Physical process owner is retiring')
        stage = next((s for s in self.assignment.stages if s.stage_id == work.stage_id), None)
        if (stage is None or work.partition_id not in stage.partitions
                or work.partition_id not in self.assignment.lease.partition_ids
                or type(assignment_epoch) is not int or not 0 < assignment_epoch < 2**63):
            raise DataflowError('FENCED', 'Process work differs from its original physical assignment')
        old = self._work
        if old is not None:
            if (old.binding.work, old.binding.epoch) == (work, assignment_epoch):
                return old
            if assignment_epoch <= old.binding.epoch:
                raise DataflowError('FENCED', 'Process work changed an original or retired epoch')
        self.poll_retired()
        self.check_stop()
        journal = self.journal.bind_work(work, assignment_epoch=assignment_epoch)
        self._work = _WorkProcesses(self, _WorkBinding(work, assignment_epoch, journal), frozenset(stage.occurrences))
        return self._work

    @_synchronized
    def _check(self, binding):
        if self._closing or self._work is None or self._work.binding is not binding:
            raise DataflowError('FENCED', 'Child operation lost its original current work')
        self.check_stop()
        binding.journal.check_grant()

    @_synchronized
    def _new(self, port):
        from .managed_http_child import _OwnedProcessControl
        self._check(port.binding)
        self.poll_retired()
        if len(self._members) >= self.assignment.bounds.max_pending_events:
            raise DataflowError('CAPACITY_PENDING', 'Original physical child inventory is full', retryable=True)
        if self._limits is not None:
            count = sum(item['count'] for item in self._limits.get(port.occurrence, ()))
            used = sum(control._occurrence == port.occurrence for control in self._members.values())
            if used >= count:
                raise DataflowError('CAPACITY_PENDING', 'Original sealed child lifecycle inventory is full', retryable=True)
        held = self.control_memory(MEMBER_BYTES, owner='physical-process-member')
        held.__enter__()
        try:
            control = _OwnedProcessControl(constants=self.constants, occurrence_id=port.occurrence,
                check=lambda: self._check(port.binding), assignment=self.assignment, journal=port.binding.journal,
                file_slots=self.file_slots, control_memory=self.control_memory)
        except BaseException:
            held.__exit__(None, None, None)
            raise
        control._instance_owner = self
        control._process_binding = port.binding
        self._members[control._intent] = control
        self._member_holds[control._intent] = held
        return control

    @_synchronized
    def admit_launch(self, control, *, limit, inherited_files):
        """Match this exact child to10's sealed lifecycle before physical IO."""
        if self._members.get(control._intent) is not control:
            raise DataflowError('FENCED', 'Child launch lost its original physical controller')
        if self._limits is None:  # Historical uncomposed local controller.
            return
        prior = self._launch_slots.get(control._intent)
        if prior is not None:
            if prior[2:] != (limit, inherited_files):
                raise DataflowError('FENCED', 'Child retry changed its original IPC declaration')
            return
        declarations = self._limits.get(control._occurrence, ())
        candidates = sorted(enumerate(declarations), key=lambda pair: (
            pair[1]['ipc_limit'], pair[1]['inherited_files']))
        for index, item in candidates:
            used = sum(value[:2] == (control._occurrence, index) for value in self._launch_slots.values())
            if used < item['count'] and limit <= item['ipc_limit'] and inherited_files <= item['inherited_files']:
                self._launch_slots[control._intent] = (control._occurrence, index, limit, inherited_files)
                return
        raise DataflowError('BUDGET_EXCEEDED', 'Child launch exceeds the original sealed IPC inventory')

    @_synchronized
    def poll_retired(self):
        """Return the count removed after actual close and durable retirement ACK.

        No signal, IO, work completion or parent-death inference occurs here.
        Unstarted controls from a former work can be revoked without a birth.
        """
        retired = []
        for key, control in self._members.items():
            process = control._process
            borrowed = (not self._closing and self._work is not None and any(
                port._control is control and not port._released for port in self._work._ports.values()))
            if process is not None and process._closed and process._retired and not borrowed:
                retired.append(key)
            elif (process is None and not control._intent_recorded
                  and (not borrowed or self._work is None or control._process_binding is not self._work.binding)):
                control._started = True
                retired.append(key)
        for key in retired:
            del self._members[key]
            self._launch_slots.pop(key, None)
            self._member_holds.pop(key).__exit__(None, None, None)
        return len(retired)

    async def close(self, *, shutdown_timeout_s):
        """Drain all original trees under one retained deadline; keep failures."""
        if (type(shutdown_timeout_s) not in (int, float) or not math.isfinite(shutdown_timeout_s)
                or shutdown_timeout_s <= 0):
            raise DataflowError('INVALID_CONTRACT', 'Physical child close needs a finite duration')
        with self._lock:
            if self._deadline is None:
                self._deadline = time.monotonic() + shutdown_timeout_s
            self._closing = True
            members = tuple(self._members.values())
        remaining = max(.000001, self._deadline-time.monotonic())
        results = await asyncio.gather(*(member.close(None, shutdown_timeout_s=remaining)
                                        for member in members), return_exceptions=True)
        # A control whose creation never entered is also permanently revoked by
        # this physical close; a previously uncertain creation is never dropped.
        for member in members:
            if member._process is None:
                member._started = True
                self._members.pop(member._intent, None)
                self._member_holds.pop(member._intent).__exit__(None, None, None)
        self.poll_retired()
        failures = [result for result in results if isinstance(result, BaseException)]
        if failures:
            raise BaseExceptionGroup('Original child cleanup remains unconfirmed', failures)
        if not self._members and self._instance_hold is not None:
            self._instance_hold.__exit__(None, None, None)
            self._instance_hold = None


class _WorkProcesses:
    def __init__(self, owner, binding, occurrences):
        self.owner, self.binding, self.occurrences = owner, binding, occurrences
        self._ports = {}
        self._next_port = 0

    @_synchronized
    def operator(self, occurrence_id):
        """Borrow one child lifecycle of an occurrence on this physical owner.

        Multiple children of one operator require distinct intents (for
        example its HTTP sender and isolated browser). Retry the returned
        port to retain one lifecycle; another borrow is a distinct child.
        """
        self.owner._check(self.binding)
        if occurrence_id not in self.occurrences:
            raise DataflowError('FENCED', 'Process occurrence is outside its original work')
        self._ports = {key: port for key, port in self._ports.items() if not port._released}
        if len(self._ports) >= self.owner.assignment.bounds.max_pending_events:
            raise DataflowError('CAPACITY_PENDING', 'Original work process port window is full', retryable=True)
        if self.owner._limits is not None:
            count = sum(item['count'] for item in self.owner._limits.get(occurrence_id, ()))
            if sum(port.occurrence == occurrence_id for port in self._ports.values()) >= count:
                raise DataflowError('CAPACITY_PENDING', 'Original sealed child borrow inventory is full', retryable=True)
        self._next_port += 1
        port = _ProcessPort(self.owner, self.binding, occurrence_id)
        self._ports[self._next_port] = port
        return port


class _ProcessPort:
    """A bounded work borrow; the controller and sender stay with the instance."""
    def __init__(self, owner, binding, occurrence):
        self.owner, self.binding, self.occurrence = owner, binding, occurrence
        self._control = None
        self._released = False

    @_synchronized
    def _controller(self):
        self.owner._check(self.binding)
        if self._released:
            raise DataflowError('FENCED', 'Original process borrow has already retired')
        if self._control is None:
            self._control = self.owner._new(self)
        return self._control

    def device_binding(self):
        from .managed_http_child import _device_binding
        return _device_binding(self.owner.constants, self.occurrence,
                               lambda: self.owner._check(self.binding), self.owner.assignment)

    def ipc_requirements(self, *, limit):
        from .guarded_process import requirements
        return requirements(limit)

    def spawn(self, command, **kwargs):
        return self._controller().spawn(command, **kwargs)

    async def spawn_ipc(self, command, **kwargs):
        return await self._controller().spawn_ipc(command, **kwargs)

    @_synchronized
    def _bind_existing(self, process, *, deadline):
        self.owner._check(self.binding)
        if self._released:
            raise DataflowError('FENCED', 'Original process borrow has already retired')
        control = process._control_owner
        if (getattr(control, '_instance_owner', None) is not self.owner
                or control._occurrence != self.occurrence
                or self.owner._members.get(control._intent) is not control
                or self._control not in (None, control)):
            raise DataflowError('FENCED', 'Rebind must retain the same original controller and sender')
        control._bind_existing(process, deadline=deadline, journal=self.binding.journal,
                               check=lambda: self.owner._check(self.binding))
        control._process_binding = self.binding
        self._control = control

    async def close(self, process, *, shutdown_timeout_s):
        if self._control is None:
            if process is not None:
                raise DataflowError('FENCED', 'Work port does not own this original child')
            self._released = True  # Cancellation before any controller/intent exists.
            return
        await self._control.close(process, shutdown_timeout_s=shutdown_timeout_s)
        self._released = True
        self.owner.poll_retired()
