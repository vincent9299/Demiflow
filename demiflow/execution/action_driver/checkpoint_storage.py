"""Original driver orchestration for one generation's physical storage pause.

This owns no reclamation authority. 09/14 report real quiescence, 15 checks the
original generation and participants, and 14 performs its original collector.
The same control pump remains alive throughout pause and resume.
"""
import secrets
import time

from ..contracts.checkpoint_storage_control import decode_checkpoint_storage_event
from ..contracts.dataflow_errors import DataflowError
from ..contracts.recovery_contract import identity


class StoragePauseRound:
    def __init__(self, execution, generation):
        self.execution = execution
        control = getattr(execution, '_control_residency', None)
        if control is not None:
            # Original identity/command/receipt tables coexist through resume.
            # Reserve their closed representation before recording the pause.
            control.reserve_retained((generation, tuple(execution._scheduler.leases.values())), copies=12)
        self.generation = generation
        self.pause_id = identity(['checkpoint-storage-pause', execution._run_id(),
            execution._action.action_id, execution._attempt(), secrets.token_hex(16)])
        self.deadline = time.monotonic() + execution._policy.control_timeout_ms / 1000
        self.commands, self.sent, self.resume_sent = {}, set(), set()
        self.resume_commands = None
        self.quiesced, self.resumed = set(), set()
        self.driver_started = self.driver_quiesced = self.driver_resumed = False
        self.resuming = self.complete = False
        self.invalidated = False
        self.failure = None
        self.result = None
        owners = []
        for allocation, endpoint in execution._endpoints.items():
            if endpoint.closed():
                continue
            lease = execution._scheduler.leases.get(allocation)
            if lease is None:
                raise DataflowError('FENCED', 'Storage user has no original physical lease')
            work, epoch = endpoint.logical_worker_identity[1] or (None, None)
            owners.append((lease, work, epoch))
        self.bindings = execution._services.journal_service.checkpoint_storage_bindings(tuple(owners))
        for allocation, boot, work, epoch, revision in self.bindings:
            self.commands[allocation] = dict(kind='checkpoint_storage_pause', pause_id=self.pause_id,
                work_id=work, assignment_epoch=epoch, expected_revision=generation['revision'],
                confirmed_commit_id=generation['confirmed_commit_id'],
                deadline_ms=execution._policy.control_timeout_ms)
        execution._action.context.journal.begin_checkpoint_storage_pause(execution._fence(),
            execution._action.action_id, pause_id=self.pause_id, expected_revision=generation['revision'],
            confirmed_commit_id=generation['confirmed_commit_id'], bindings=self.bindings,
            bounds=execution._bounds)

    def control_state(self):
        """Keep original pause/resume commands and receipts on driver budget."""
        return (self.generation, self.pause_id, self.bindings, self.commands,
                self.sent, self.resume_sent, self.resume_commands,
                self.quiesced, self.resumed, self.result)

    def abort(self, failure=None):
        from .dataflow import _retain_cleanup_error
        if failure is not None:
            self.failure = _retain_cleanup_error(self.failure, failure)
        self.resuming = True

    def dispatch_pause(self):
        """Send before another event poll can replace the original work view."""
        from .dataflow import _retain_cleanup_error
        failure = None
        for allocation, command in self.commands.items():
            if allocation not in self.sent:
                try:
                    self.execution._endpoints[allocation].request_checkpoint_storage(command)
                    self.sent.add(allocation)
                except BaseException as exc:
                    failure = _retain_cleanup_error(failure, exc)
        if failure is not None:
            self.abort(failure)
            raise failure

    def observe(self, event):
        e = self.execution
        facts = decode_checkpoint_storage_event(event, bounds=e._bounds)
        if facts['pause_id'] != self.pause_id or event.allocation_id not in self.commands:
            raise DataflowError('FENCED', 'Storage observation has no original driver pause')
        try:
            e._services.journal_service.record_checkpoint_storage_event(event)
        except DataflowError as exc:
            if event.kind != 'checkpoint_storage_quiesced' or exc.code != 'FENCED':
                raise
            # Natural work release may change its revision while the physical
            # pause is in flight. Such an observation cannot authorize GC.
            # Resume the same original birth, then freeze a new participant set.
            self.invalidated = True
            self.abort()
            return
        if event.kind == 'checkpoint_storage_quiesced':
            self.quiesced.add(event.allocation_id)
        else:
            e._endpoints[event.allocation_id].acknowledge_checkpoint_storage_resumed(event)
            self.resumed.add(event.allocation_id)

    def _driver_pause(self):
        if self.driver_quiesced:
            return True
        e = self.execution
        self.driver_started = True
        try:
            facts = e._store.pause_checkpoint_storage(self.pause_id)
        except DataflowError as exc:
            if exc.code == 'CAPACITY_PENDING':
                return False
            raise
        e._action.context.journal.record_checkpoint_storage_pause(e._fence(), e._action.action_id,
            pause_id=self.pause_id, binding=None, facts=facts, bounds=e._bounds)
        self.driver_quiesced = True
        return True

    def advance(self):
        if self.complete:
            return
        from .dataflow import _retain_cleanup_error
        e = self.execution
        failure = None
        if time.monotonic() >= self.deadline:
            self.abort(DataflowError('DEADLINE_EXCEEDED', 'Original checkpoint storage pause exceeded its deadline'))
        # A participant whose send failed remains explicitly outstanding. It
        # never disappears from the purpose or contributes synthetic evidence.
        try:
            self.dispatch_pause()
        except BaseException as exc:
            # Keep the original uncertain participant, but still resume every
            # sibling and the driver's actual store on this cleanup turn.
            failure = exc
        if not self.resuming:
            if self.quiesced != self.commands.keys():
                return
            try:
                if not self._driver_pause():
                    return
                from ..storage.gc import collect_retired_checkpoint_material
                self.result = collect_retired_checkpoint_material(e._action,
                    pause_id=self.pause_id, bounds=e._bounds)
                # Actual physical removal and original accounting precede a
                # new P reservation. A retired role alone is never capacity.
                available = e._action.context.journal.ensure_checkpoint_plan_capacity(e._fence(),
                    e._action.action_id, physical_digest=e._physical.plan_id)
                if not available and self.result['removed'] and not self.result['blocked']:
                    return  # Next bounded collector page on the same pause.
            except BaseException as exc:
                self.abort(exc)
            self.resuming = True
        if self.resume_commands is None:
            remaining = max(1, int((self.deadline - time.monotonic()) * 1000))
            self.resume_commands = {allocation: {**command, 'kind': 'checkpoint_storage_resume',
                'deadline_ms': min(command['deadline_ms'], remaining)}
                for allocation, command in self.commands.items()}
        for allocation, command in self.resume_commands.items():
            if allocation not in self.resume_sent:
                try:
                    e._endpoints[allocation].request_checkpoint_storage(command)
                    self.resume_sent.add(allocation)
                except BaseException as exc:
                    failure = _retain_cleanup_error(failure, exc)
        if not self.driver_resumed:
            try:
                self._resume_driver()
            except BaseException as exc:
                failure = _retain_cleanup_error(failure, exc)
        self.complete = self.driver_resumed and self.resumed == self.commands.keys()
        if failure is not None:
            self.abort(failure)
            raise failure

    def _resume_driver(self):
        """Resume this original store independently of other physical owners."""
        e = self.execution
        if not self.driver_resumed:
            # Even an abort before the driver yields obtains the real pair of
            # 14 observations; an empty caller-created receipt is not accepted.
            if not self.driver_started:
                self.driver_started = True
                try:
                    e._store.pause_checkpoint_storage(self.pause_id)
                except DataflowError as exc:
                    if exc.code != 'CAPACITY_PENDING':
                        raise
            try:
                facts = e._store.resume_checkpoint_storage(self.pause_id)
            except (BlockingIOError, DataflowError) as exc:
                if isinstance(exc, DataflowError) and exc.code != 'CAPACITY_PENDING':
                    raise
                return
            e._action.context.journal.end_checkpoint_storage_pause(e._fence(), e._action.action_id,
                pause_id=self.pause_id, binding=None, facts=facts, bounds=e._bounds)
            self.driver_resumed = True
