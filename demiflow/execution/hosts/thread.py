"""Same-process host for the original worker shell, with real exit evidence.

Only the host transport differs from Local process/Ray. Business execution,
resource grants, control protocol, journal RPC and snapshots remain unchanged.
"""
from concurrent.futures import Future, TimeoutError
from contextvars import Context, copy_context
from queue import Queue, Full
import os
import sys
import threading
import time

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.hosts.endpoints import _EndpointBase, _startup_deadline, _startup_remaining
from demiflow.execution.worker.runtime import validate_worker_launch


def _member_pending(thread):
    # Registration precedes start at some call sites. Only a started, finished
    # thread proves exit; an unstarted member can still execute in this unit.
    return thread.ident is None or thread.is_alive()


class _ThreadUnit:
    def __init__(self, launch, *, spec_hash, envelope, context=None,
                 unit_fd=None, envelope_path=None, autostart=True):
        from demiflow.resources.contracts import decode_allocation_envelope
        self.launch = launch
        self.spec_hash = spec_hash
        self.envelope = decode_allocation_envelope(envelope)
        self.host = None
        self.ready = Future()
        self.commands = Queue(maxsize=launch['dataflow_v3']['bounds']['max_pending_events'])
        self.owned = set()
        self.owned_lock = threading.Lock()
        self.cleanup_error = None
        self._close_future = None
        self._stop_sent = False
        self.unit_fd = unit_fd
        self.envelope_path = envelope_path
        info = None if unit_fd is None else os.fstat(unit_fd)
        self.unit_identity = None if info is None else (info.st_dev, info.st_ino)
        self.thread = threading.Thread(target=(context or Context()).run, args=(self._run,),
                                       name='demiflow-thread-host', daemon=True)
        if autostart:
            self.thread.start()

    def _track(self, thread):
        with self.owned_lock:
            # Dead threads have positive exit evidence and need not accumulate
            # across task/actor rotations inside one long-lived allocation.
            self.owned = {t for t in self.owned if _member_pending(t)}
            self.owned.add(thread)

    def _run(self):
        from demiflow.resources.capacity import allocation_envelope
        from demiflow.execution.hosts.dataflow_worker_host import HostedDataflowWorker
        try:
            with allocation_envelope(self.envelope, track_thread=self._track,
                                     unit_fd=self.unit_fd, envelope_path=self.envelope_path):
                self.host = HostedDataflowWorker(self.launch, self.spec_hash, self.launch['boot_id'])
                self.ready.set_result(None)
                while True:
                    item = self.commands.get()
                    if item is None:
                        return
                    future, name, args = item
                    if not future.set_running_or_notify_cancel():
                        continue
                    result = None
                    try:
                        result = getattr(self.host, name)(*args)
                    except BaseException as exc:
                        if name == 'close':
                            self.cleanup_error = exc
                        future.set_exception(exc)
                    else:
                        if (name == "handle" and args[0].get("kind") in {"Drain", "Quiesce", "Cancel"}
                                and "error" in result):
                            self.cleanup_error = RuntimeError(str(result["error"]))
                        future.set_result(result)
                    finally:
                        # Waiting for the next command is not a consumer of
                        # the previous command, result, or completed Future.
                        del item, future, name, args, result
        except BaseException as exc:
            self.cleanup_error = exc
            if not self.ready.done():
                self.ready.set_exception(exc)

    def submit(self, name, *args):
        if not self.thread.is_alive() or self._stop_sent:
            raise DataflowError('UNKNOWN_EFFECT', 'thread worker control loop is not live')
        future = Future()
        try:
            self.commands.put_nowait((future, name, args))
        except Full as exc:
            raise DataflowError('BUDGET_EXCEEDED', 'thread control queue is full') from exc
        return future

    def shutdown(self, *, timeout_ms):
        deadline = time.monotonic() + timeout_ms / 1000
        if self.thread.ident is None and not self.thread.is_alive():
            self._release_unit()
            return True
        if not self.ready.done():
            try:
                self.ready.result(timeout=max(0, deadline-time.monotonic()))
            except TimeoutError:
                return False
            except BaseException as exc:
                self.cleanup_error = exc
        if self._close_future is None and self.host is not None and self.thread.is_alive():
            self._close_future = self.submit('close')
        if self._close_future is not None:
            try:
                self._close_future.result(timeout=max(0, deadline-time.monotonic()))
            except BaseException as exc:
                if isinstance(exc, TimeoutError) and not self._close_future.done():
                    return False
                self.cleanup_error = exc
                from ..contracts.control_errors import is_physical_cleanup_pending
                if is_physical_cleanup_pending(exc):
                    # A fully observed live reader can drain after another
                    # shell closes. Keep this same physical owner and retry
                    # its close next time; no hook or exit has been confirmed.
                    self._close_future = None
                    return False
                # A failed hook is not an exit proof. Once every original
                # owned thread really exits, the control shell may also exit;
                # preserve the hook error rather than retrying it forever.
                with self.owned_lock:
                    owned = tuple(self.owned)
                for thread in owned:
                    if thread.ident is not None and thread is not threading.current_thread():
                        thread.join(timeout=max(0, deadline-time.monotonic()))
                with self.owned_lock:
                    if any(_member_pending(thread) for thread in self.owned):
                        return False
            else:
                self.cleanup_error = None
        if not self._stop_sent and self.thread.is_alive():
            try:
                self.commands.put_nowait(None)
            except Full:
                return False
            self._stop_sent = True
        self.thread.join(timeout=max(0, deadline-time.monotonic()))
        with self.owned_lock:
            owned = tuple(self.owned)
        for thread in owned:
            if thread.ident is not None and thread is not threading.current_thread():
                thread.join(timeout=max(0, deadline-time.monotonic()))
        with self.owned_lock:
            stopped = not self.thread.is_alive() and not any(_member_pending(t) for t in self.owned)
            if stopped:
                self._release_unit()
        return stopped

    def _release_unit(self):
        if self.unit_fd is not None:
            info = os.fstat(self.unit_fd)
            if (info.st_dev, info.st_ino) != self.unit_identity:
                raise DataflowError('UNKNOWN_EFFECT', 'Original thread allocation descriptor changed')
            # Do not LOCK_UN: descendants share this open file description.
            # Closing this owner's descriptor preserves their original lock.
            os.close(self.unit_fd)
            self.unit_fd = None


class DataflowThreadConnector:
    def __init__(self):
        self._staged = {}
        self._contexts = {}
        self.units = {}

    def stage(self, allocation_id, launch_spec):
        validate_worker_launch(launch_spec)
        if allocation_id in self._staged:
            if self._staged[allocation_id] != launch_spec:
                raise DataflowError('FENCED', 'thread allocation launch changed')
            return
        self._staged[allocation_id] = launch_spec
        context = Context()
        # Preserve business ContextVars without transporting driver authorities.
        for variable, value in copy_context().items():
            if not variable.name.startswith(("demiflow_", "dataflow_", "native_prompt_", "stream_first_")):
                context.run(variable.set, value)
        self._contexts[allocation_id] = context

    def launch_spec(self, allocation_id):
        return self._staged[allocation_id]

    def start(self, allocation_id, *, spec_hash, envelope, unit_fd=None, envelope_path=None):
        if allocation_id in self.units:
            original = self.units[allocation_id]
            if (original.spec_hash != spec_hash or original.envelope != envelope
                    or unit_fd is not None and original.unit_fd != unit_fd):
                raise DataflowError('FENCED', 'thread allocation resources changed after start')
            return
        unit = _ThreadUnit(self._staged[allocation_id], spec_hash=spec_hash, envelope=envelope,
                           context=self._contexts[allocation_id], unit_fd=unit_fd,
                           envelope_path=envelope_path, autostart=False)
        # Retain the exact physical owner even if starting the thread fails or
        # its reply is interrupted after the thread has actually started.
        self.units[allocation_id] = unit
        unit.thread.start()

    def _host(self, allocation_id):
        unit = self.units[allocation_id]
        if not unit.ready.done():
            return None
        unit.ready.result()
        return unit.host

    def pull(self, allocation_id, *, limit, admission=None):
        host = self._host(allocation_id)
        return () if host is None else host.pull_events(limit, admission=admission)

    def deliver_control_reply(self, allocation_id, reply, *, deadline):
        _startup_remaining(deadline)
        self._host(allocation_id).deliver_control_reply(reply)


    def abort(self, allocation_id):
        self.retire(allocation_id)

    def retire(self, allocation_id):
        unit = self.units.get(allocation_id)
        if unit is not None:
            with unit.owned_lock:
                if unit.thread.is_alive() or any(_member_pending(thread) for thread in unit.owned):
                    raise DataflowError('FENCED', 'cannot retire a live thread host or owned thread')
            if getattr(unit, 'unit_fd', None) is not None:
                raise DataflowError('FENCED', 'cannot retire a thread allocation still holding its unit')
        self.units.pop(allocation_id, None)
        self._staged.pop(allocation_id, None)
        self._contexts.pop(allocation_id, None)


class ThreadHostEndpoint(_EndpointBase):
    _entrypoint = 'demiflow-worker'

    def __init__(self, lease, *, services):
        super().__init__(lease, services=services)
        self._argv = (sys.executable, '-B', '-m', 'demiflow.execution.hosts.dataflow_worker_host')

    def _transport_exit_observation(self, *, deadline):
        if time.monotonic() >= deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'Thread exit observation deadline expired')
        return self._provider.observe_unit_exit(self._scope_id, self._allocation_id)

    def _transport_rpc(self, command, *, deadline):
        host = self._connector._host(self._allocation_id)
        if host is None or not host.assigned():
            raise DataflowError('FENCED', 'transport installation requires the original assigned thread host')
        if time.monotonic() >= deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'thread transport installation deadline expired')
        return host.receive(command)

    def activate(self, assignment, *, deadline_ms):
        deadline = _startup_deadline(deadline_ms)
        if self._assignment != assignment:
            raise DataflowError('FENCED', 'thread worker assignment was not staged')
        self._running_allocation(assignment)
        _, grant, manifest_ref = self._build_launch(assignment, deadline=deadline)
        self._activate_assignment(assignment, grant, manifest_ref, deadline=deadline)

    def _renewal_roundtrip(self, pending, *, deadline):
        from .lease_renewal import future_roundtrip
        return future_roundtrip(self, pending, deadline=deadline, ray_backend=False)

    def _send_k3_until(self, kind, payload, *, deadline, progress=None):
        _startup_remaining(deadline)
        cleanup = kind in ('Drain', 'Quiesce', 'Cancel')
        future = getattr(self, '_cleanup_future', None) if cleanup else None
        if future is None:
            future = self._connector.units[self._allocation_id].submit('handle', self._k3_envelope(kind, payload))
            if cleanup:
                self._cleanup_future = future
        while not future.done():
            self.deliver_pending_journal_replies()
            if progress is not None:
                progress(self, deadline)
            for event in self._connector.pull(self._allocation_id, limit=self._services.bounds.max_pending_events,
                    admission=None if self._control_residency is None else self._control_residency.admit_event):
                self._early_event(event)
            remaining = deadline-time.monotonic()
            if remaining <= 0:
                raise DataflowError('DEADLINE_EXCEEDED', 'thread worker control command timed out')
            try:
                future.result(timeout=min(.01, remaining))
            except TimeoutError:
                pass
        if progress is not None:
            # The final pull may contain the returns that fund this response.
            # A completed Future skips the next wait-loop progress callback.
            progress(self, deadline)
        result = future.result()
        if self._frame_admission is not None:
            self._frame_admission.admit_owned_reply(result)
        self._accept_final_observations(result)
        if 'error' in result:
            failure = self._consume_control_failure(result)
            if cleanup:
                self._cleanup_future = None
            raise failure
        if kind in ('Drain', 'Quiesce', 'Cancel'):
            self._record_transport_close(result.get('receipt'))
            self._cleanup_completed = True
            self._cleanup_future = None
        receipt = result.get('receipt')
        self._finish_control_frame(result)
        return receipt

    def _begin_stop_until(self, kind, payload, *, deadline):
        if self._allocation_id not in self._connector.units:
            return
        _startup_remaining(deadline)
        payload = dict(payload, deadline_ms=min(payload['deadline_ms'], _startup_remaining(deadline)))
        envelope = self._k3_envelope(kind, payload)
        pending = self._stop_pending = {'envelope': envelope, 'result': None, 'future': None}
        try:
            pending['future'] = self._connector.units[self._allocation_id].submit('handle', envelope)
        except BaseException as error:
            pending['failure'] = error
            raise

    def _finish_stop_until(self, pending, *, deadline, progress=None):
        if pending.get('failure') is not None:
            raise pending['failure']
        future = pending['future']
        while not future.done():
            _startup_remaining(deadline)
            self.deliver_pending_journal_replies()
            if progress is not None:
                progress(self, deadline)
            for event in self._connector.pull(self._allocation_id, limit=self._services.bounds.max_pending_events,
                    admission=None if self._control_residency is None else self._control_residency.admit_event):
                self._early_event(event)
            try:
                future.result(timeout=min(.01, _startup_remaining(deadline) / 1000))
            except TimeoutError:
                pass  # Retain this exact Future, including an actual failure.
        if pending['result'] is None:
            try:
                result = future.result()
            except BaseException as error:
                pending['failure'] = error
                raise
            if progress is not None:
                # An already finished Future skips the wait loop. Settle its
                # preceding receives before admitting the actual final frame.
                progress(self, deadline)
            if self._frame_admission is not None:
                self._frame_admission.admit_owned_reply(result)
            pending['result'] = result
        if progress is not None:
            progress(self, deadline)
        self._finish_stop_result(pending)

    def wait_control(self, *, deadline_ms):
        """Wait on this host's original mailbox without consuming its events."""
        deadline = _startup_deadline(deadline_ms)
        if self._events:
            return True
        host = self._connector._host(self._allocation_id)
        if host is None:
            return False
        return host.wait_control(deadline_ms=max(1, int((deadline - time.monotonic()) * 1000)))

    def poll_received(self, *, max_events, deadline_ms):
        if self._stop_pending is not None and not self._cleanup_completed:
            return self.poll(max_events=max_events, deadline_ms=deadline_ms)
        return super().poll_received(max_events=max_events, deadline_ms=deadline_ms)

    def send_business(self, command):
        host = self._connector._host(self._allocation_id)
        if host is None or not host.assigned() or not self._activated:
            raise DataflowError('FENCED', 'business command before thread activation')
        # receive enqueues the command; it never invokes user code here.
        command = self._activity_command(command)
        from demiflow.execution.contracts.transport import validate_transport_business_command
        validate_transport_business_command(command, bounds=self._services.bounds)
        if command.get('kind') == 'receipt':
            self.preflight_receipt(command)
        prior_unknown = self._activity_send_unknown
        changes_activity = command.get('kind') == 'assign_work' or 'activity_generation' in command
        if changes_activity:
            self._activity_send_unknown = True
        if command.get('kind') == 'assign_work':
            # The host control thread carries the original allocation context.
            if self._pending_work_send is None:
                future = self._connector.units[self._allocation_id].submit('receive', command)
                self._pending_work_send = (future, time.monotonic())
        else:
            host.receive(command)
        self._activity_generation = command.get('activity_generation', getattr(self, '_activity_generation', 0))
        published = command.get('kind') == 'assign_work' or 'activity_generation' in command
        if published:
            self._sent_activity_generation = self._activity_generation
        self._activity_send_unknown = prior_unknown and not published

    def poll(self, *, max_events, deadline_ms):
        if self._pending_work_send is not None:
            future, started = self._pending_work_send
            if future.done():
                self._pending_work_send = None
                future.result()
            elif time.monotonic() - started >= self._services.policy.control_timeout_ms / 1000:
                raise DataflowError('UNKNOWN_EFFECT', 'Thread work dispatch exceeded its deadline')
        events = []
        while self._events and len(events) < max_events:
            events.append(self._events.popleft())
        if len(events) < max_events:
            for event in self._connector.pull(self._allocation_id, limit=max_events-len(events),
                    admission=None if self._control_residency is None else self._control_residency.admit_event):
                self._check_event_identity(event)
                if not self._consume_host_confirmation(event):
                    events.append(event)
        return tuple(events)

    def deliver_reply(self, reply):
        self._connector.deliver_control_reply(self._allocation_id, reply, deadline=self._operation_deadline())


def live_thread_units(provider):
    connector = provider._control
    units = tuple(connector.units.values())
    if not units:
        return False
    # A requested stop, closed mailbox or cancelled Future is not physical
    # exit evidence. The original provider owns the real thread membership.
    live = False
    for unit in units:
        with unit.owned_lock:
            owned = tuple(unit.owned)
        live |= unit.thread.is_alive() or any(_member_pending(thread) for thread in owned)
        if not live and getattr(unit, 'unit_identity', None) is not None:
            from pathlib import Path
            from demiflow.resources.process_observation import unit_lock_status
            device, inode = unit.unit_identity
            try:
                live |= unit_lock_status(Path(unit.envelope_path).parent / 'unit.lock',
                                         {'device': device, 'inode': inode}) != 'released'
            except OSError:
                live = True
    return live
