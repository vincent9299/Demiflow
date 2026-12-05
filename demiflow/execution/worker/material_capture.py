"""Install one registered material selection without taking business state."""
from copy import copy
from functools import partial
from types import MappingProxyType

from demiflow.execution.contracts.record_codec import admit_workspace, metadata_structure_bound


def capture_material(runner, command, *, deadline, captures):
    """Keep the original selected body holds and P-purpose after work retirement."""
    from demiflow.execution.contracts.checkpoint_control import validate_checkpoint_capture_owner
    from demiflow.execution.exchange.gap_capture import GapCapture
    from .snapshot import SnapshotHandle, _bind_gap_admission, _check_deadline
    executor, services = runner.e, runner.services
    work, epoch = runner._work_binding
    validate_checkpoint_capture_owner(command, assignment=executor.assignment,
        work=work, assignment_epoch=epoch)
    binding = command.gap_binding
    stream = dict(kind='edge', **{name: binding[name] for name in (
        'edge_id', 'producer_partition', 'target_partition', 'route_epoch')})
    gap = GapCapture(cut_id=command.cut_id, capture_id=command.capture_id,
        work_id=work.work_id, assignment_epoch=epoch, stream=stream,
        downstream_boundary=binding['downstream_boundary'], selected=binding['start_range'],
        bounds=services.bounds)
    captures.append(gap)
    retained = 1024 + gap.retained_bytes + metadata_structure_bound(command.native_binding)
    runner._frame_call(admit_workspace, retained, services.bounds)
    store = executor._instance_store.with_journal(services.journal).scoped(
        services.store.allocation_scope_id, bounds=services.bounds,
        checkpoint_id=command.cut_id, checkpoint_capture_id=command.capture_id)
    captured_services = copy(services)
    object.__setattr__(captured_services, 'store', store)
    object.__setattr__(captured_services, 'check_stop', partial(_check_deadline, deadline))
    handle = SnapshotHandle(command, work, captured_services, deadline, binding['downstream_boundary'],
        (), (), MappingProxyType({}), (), None, b'', None, None, None, False, (), (), retained,
        (gap,), (), executor._frame_workspace, physical=executor._physical, graph=executor._graph)
    _bind_gap_admission(handle)
    try:
        business = executor._checkpoint_handle
        if business is not None and business.command.cut_id == command.cut_id:
            for original in business.gaps:
                if original.stream == gap.stream:
                    original.supply_selected(gap)
        with runner._condition:
            ingress = tuple(getattr(runner, '_checkpoint_ingress', {}).values())
        for item in ingress:
            payload, borrowed = item['payload'], item['borrowed']
            if item['processing'] or any(payload[name] != stream[name] for name in (
                    'edge_id', 'producer_partition', 'target_partition', 'route_epoch')):
                continue
            hold = None if borrowed is None else borrowed.retain()
            try:
                gap.adopt(payload, hold)
            except BaseException:
                if hold is not None:
                    hold.close()
                raise
    except BaseException:
        handle.close_roots()
        store.close()
        raise
    return handle


class MaterialCaptures:
    """Bounded selections sharing the physical worker's one actual save thread.

    Business state remains in its original handle. Selected material can finish
    while that handle waits for gap adoption; neither grants a second saver or
    a new physical memory/storage allowance.
    """
    def __init__(self, executor):
        self.e = executor
        self.pending = {}
        self.released = {}

    def request(self, command):
        from dataclasses import replace
        import time
        from types import SimpleNamespace
        from demiflow.execution.contracts.checkpoint_control import validate_checkpoint_capture_owner
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        e = self.e
        with e._work_condition:
            if command.capture_id in self.released:
                raise DataflowError('FENCED', 'Retired capture cannot install its material again')
            old = self.pending.get(command.capture_id)
            if old is not None:
                if old.receipt is not None:
                    raise DataflowError('FENCED', 'Selected capture already entered its original release')
                if replace(command, deadline_ms=old.command.deadline_ms) != old.command:
                    raise DataflowError('FENCED', 'Selected capture retry changed its original command')
                if old.handle is not None:
                    e._emit_checkpoint_installed(old.handle)
                    if old.saved:
                        e._emit_checkpoint_gap_saved(old.handle, old.handle.saved['gap'])
                return
            if e._cancel_event.is_set() or e._closed:
                raise DataflowError('FENCED', 'Physical Worker stopped checkpoint admission')
            work, epoch = e._work_binding or (None, None)
            runner = getattr(e, '_runner', None)
            if work is None or runner is None:
                raise DataflowError('FENCED', 'Selected capture requires its original receiving work')
            validate_checkpoint_capture_owner(command, assignment=e.assignment,
                work=work, assignment_epoch=epoch)
            if len(self.pending) >= e._instance_services.bounds.max_pending_events:
                raise DataflowError('CAPACITY_PENDING', 'Original material capture window is full')
            self.advance_cut(command.cut_id)
            charge = 1024 + 4 * metadata_structure_bound(command.native_binding)
            e._frame_workspace.hold_capture(command.capture_id, charge)
            self.pending[command.capture_id] = SimpleNamespace(command=command, work=work,
                deadline=time.monotonic() + command.deadline_ms / 1000, handle=None,
                waiting='install', generation=-1, memory=-1, saved=False, receipt=None)
            runner.wake()
        e._wake_checkpoint()

    def advance_cut(self, cut_id):
        """Retire only prior completed receipt replay when a new cut arrives.

        Business captures and natural-completion requests advance this same
        replay lifetime even when the next cut needs no selected material.
        Pending saves or unacknowledged selections keep their actual holds.
        The caller has validated the original command and holds the work lock.
        """
        for key, (receipt, _) in tuple(self.released.items()):
            if receipt['cut_id'] != cut_id and not any(
                    state.command.cut_id == receipt['cut_id'] for state in self.pending.values()):
                del self.released[key]
                self.e._frame_workspace.release_capture(key)

    def due(self):
        with self.e._control_lock:
            return min((s.deadline for s in self.pending.values() if not s.saved), default=None)

    def needs_receiver(self):
        return any(s.handle is None for s in self.pending.values())

    def install(self):
        import time
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        from .snapshot import capture_snapshot, CheckpointSaver
        e = self.e
        with e._control_lock:
            states = tuple(self.pending.values())
        for state in states:
            if not state.saved and time.monotonic() >= state.deadline:
                raise DataflowError('DEADLINE_EXCEEDED', 'Original selected capture did not finish before its deadline')
            if state.handle is not None or e._storage_pause is not None:
                continue
            runner = getattr(e, '_runner', None)
            if runner is None or not runner._step_lock.acquire(blocking=False):
                continue
            try:
                with e._frame_workspace.business_scope():
                    try:
                        handle = capture_snapshot(runner, state.command, deadline=state.deadline)
                        try:
                            e._frame_workspace.hold_capture(state.command.capture_id,
                                handle.retained_bytes + handle.retained_control_bytes, from_business=True)
                        except BaseException:
                            handle.close_roots()
                            handle.services.store.close()
                            raise
                    except DataflowError as error:
                        if error.code != 'CAPACITY_PENDING':
                            raise
                        # This original capture remains pending. Its handled
                        # wait owns no failed traceback after the scope exits;
                        # release temporary codec pins before business resumes.
                        continue
                with e._work_condition:
                    state.handle, state.waiting = handle, 'saver'
                    if e._checkpoint_saver is None:
                        e._checkpoint_saver = CheckpointSaver(e._wake_checkpoint)
                e._emit_checkpoint_installed(handle)
            finally:
                runner._step_lock.release()

    def complete(self, handle, contribution, error):
        e = self.e
        state = self.pending[handle.command.capture_id]
        if state.handle is not handle:
            from demiflow.execution.contracts.dataflow_errors import DataflowError
            raise DataflowError('FENCED', 'Saver completed another original material handle')
        if error is not None:
            if getattr(error, 'code', None) != 'CAPACITY_PENDING' or handle.save_roots:
                raise error
            state.waiting = 'memory' if error.context.get('checkpoint_memory_pending') else 'gap'
        else:
            for gap in handle.gaps:
                gap.release_saved_bodies()
            e._emit_checkpoint_gap_saved(handle, contribution)
            state.saved, state.waiting = True, False

    def schedule(self):
        e = self.e
        saver = e._checkpoint_saver
        if saver is None or saver.busy or e._storage_pause is not None or e._cancel_event.is_set():
            return
        for state in self.pending.values():
            if state.saved or state.handle is None or not state.waiting:
                continue
            if (state.waiting == 'saver' or e._checkpoint_generation > state.generation
                    or state.waiting == 'memory' and e._checkpoint_memory_generation > state.memory):
                saver.submit(state.handle)
                state.waiting = False
                state.generation, state.memory = e._checkpoint_generation, e._checkpoint_memory_generation
                return

    def handles(self):
        return tuple(s.handle for s in self.pending.values() if s.handle is not None and not s.saved)

    def receipt(self, command):
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        e = self.e
        key = command['capture_id']
        state = self.pending.get(key)
        old = self.released.get(key)
        if state is None and old is None:
            return False
        if old is not None:
            previous, work = old
            if command != previous:
                raise DataflowError('FENCED', 'Repeated receipt changed its retired material')
            self._emit_release(command, work)
            return True
        if ((command['cut_id'], command['work_id'], command['assignment_epoch']) !=
                (state.command.cut_id, state.work.work_id, state.command.assignment_epoch)
                or not state.saved or state.receipt is not None and state.receipt != command):
            raise DataflowError('FENCED', 'Receipt differs from the actual saved material capture')
        state.receipt = command
        e._wake_checkpoint()
        return True

    def _emit_release(self, command, work):
        self.e._mailbox.send(self.e._event('checkpoint_released',
            work_binding=(work, command['assignment_epoch']),
            payload=dict(cut_id=command['cut_id'], capture_id=command['capture_id'])))

    def release(self):
        e = self.e
        # Only the real save exit permits releasing its handle. A different
        # queued/running handle need not block a completed selection's receipt.
        with e._control_lock:
            candidates = tuple(self.pending.items())
        for key, state in candidates:
            if state.receipt is None:
                continue
            state.handle.close_roots()
            state.handle.services.store.close()
            receipt = state.receipt
            from demiflow.execution.contracts.control_memory import owned_control_memory
            charge = 1024 + owned_control_memory((receipt, state.work),
                maximum=e._instance_services.bounds.max_resident_bytes)
            e._frame_workspace.hold_capture(key, charge)
            with e._work_condition:
                self.released[key] = receipt, state.work
                del self.pending[key]
                while len(self.released) > e._instance_services.bounds.max_pending_events:
                    retired = next(iter(self.released))
                    del self.released[retired]
                    e._frame_workspace.release_capture(retired)
            self._emit_release(receipt, state.work)

    def close(self):
        """Called only after the one physical saver actually joined."""
        e = self.e
        for key, state in tuple(self.pending.items()):
            if state.handle is not None:
                state.handle.close_roots()
                state.handle.services.store.close()
            e._frame_workspace.release_capture(key)
            del self.pending[key]
        for key in tuple(self.released):
            e._frame_workspace.release_capture(key)
            del self.released[key]
