"""Actual control-frame ownership inside one original driver reservation.

This is transient residency bookkeeping, never an execution/request authority
or an event log. A frame's hold follows the same received object into the
original journal service, or is folded into the driver's retained metadata.
"""
from demiflow.execution.contracts.control_memory import (
    SMALL_REPLY_BYTES, control_completion, control_frame_memory, owned_control_memory,
)
from demiflow.execution.contracts.dataflow_errors import DataflowError


def bind_control_budget(run, *, physical, actual_policy, reservation):
    """Bind the original account only within its sealed carrier declaration.

    ``actual_policy`` belongs to the assembled host services, before replay
    replaces the driver's policy. 08's passive projection must fit the same
    raw and operation ceilings that 04 used to prove completion capacity.
    Return 07's unique run account; unknown or larger carriers grant nothing.
    """
    from ..hosts.configuration import control_carrier_requirements
    from ..scheduler.driver_control import bind_run_control

    declared = control_carrier_requirements(physical.policy, bounds=physical.bounds)
    actual = control_carrier_requirements(actual_policy, bounds=physical.bounds)
    if declared is None or actual is None:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Control carrier lacks its original complete declaration')
    if any(actual[key] > declared[key] for key in ('raw_window_bytes', 'operation_bytes')):
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Actual control carrier exceeds its sealed completion budget')
    # Use the sealed layout even for a smaller current carrier. Spending that
    # difference elsewhere would change 04's original completion-lane proof.
    return bind_run_control(run, capacity_bytes=reservation.base,
        raw_window_bytes=declared['raw_window_bytes'],
        operation_bytes=reservation.operation_bytes + declared['operation_bytes'])


_RETAINED_FIELDS = (
    '_works', '_completed_frontier_coordinates', '_phase_work_assignments',
    '_chunk_domains', '_chunk_gc_cursor', '_chunk_metric_origins', '_restored_chunk_metric_rows',
    '_restored_window_frontiers', '_unavailable_node_metric_bases',
    '_work_satisfactions', '_restore_indexes', '_work_restore_refs', '_started_works', '_pending_completions', '_last_released_work',
    '_lease_by_operation', '_whole_pending', '_terminal_stop_progress', '_terminal_stop_sources', '_terminal_satisfaction',
    '_contributions', '_node_metrics', '_observation_labels', '_graph_finished',
    '_observed_workers', '_current_worker_observations', '_last_checkpoint_outputs',
    '_checkpoint_finite_wait', '_checkpoint_wait_sequence', '_checkpoint_pressure_sequences',
    '_completed_stages', '_source_done', '_idle', '_done',
    '_publication_ack_summaries', '_publication_frontiers', '_capture_progress_frontiers', '_source_windows',
)


def _reply_workspace(kind):
    from demiflow.execution.contracts.dataflow import JOURNAL_EVENT_KINDS
    from demiflow.execution.contracts.dataflow_kinds import EXECUTION_SHARE_EVENTS
    return SMALL_REPLY_BYTES if kind in JOURNAL_EVENT_KINDS | EXECUTION_SHARE_EVENTS else 0


class DriverControlResidency:
    def __init__(self, execution, budget):
        self.execution, self.budget = execution, budget
        self.action_id = execution._action.action_id
        self._serial = 0
        self._frames, self._events, self._raw, self._auxiliary = {}, {}, {}, {}
        self._completion_reservations = {}
        # id keys alone cannot own received values: a discarded event's id may
        # be reused before cleanup and overwrite an otherwise still live hold.
        self._received_values = {}
        self._frame_consumers, self._event_frames = {}, {}
        self._finished_frames = set()
        # The immutable sealed graph already has its original plan owner.
        # Only this execution's additional mutable control containers live here.
        self._base = 4096
        self._retained = self.acquire(self._base + self.retained_bytes(), lane='control')
        if self._retained is None:
            raise DataflowError('RESOURCE_INFEASIBLE', 'Original control reservation cannot retain its sealed graph')

    def acquire(self, size, *, lane='ingress'):
        self._serial += 1
        return self.budget.acquire(('driver', self.action_id, self._serial), size, lane=lane)

    def retained_bytes(self):
        values = tuple(
            {key: {name: value for name, value in item.items() if name != 'completion'}
             if key in self._completion_reservations and self._completion_reservations[key]['adopted']
             else item for key, item in self.execution._pending_completions.items()}
            if field == '_pending_completions' else getattr(self.execution, field)
            for field in _RETAINED_FIELDS if field != '_chunk_gc_cursor')
        completions = tuple((key, item['work'], item['owner'], item['epoch'],
                             item['encoded'], item['peak'], item['adopted'])
                            for key, item in self._completion_reservations.items())
        cursor = self.execution._chunk_gc_cursor
        cursor_shell, cursor_fields = 0, None
        if cursor is not None:
            from sys import getsizeof
            from demiflow.execution.storage.gc import ChunkGCCursor
            if type(cursor) is not ChunkGCCursor:
                raise DataflowError('INVALID_CONTRACT', 'Chunk GC must return its original closed cursor')
            # This local storage DTO is not a wire DTO. Count its exact shell
            # and backing field allocation without broadening the wire walker
            # to arbitrary dataclasses or calling an unknown object's methods.
            cursor_shell = getsizeof(cursor)
            cursor_fields = object.__getattribute__(cursor, '__dict__')
        rounds = tuple(getattr(self.execution, field, None) for field in (
            '_capture_round', '_storage_pause_round', '_last_storage_pause'))
        if cursor_shell >= self.budget.capacity_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'Chunk GC cursor exceeds original control room')
        return cursor_shell + owned_control_memory(
            (values, cursor_fields, completions, tuple(value.control_state() for value in rounds if value is not None)),
            maximum=self.budget.capacity_bytes - cursor_shell, unique=True)

    def reserve_completion(self, work, lease, *, graph, physical, stage):
        """Before dispatch, hold the full same-plan whole completion peak."""
        if work.chunk is not None:
            return
        from ..compiler_support.capabilities import whole_completion_bound
        proof = whole_completion_bound(graph, physical, stage=stage, work=work)
        if proof is None:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Whole completion has no full original format proof')
        if proof.encoded_bytes > min(physical.bounds.max_control_bytes, physical.bounds.max_state_bytes):
            raise DataflowError('RESOURCE_INFEASIBLE', 'Whole completion exceeds its original encoded bounds')
        original = self._completion_reservations.get(work.work_id)
        birth = lease.allocation_id, lease.boot_id
        if original is not None:
            if (original['work'], original['owner'], original['encoded'], original['peak']) != (
                    work, birth, proof.encoded_bytes, proof.peak_bytes):
                raise DataflowError('FENCED', 'Whole completion reservation changed its original work or birth')
            return
        # Use the actual completion lane checked by the sealed-plan proof.
        # A large total C does not authorize borrowing another lane, O/S/H,
        # or an independent replacement budget for this original work.
        hold = self.budget.acquire(('whole-completion', self.action_id, work.work_id),
                                   proof.peak_bytes, lane='completion')
        if hold is None:
            raise DataflowError('CAPACITY_PENDING', 'Whole completion awaits original control room', retryable=True)
        try:
            self.reserve_retained((work.work_id, work, birth, proof.encoded_bytes, proof.peak_bytes), copies=2)
        except BaseException:
            hold.release()  # No work has been dispatched and no reply can exist.
            raise
        self._completion_reservations[work.work_id] = dict(work=work, owner=birth, epoch=None,
            encoded=proof.encoded_bytes, peak=proof.peak_bytes, hold=hold, adopted=False)

    def bind_completion(self, work, *, owner):
        """Bind the original dispatch epoch without replacing its reserved hold."""
        if work.chunk is not None:
            return
        item = self._completion_reservations[work.work_id]
        if item['work'] != work or item['owner'] != owner[:2] or item['epoch'] not in (None, owner[2]):
            raise DataflowError('FENCED', 'Completion reservation belongs to another original dispatch')
        item['epoch'] = owner[2]

    def check_completion(self, work, *, owner, encoded_bytes):
        """Validate identity/encoded size before reading on the prepaid peak."""
        item = self._completion_reservations.get(work.work_id)
        if item is None or (item['work'], (*item['owner'], item['epoch'])) != (work, owner):
            raise DataflowError('FENCED', 'Completion lacks its original dispatch reservation')
        if encoded_bytes > item['encoded']:
            raise DataflowError('BUDGET_EXCEEDED', 'Completion exceeds its original whole format proof')

    def adopt_completion(self, work_id):
        """The same hold now covers the original pending completion DTO."""
        self._completion_reservations[work_id]['adopted'] = True

    def retire_completion(self, work_id):
        """Return its original hold only after the pending DTO has been dropped."""
        if work_id in self.execution._pending_completions:
            raise DataflowError('UNKNOWN_EFFECT', 'Pending completion still owns its original memory')
        item = self._completion_reservations.get(work_id)
        if item is not None:
            item['hold'].release()
            del self._completion_reservations[work_id]

    def frame_admission(self, endpoint):
        return _FrameAdmission(self, endpoint)

    def admit_event(self, event):
        """Thread mailbox calls before transferring its immutable DTO."""
        key = id(event)
        if key in self._events:
            return True
        # The thread carrier transfers this already frozen DTO by reference.
        # Charge its actual retained graph once, including the bounded identity
        # walk, then keep the original four independent processing-copy bounds.
        # Treating this same existing DTO as another fully expanded copy would
        # double-count aliases and reject otherwise admitted snapshots.
        retained = owned_control_memory(event, maximum=self.budget.capacity_bytes, unique=True)
        size = (retained + 4 * owned_control_memory(event, maximum=self.budget.capacity_bytes)
                + _reply_workspace(event.kind))
        lane = 'completion' if control_completion(event.kind, event.payload) else 'ingress'
        hold = self.acquire(size, lane=lane)
        if hold is None:
            return False
        self._events[key] = hold
        self._received_values[id(hold)] = event
        self._route_event(hold, event.kind, event.payload)
        return True

    def event_from_frame(self, frame, event):
        hold = self._frames.pop(id(frame), None)
        if hold is None:
            if not self.admit_event(event):
                raise DataflowError('BUDGET_EXCEEDED', 'Original event has no retained control room')
        else:
            self.accept_decoded_event(event, hold)
        return event

    def accept_decoded_event(self, event, hold):
        """Adopt the carrier's admitted decode hold after its actual DTO exists."""
        self._events[id(event)] = hold
        self._received_values[id(hold)] = event
        # Socket and native/Ray decoders share this same handoff. A one-way
        # event has no journal reply to construct; every admitted parse/DTO/
        # handler copy remains charged, without an unused reply workspace.
        if not _reply_workspace(event.kind):
            hold.shrink_to(hold.size - SMALL_REPLY_BYTES)
        self._route_event(hold, event.kind, event.payload)

    def _route_event(self, hold, kind, payload):
        if not control_completion(kind, payload):
            return False
        lane = 'completion'
        try:
            return self.budget.transfer(hold, lane=lane, size=hold.size)
        except DataflowError as error:
            if error.code != 'BUDGET_EXCEEDED':
                raise
            return False  # Original received owner stays until explicit reply/cleanup.

    def discard_event(self, event):
        """Drop only a consumed/refused receive copy, never an effect/exit fact."""
        hold = self._events.get(id(event))
        if hold is not None:
            hold.release()
            del self._events[id(event)]
            self._received_values.pop(id(hold), None)

    def finish_frame(self, frame):
        key = id(frame)
        if key in self._frame_consumers:
            self._finished_frames.add(key)
            self._finish_shared_frame(key)
            return
        hold = self._frames.get(id(frame))
        if hold is not None:
            hold.release()
            del self._frames[id(frame)]
            self._received_values.pop(id(hold), None)

    def prepare_frame_events(self, frame, items):
        """Retain final ACK reconstructions inside their original reply owner.

        These closed one-way receipts do not each require another RPC reply
        workspace. The received frame, frozen events, handler copies and local
        consumer indexes nevertheless coexist until their actual consumers end.
        Prove that space before constructing any of the event DTOs.
        """
        key = id(frame)
        hold = self._frames.get(key)
        if hold is None or key in self._frame_consumers:
            raise DataflowError('FENCED', 'Final acknowledgements need their original reply owner')
        maximum = self.budget.capacity_bytes
        required = (owned_control_memory(frame, maximum=maximum)
                    + 3 * owned_control_memory(items, maximum=maximum)
                    + 4096 + 1024 * len(items))
        if required > hold.size and not hold.grow(required - hold.size):
            raise DataflowError('BUDGET_EXCEEDED', 'Final acknowledgements exceed original reply workspace')
        self._frame_consumers[key] = {}

    def event_from_shared_frame(self, frame, event):
        """Borrow an admitted final-reply copy; retain its exact DTO identity."""
        key = id(frame)
        consumers = self._frame_consumers.get(key)
        if consumers is None or key in self._finished_frames or id(event) in self._event_frames:
            raise DataflowError('FENCED', 'Final acknowledgement lost its original reply consumer')
        consumers[id(event)] = event
        self._event_frames[id(event)] = key

    def _finish_shared_frame(self, key):
        if key not in self._finished_frames or self._frame_consumers[key]:
            return
        hold = self._frames[key]
        # Do not discard any ownership evidence if settlement refuses growth.
        self.budget.settle(self._retained, hold, size=self._base + self.retained_bytes())
        del self._frames[key], self._frame_consumers[key]
        self._finished_frames.remove(key)
        self._received_values.pop(id(hold), None)

    def claim_event(self, event, *, size, lane, coexisting=()):
        hold = self._events.get(id(event))
        if hold is None:
            return None
        # All carrier parsing has returned before the original service takes
        # this DTO. Its closed request/handler/reply demand replaces that
        # completed peak; neither the received DTO nor its future ACK is freed.
        if size < hold.size:
            hold.shrink_to(size)
        # A permanently oversized object is an explicit budget error. Only
        # temporary occupancy leaves the original received request deferred.
        if not self.budget.transfer(hold, lane=lane, size=size,
                                    coexisting=(self._retained, *coexisting)):
            return False
        del self._events[id(event)]
        self._received_values.pop(id(hold), None)
        return hold

    def prepare_event(self, event):
        """Admit the current FIFO handler before it can retain new metadata.

        Later ordinary frames stay with ingress. They cannot take the space
        this handler needs to transfer its already admitted input into state.
        Actual returns retain their separate completion room.
        """
        hold = self._events.get(id(event))
        if hold is None:
            return True  # Final ACKs borrow their still-live original frame.
        lane = 'completion' if control_completion(event.kind, event.payload) else 'control'
        from demiflow.execution.contracts.control_memory import json_memory
        # The transport's JSON/frame temporaries are gone. The handler retains
        # one original event, while payload thaw/validation/encoding/state can
        # coexist. Identity fields are not cloned with each payload copy.
        # Referenced artifact/SQL decode is separately admitted by ControlDecode.
        size = (owned_control_memory(event, maximum=self.budget.capacity_bytes)
                + 4 * json_memory(event.payload, maximum=self.budget.capacity_bytes)
                + 8192 + _reply_workspace(event.kind))
        if size < hold.size:
            hold.shrink_to(size)
        return self.budget.transfer(hold, lane=lane, size=size, coexisting=(self._retained,))

    def reserve_retained(self, value, *, copies=1):
        """Before creating new dispatch/restore maps, keep their actual shape."""
        size = copies * owned_control_memory(value, maximum=self.budget.capacity_bytes)
        if not self._retained.grow(size):
            raise DataflowError('BUDGET_EXCEEDED', 'Driver metadata cannot fit its original control owner')

    def defer_event(self, event):
        """Keep the original received DTO after its handler has fully unwound.

        A retry holds no thawed payload or handler copies. Retaining that old
        peak can prevent the same socket from reading the ACK which releases
        the original data. The next prepare_event must reacquire its complete
        processing peak before any retry; this never acknowledges the input.
        """
        hold = self._events.get(id(event))
        if hold is None:
            return  # Final receipts still borrow their original shared frame.
        retained = owned_control_memory(event, maximum=self.budget.capacity_bytes, unique=True)
        if retained < hold.size:
            hold.shrink_to(retained)

    def retained_port(self):
        from demiflow.execution.journal.control_decode import ControlDecode
        return ControlDecode(self._retained)

    def event_port(self, event):
        """Current original input pays additional control-artifact materialization."""
        from demiflow.execution.journal.control_decode import ControlDecode
        hold = self._events.get(id(event))
        if hold is None:
            raise DataflowError('FENCED', 'Control artifact has no original received event owner')
        return ControlDecode(hold)

    def finish_event(self, event):
        frame_key = self._event_frames.get(id(event))
        if frame_key is not None:
            del self._frame_consumers[frame_key][id(event)], self._event_frames[id(event)]
            self._finish_shared_frame(frame_key)
            return
        hold = self._events.get(id(event))
        if hold is not None:
            size = self._base + self.retained_bytes()
            self.budget.settle(self._retained, hold, size=size)
            del self._events[id(event)]
            self._received_values.pop(id(hold), None)

    def close(self):
        """Called after the original queues/readers are dropped, not cancellation."""
        if self.execution is None:
            return
        self.execution._polled_events.clear()
        for field in _RETAINED_FIELDS:
            if field in ('_publication_frontiers', '_capture_progress_frontiers', '_chunk_gc_cursor',
                         '_observation_labels', '_terminal_satisfaction'):
                setattr(self.execution, field, None)
            else:
                getattr(self.execution, field).clear()
        # Actual I/O and final metadata delivery were proved by the caller.
        # Drop the local orchestration copies before releasing their charge.
        for field in ('_capture_round', '_storage_pause_round', '_last_storage_pause'):
            setattr(self.execution, field, None)
        self._received_values.clear()
        self._frame_consumers.clear()
        self._event_frames.clear()
        self._finished_frames.clear()
        errors = []
        for values in (self._events, self._frames, self._raw, self._auxiliary):
            for key, hold in tuple(values.items()):
                try:
                    hold.release()
                except BaseException as exc:
                    errors.append(exc)
                else:
                    del values[key]
        for work_id in tuple(self._completion_reservations):
            try:
                self.retire_completion(work_id)
            except BaseException as exc:
                errors.append(exc)
        if not self._retained.released:
            try:
                self._retained.release()
            except BaseException as exc:
                errors.append(exc)
        if errors:
            from .dataflow import _retain_cleanup_error
            failure, *additional = errors
            for exc in additional:
                failure = _retain_cleanup_error(failure, exc, 'Control owner release also failed: ')
            raise failure
        self.execution = None


class _FrameAdmission:
    def __init__(self, owner, endpoint):
        self.owner, self.endpoint = owner, endpoint
        self._host_holds = []

    def acquire(self, raw):
        size = control_frame_memory(raw) * 3 + SMALL_REPLY_BYTES
        original = self.owner._raw.get(id(self.endpoint))
        if original is not None and original.size + size > self.owner.budget.capacities['ingress']:
            # This reader cannot drop its own raw input before decoding it.
            # Other owners may drain; these two simultaneous copies cannot.
            raise DataflowError('BUDGET_EXCEEDED', 'Control frame and original raw input exceed their resident lane')
        return self.owner.acquire(size)

    def admit_owned_reply(self, value):
        # Thread Future transfers an existing immutable platform result. It
        # performs no deserialize/allocation; reserve before any driver copies.
        previous = self.owner._frames.get(id(value))
        if previous is not None:
            if previous.released or self.owner._received_values.get(id(previous)) is not value:
                raise DataflowError('FENCED', 'Repeated control reply lost its original received owner')
            return  # Cleanup can retry the same completed Future after failure.
        size = 5 * owned_control_memory(value, maximum=self.owner.budget.capacity_bytes) + SMALL_REPLY_BYTES
        hold = self.owner.acquire(size, lane='completion')
        if hold is None:
            raise DataflowError('BUDGET_EXCEEDED', 'Original control reply has no independent completion room')
        self.accept(value, hold)

    def accept(self, value, hold):
        self.owner._frames[id(value)] = hold
        self.owner._received_values[id(hold)] = value
        if type(value) is dict and value.get('type') == 'worker_event':
            event = value.get('event')
            if type(event) is dict:
                self.owner._route_event(hold, event.get('kind'), event.get('payload'))

    def more_frames(self):
        # Hand one deferred ordinary frame back to the original driver deque
        # before decoding more. Later polls may still receive actual returns;
        # every retained frame keeps its original finite receive hold.
        return not any(hold.lane == 'ingress' for values in
                       (self.owner._frames, self.owner._events) for hold in values.values())

    def before_read(self, current, additional):
        """Reserve actual raw/read-ahead growth before recv/bytearray growth."""
        size = 4096 + 3 * (current + additional)
        key = id(self.endpoint)
        old = self.owner._raw.get(key)
        if old is None:
            hold = self.owner.acquire(size)
            if hold is None:
                return False
            self.owner._raw[key] = hold
            self.owner._received_values[id(hold)] = self.endpoint
        elif size > old.size and not old.grow(size - old.size):
            return False
        return True

    def read_room(self, current, requested):
        """Bound a reversible socket read by the original lane's actual room."""
        old = self.owner._raw.get(id(self.endpoint))
        capacity = self.owner.budget.available('ingress') + (0 if old is None else old.size)
        room = (capacity - 4096) // 3 - current
        if room <= 0 and self.owner.budget.usage()['ingress'] == (0 if old is None else old.size):
            raise DataflowError('BUDGET_EXCEEDED', 'Original raw control frame cannot fit its resident lane')
        return max(0, min(requested, room))

    def reserve_pull(self, maximum):
        """Before an irreversible Native/Ray read, retain its bounded raw result."""
        return self.before_read(0, maximum)

    def decode_host(self, raw, decode):
        hold = self.acquire(raw)
        if hold is None:
            raise DataflowError('BUDGET_EXCEEDED', 'Original host reply has no decode room')
        self.owner._auxiliary[id(hold)] = hold
        self._host_holds.append(hold)
        return decode(raw)

    def decode_frame(self, raw, decode):
        hold = self.acquire(raw)
        if hold is None:
            raise DataflowError('BUDGET_EXCEEDED', 'Original worker reply has no decode room')
        self.owner._auxiliary[id(hold)] = hold
        value = decode(raw)
        self.accept(value, hold)
        del self.owner._auxiliary[id(hold)]
        return value

    def decode_event(self, raw, decode, *, defer=False):
        hold = self.acquire(raw)
        if hold is None:
            if defer:
                return None  # The carrier retains its original raw frame.
            raise DataflowError('BUDGET_EXCEEDED', 'Original worker event has no decode room')
        self.owner._auxiliary[id(hold)] = hold
        event = decode(raw)
        self.owner.accept_decoded_event(event, hold)
        del self.owner._auxiliary[id(hold)]
        return event

    def drained(self, retained):
        # The socket owner calls only after recv/slice temporaries are gone,
        # supplying actual bytearray allocation size (not just its length).
        # Preserve up to three raw-copy allowances. Capacity growth itself
        # fits the earlier recv/reallocation peak, but another slice/scan must
        # first re-admit three copies of the actual current allocation.
        if retained:
            hold = self.owner._raw.get(id(self.endpoint))
            if hold is not None:
                hold.shrink_to(min(hold.size, 4096 + 3 * retained))
        else:
            from .dataflow import _retain_cleanup_error
            pending, failure = [], None
            for hold in self._host_holds:
                try:
                    hold.release()
                except BaseException as exc:
                    pending.append(hold)
                    failure = _retain_cleanup_error(failure, exc)
                else:
                    self.owner._auxiliary.pop(id(hold), None)
            self._host_holds = pending
            hold = self.owner._raw.get(id(self.endpoint))
            if hold is not None:
                try:
                    hold.release()
                except BaseException as exc:
                    failure = _retain_cleanup_error(failure, exc)
                else:
                    del self.owner._raw[id(self.endpoint)]
                    self.owner._received_values.pop(id(hold), None)
            if failure is not None:
                raise failure


def diagnostic_shapes_proven(execution):
    """Consume existing owner facts before constructing an optional exporter.

    The current proven path consists of pure kernels and source grammars with
    a closed cursor shape. Domain journals, arbitrary state, managed jobs and
    opaque native cursors need their owners' additional proofs; they cannot be
    enabled by observing a temporarily empty queue or a small sample response.
    """
    graph, physical = execution._graph, execution._physical
    if graph.jobs or physical.jobs:
        return False
    if any(node.kernel.effect != 'pure' or (
            node.kind not in {'source', 'terminal'} and node.kernel.state != 'none')
            for node in graph.nodes):
        return False
    from demiflow.execution.sources.chunk_metadata import source_control_memory_bound
    sources = {source.source_id: source for source in physical.sources}
    for split in physical.splits:
        source = sources.get(split.source_id)
        if source is None or source_control_memory_bound(source, split, bounds=execution._bounds) is None:
            return False
    return bool(sources)
