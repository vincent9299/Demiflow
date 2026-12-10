"""Bounded control handoff into the original business capture and saver."""
import threading
import weakref

from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError


def input_boundary(handle):
    """Project processed and pending edge coverage from this fixed safe point."""
    from demiflow.execution.contracts.checkpoint_gap_control import decode_checkpoint_input_boundary
    from demiflow.execution.contracts.local_boundary import checkpoint_stream_id
    streams = []
    for entry in handle.inputs:
        if entry['stream']['kind'] != 'edge' or entry['coverage']['kind'] != 'edge':
            continue
        pending = next((item['coverage'] for item in handle.pending_inputs
                        if item['stream'] == entry['stream']),
                       dict(kind='edge', through_route=0, blocks=[]))
        streams.append(dict(stream=thaw_json(entry['stream']),
            processed=thaw_json(entry['coverage']), pending=thaw_json(pending)))
    streams.sort(key=lambda item: checkpoint_stream_id(item['stream']))
    return decode_checkpoint_input_boundary(dict(
        schema='demiflow.checkpoint_input_boundary.v1', cut_id=handle.command.cut_id,
        capture_id=handle.command.capture_id, work_id=handle.work.work_id,
        assignment_epoch=handle.command.assignment_epoch,
        boundary_digest=handle.boundary_digest, streams=streams), bounds=handle.services.bounds)


class GapHandoff:
    """Retain authenticated fragment controls until the original saver adopts them.

    13 keeps the reliable root hold until the business closure takes custody.
    This object borrows that immutable material and cannot authorize storage,
    enlarge a frontier, or mutate a previously saved contribution.
    """
    def __init__(self, handle, *, require_sets):
        self._handle, self.require_sets = weakref.ref(handle), require_sets
        self._enabled = require_sets
        self._lock = threading.RLock()
        self._commands, self._applied, self._notices, self._sets = {}, set(), set(), {}

    @property
    def handle(self):
        value = self._handle()
        if value is None:
            raise DataflowError('FENCED', 'Gap handoff lost its original capture owner')
        return value

    def _admit(self, commands, sets):
        from demiflow.execution.contracts.record_codec import metadata_structure_bound
        bounds = self.handle.services.bounds
        if (len(commands) > bounds.max_pending_events or len(sets) > bounds.max_edges
                or sum(len(item['members']) for item in sets.values()) > bounds.max_pending_events):
            raise DataflowError('CAPACITY_PENDING', 'Original capture gap control membership is full')
        size = 4 * metadata_structure_bound((commands, sets)) + 1024
        if size > bounds.max_control_bytes:
            raise DataflowError('CAPACITY_PENDING', 'Original capture gap controls exceed their byte window')
        self.handle.admit_gap_metadata('gap-handoff', size)

    def _stream(self, stream):
        from demiflow.execution.contracts.local_boundary import checkpoint_stream_id
        if not any(gap.stream == stream for gap in self.handle.gaps):
            raise DataflowError('FENCED', 'Fragment has no original business input stream')
        return checkpoint_stream_id(stream)

    @staticmethod
    def _member(command):
        return dict(capture_id=command['material_capture_id'],
                    binding_digest=command['binding_digest'], gap_digest=command['gap_digest'])

    def accept(self, value):
        """Queue an exact 13-authenticated fragment; only actual adoption ACKs."""
        if not self._enabled:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Fragment adoption requires the versioned capture lifecycle')
        from demiflow.execution.contracts.checkpoint_gap_control import decode_checkpoint_gap_adopt
        command = decode_checkpoint_gap_adopt(value, bounds=self.handle.services.bounds)
        h = self.handle
        if tuple(command[key] for key in ('cut_id', 'capture_id', 'work_id', 'assignment_epoch', 'boundary_digest')) != (
                h.command.cut_id, h.command.capture_id, h.work.work_id,
                h.command.assignment_epoch, h.boundary_digest):
            raise DataflowError('FENCED', 'Gap adoption differs from the original business capture')
        key = command['material_capture_id']
        stream = self._stream(command['gap']['stream'])
        with self._lock:
            old = self._commands.get(key)
            if old is not None:
                if old != command:
                    raise DataflowError('FENCED', 'Repeated material capture changed its fragment')
                if key in self._applied:
                    self._notices.add(key)
                return False
            closed = self._sets.get(stream)
            if closed is not None and self._member(command) not in closed['members']:
                raise DataflowError('FENCED', 'Fragment lies outside the closed original saver set')
            commands = {**self._commands, key: command}
            self._admit(commands, self._sets)
            self._commands = commands
            self.require_sets = True
        return True

    def close_sets(self, values, *, final=False):
        """Install immutable per-stream membership, preserving prior adoptions."""
        if not self._enabled:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Saver closure requires the versioned capture lifecycle')
        from demiflow.execution.contracts.checkpoint_gap_control import decode_checkpoint_saver_set
        with self._lock:
            proposed = dict(self._sets)
            for value in values:
                closed = decode_checkpoint_saver_set(value, bounds=self.handle.services.bounds)
                stream = self._stream(closed['stream'])
                if closed['boundary_digest'] != self.handle.boundary_digest:
                    raise DataflowError('FENCED', 'Saver set belongs to another frozen input boundary')
                if stream in proposed and proposed[stream] != closed:
                    raise DataflowError('FENCED', 'Closed saver membership cannot change')
                actual = [self._member(command) for command in self._commands.values()
                          if command['gap']['stream'] == closed['stream']]
                if any(member not in closed['members'] for member in actual):
                    raise DataflowError('FENCED', 'Saver closure omitted an already accepted fragment')
                proposed[stream] = closed
            if final and proposed != self._sets:
                raise DataflowError('FENCED', 'Saved contribution cannot add saver membership')
            self._admit(self._commands, proposed)
            changed = proposed != self._sets
            self._sets = proposed
            self.require_sets = True
        return changed

    def apply(self):
        """Adopt reliable fragments only on the single original saving call."""
        with self._lock:
            # accept replaces this dictionary; borrow its fixed membership.
            # Adoption may release a borrowed body and wake the worker under
            # its control lock. Never hold the handoff lock across that call:
            # the worker reads notices while holding the control lock.
            commands = self._commands
        for key, command in commands.items():
            with self._lock:
                if key in self._applied:
                    continue
            fragment = command['gap']
            gap = next(g for g in self.handle.gaps if g.stream == fragment['stream'])
            binding = {name: fragment['stream'][name] for name in (
                'edge_id', 'producer_partition', 'target_partition', 'route_epoch')}
            binding.update(downstream_boundary=fragment['downstream_boundary'],
                           start_range=fragment['coverage'])
            gap.adopt_saved_fragment(fragment, gap_binding=binding)
            with self._lock:
                self._applied.add(key)
                self._notices.add(key)

    def require_complete(self):
        """A business contribution needs the fixed saver set and every adoption."""
        from demiflow.execution.contracts.local_boundary import checkpoint_stream_id
        with self._lock:
            if not self.require_sets:
                return
            for gap in self.handle.gaps:
                closed = self._sets.get(checkpoint_stream_id(gap.stream))
                if closed is None:
                    raise DataflowError('CAPACITY_PENDING', 'Original input stream saver set is not closed')
                for member in closed['members']:
                    command = self._commands.get(member['capture_id'])
                    if (command is None or member != self._member(command)
                            or member['capture_id'] not in self._applied):
                        raise DataflowError('CAPACITY_PENDING', 'Original saver fragment adoption is pending')

    def take_notices(self):
        """Return ACK facts only for actual adoption; exact retries requeue them."""
        from demiflow.execution.contracts.checkpoint_gap_control import checkpoint_gap_adopted
        with self._lock:
            values = tuple(checkpoint_gap_adopted(self._commands[key],
                bounds=self.handle.services.bounds) for key in sorted(self._notices))
            self._notices.clear()
            return values

    def is_applied(self, command):
        """Test an exact retry without changing a retired contribution."""
        with self._lock:
            key = command['material_capture_id']
            return key in self._applied and self._commands[key] == command
