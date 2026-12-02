"""Attempt-local admission to a sealed work's unconfirmed checkpoint window.

These counters do not issue grants or confirm progress. A reservation precedes
the original input callback and follows all asynchronous result owners. Only an
original captured boundary and its receipt retire the corresponding input units.
"""
from contextlib import contextmanager
from contextvars import ContextVar
import threading
import weakref

from ..contracts.dataflow_errors import DataflowError


GROWTH_RESERVATION = ContextVar('demiflow_checkpoint_growth', default=None)


def _output_vector(entry):
    values = {value.edge_id: [value.rows, value.payload_bytes, value.deliveries]
              for value in entry.outputs}
    values[None] = [entry.terminal_rows, entry.terminal_payload_bytes, entry.terminal_rows]
    return values


@contextmanager
def growth_scope(reservation):
    token = GROWTH_RESERVATION.set(reservation)
    try:
        yield
    finally:
        GROWTH_RESERVATION.reset(token)


class GrowthReservation:
    """One whole entry call, retained until every real result owner exits."""
    def __init__(self, window, sequence, entry):
        self.window, self.sequence, self.entry = window, sequence, entry
        self._holds = 1
        self._unsafe_holds = 1
        self._outputs = _output_vector(entry)
        self._finished = False

    def hold(self, *, snapshot_safe=False):
        with self.window._lock:
            if self._finished:
                raise DataflowError('FENCED', 'Finished invocation cannot acquire a new output owner')
            self._holds += 1
            self._unsafe_holds += int(not snapshot_safe)
        released = False
        def release():
            nonlocal released
            with self.window._lock:
                if released:
                    return
                released = True
            self.release(snapshot_safe=snapshot_safe)
        return release

    def release(self, *, snapshot_safe=False):
        with self.window._lock:
            if self._holds <= 0:
                raise DataflowError('INVALID_CONTRACT', 'Growth reservation returned twice')
            self._holds -= 1
            self._unsafe_holds -= int(not snapshot_safe)
            if self._holds:
                return
            self._finished = True
            self.window._active -= 1
            self.window._active_sequences.pop(self.sequence)
            # Only unused planned output retires with the invocation. Published
            # bodies keep their own original producer release callback below.
            for edge, remaining in self._outputs.items():
                self.window._return_output(edge, remaining)
                remaining[:] = [0, 0, 0]
        self.window._wake()

    def output(self, edge_id, payload_bytes):
        """Convert reserved output into actual use before its original publish."""
        with self.window._lock:
            remaining = self._outputs.get(edge_id)
            if (self._finished or remaining is None or remaining[0] < 1
                    or remaining[1] < payload_bytes or remaining[2] < 1):
                raise DataflowError('INVALID_CONTRACT', 'Actual output exceeds its whole invocation reservation')
            remaining[0] -= 1
            remaining[1] -= payload_bytes
            remaining[2] -= 1
        window, actual, released = self.window, (1, payload_bytes, 1), False
        def physical_release():
            nonlocal released
            with window._lock:
                if released:
                    return
                released = True
                window._return_output(edge_id, actual)
            window._wake()
        return physical_release


class CheckpointWindow:
    """Consume the passive work window without depending on live resource grants."""
    def __init__(self, spec, *, wake, restore_cut_id=None, max_row_bytes=None):
        self.spec = spec
        self._restore_cut_id = restore_cut_id
        self._restore_sequence = None
        self._restored_outputs = {}
        self._max_row_bytes = max_row_bytes
        # A physical output may outlive the work runner. Its small budget
        # callback must not retain that runner's inputs, kernels or services.
        if getattr(wake, '__self__', None) is not None:
            owner = weakref.WeakMethod(wake)
            def wake_owner():
                callback = owner()
                if callback is not None:
                    callback()
            self._wake = wake_owner
        else:
            self._wake = wake
        self._lock = threading.Lock()
        self._next = self._confirmed = self._active = 0
        self._captures = {}
        self._active_sequences = {}
        self._confirmed_pending = frozenset()
        self._pressure_sequence = 0
        self._pressure_sent = False
        self._output_limits = {}
        self._delivery_limit = 0
        for entry in spec.entries.values():
            vector = _output_vector(entry)
            self._delivery_limit = max(self._delivery_limit,
                sum(value[2] for value in vector.values()) * 2 * spec.admission_units)
            for edge, values in vector.items():
                limit = self._output_limits.setdefault(edge, [0, 0, 0])
                for index, value in enumerate(values):
                    limit[index] = max(limit[index], value * 2 * spec.admission_units)
        self._output_held = {edge: [0, 0, 0] for edge in self._output_limits}

    def restore_outputs(self, value):
        """Occupy the same window until a later original ACK proves consumption.

        Live body callbacks never return this saved-material occupancy. Its
        generation is fixed by the original restore contribution; old receipts
        cannot replenish it or return any newly published physical output.
        """
        with self._lock:
            if self._restore_cut_id is None or value['restore_cut_id'] != self._restore_cut_id:
                raise DataflowError('FENCED', 'Output occupancy differs from the original recovery generation')
            projected = {}
            for edge, counts in value['outputs'].items():
                limit = self._output_limits.get(edge)
                rows, deliveries = counts['rows'], counts['deliveries']
                if limit is None or rows > limit[0] or deliveries > limit[2]:
                    raise DataflowError('INVALID_CONTRACT', 'Saved output exceeds its original sealed window')
                # Both are independent original upper bounds: each Record
                # obeys R and this complete saved subset obeyed the same
                # aggregate physical output window before the crash.
                projected[edge] = [rows, min(rows * self._max_row_bytes, limit[1]), deliveries]
            if sum(v[2] for v in projected.values()) > self._delivery_limit:
                raise DataflowError('INVALID_CONTRACT', 'Saved deliveries exceed the original complete vector')
            sequence = value['sequence']
            if self._restore_sequence is not None:
                if (sequence < self._restore_sequence
                        or set(projected) != set(self._restored_outputs)
                        or any(projected[edge][i] > previous[i]
                               for edge, previous in self._restored_outputs.items() for i in range(3))
                        or sequence == self._restore_sequence and projected != self._restored_outputs):
                    raise DataflowError('FENCED', 'Restored output occupancy cannot increase or rewind')
            elif self._next or self._active:
                raise DataflowError('FENCED', 'Recovery occupancy must precede new business admission')
            updated = {edge: list(held) for edge, held in self._output_held.items()}
            for edge in projected:
                previous = self._restored_outputs.get(edge, [0, 0, 0])
                held = updated[edge]
                for i in range(3):
                    held[i] += projected[edge][i] - previous[i]
                    if not 0 <= held[i] <= self._output_limits[edge][i]:
                        raise DataflowError('INVALID_CONTRACT', 'Restored and live output exceed one original window')
            if sum(held[2] for held in updated.values()) > self._delivery_limit:
                raise DataflowError('INVALID_CONTRACT', 'Restored and live deliveries exceed one original window')
            self._output_held = updated
            self._restored_outputs, self._restore_sequence = projected, sequence
        self._wake()

    def _return_output(self, edge, values):
        held = self._output_held[edge]
        if any(value > held[index] for index, value in enumerate(values)):
            raise DataflowError('INVALID_CONTRACT', 'Original physical output returned more than it owns')
        for index, value in enumerate(values):
            held[index] -= value

    @property
    def restored_metadata_bytes(self):
        from ..contracts.record_codec import metadata_bytes
        with self._lock:
            return metadata_bytes((self._restore_cut_id, self._restore_sequence, self._restored_outputs))

    @property
    def active(self):
        with self._lock:
            return self._active

    def reserve(self, entry, *, finishing=False):
        """Admit one original input or its actual final partial-batch invocation.

        A finishing unit bounds output metadata identically. It never advances
        a source, processed row, finite cursor or EOI fact; those stay with the
        original caller after the complete invocation has actually returned.
        """
        values = self.reserve_many(entry, 1, finishing=finishing)
        return None if values is None else values[0]

    def reserve_many(self, entry, count, *, finishing=False):
        """Reserve every original input in one transfer before its first call.

        No prefix is admitted when the complete block cannot fit. Each member
        still owns its own sequence, semantic call and output-release vector.
        """
        if type(count) is not int or not 0 < count <= self.spec.admission_units:
            raise DataflowError('INVALID_CONTRACT', 'Transfer exceeds its sealed invocation window')
        with self._lock:
            if self._restore_cut_id is not None and self._restore_sequence is None:
                return None
            bound = self.spec.entries.get(entry)
            if (bound is None or bound.input_rows != 1 or type(finishing) is not bool
                    or finishing and (bound.entry[1] is None or count != 1)):
                raise DataflowError('INVALID_CONTRACT', 'Input lacks its sealed whole invocation proof')
            if self._next - self._confirmed + len(self._confirmed_pending) + count > self.spec.admission_units:
                return None
            vector = _output_vector(bound)
            if any(self._output_held[edge][index] + value * count > self._output_limits[edge][index]
                   for edge, values in vector.items() for index, value in enumerate(values)):
                return None
            if (sum(values[2] for values in self._output_held.values())
                    + count * sum(values[2] for values in vector.values()) > self._delivery_limit):
                return None
            if self._next + count > 2**63 - 1:
                raise DataflowError('BUDGET_EXCEEDED', 'Finite work admission sequence exhausted')
            values = tuple(GrowthReservation(self, self._next + index + 1, bound)
                           for index in range(count))
            self._next += count
            self._active += count
            self._pressure_sent = False
            for edge, limits in vector.items():
                for index, value in enumerate(limits):
                    self._output_held[edge][index] += value * count
            for value in values:
                self._active_sequences[value.sequence] = value
            return values

    def undo_empty(self, reservation):
        """An original source returned EOI/pending without admitting any input."""
        with self._lock:
            if (reservation.window is not self or reservation.sequence != self._next
                    or reservation._holds != 1 or reservation._finished):
                raise DataflowError('INVALID_CONTRACT', 'Empty source did not retain its original unused reservation')
            self._next -= 1
        reservation.release()

    def pressure(self, partition_id):
        with self._lock:
            if self._pressure_sent:
                return None
            if self._pressure_sequence >= 2**63 - 1:
                raise DataflowError('BUDGET_EXCEEDED', 'Finite pressure sequence exhausted')
            self._pressure_sequence += 1
            self._pressure_sent = True
            return dict(partition_id=partition_id, sequence=self._pressure_sequence)

    @property
    def snapshot_ready(self):
        with self._lock:
            return not any(value._unsafe_holds for value in self._active_sequences.values())

    def capture(self, cut_id, *, safe_pending=False):
        with self._lock:
            if self._active and (not safe_pending or any(value._unsafe_holds for value in self._active_sequences.values())):
                raise DataflowError('CAPACITY_PENDING', 'Checkpoint awaits admitted invocation output owners')
            boundary = self._next, frozenset(self._active_sequences)
            previous = self._captures.get(cut_id)
            if previous is not None and previous != boundary:
                raise DataflowError('FENCED', 'Captured work admission boundary changed')
            if self._captures and cut_id not in self._captures:
                raise DataflowError('FENCED', 'Another original work capture is still pending')
            self._captures[cut_id] = boundary

    def acknowledge(self, cut_id):
        with self._lock:
            boundary = self._captures.pop(cut_id, None)
            if boundary is None:
                raise DataflowError('FENCED', 'Receipt lacks its original captured admission boundary')
            through, pending = boundary
            if not self._confirmed <= through <= self._next:
                raise DataflowError('FENCED', 'Receipt moved outside original admitted work')
            self._confirmed = through
            self._confirmed_pending = pending
            self._pressure_sent = False
        self._wake()
