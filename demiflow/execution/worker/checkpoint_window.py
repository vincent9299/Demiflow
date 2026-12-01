"""Attempt-local admission to a sealed work's unconfirmed checkpoint window.

These counters do not issue grants or confirm progress. A reservation precedes
the original input callback and follows all asynchronous result owners. Only an
original captured boundary and its receipt retire the corresponding input units.
"""
from contextlib import contextmanager
from contextvars import ContextVar
import threading

from ..contracts.dataflow_errors import DataflowError


GROWTH_RESERVATION = ContextVar('demiflow_checkpoint_growth', default=None)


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
        self._outputs = {value.edge_id: [value.rows, value.payload_bytes, value.deliveries]
                         for value in entry.outputs}
        self._outputs[None] = [entry.terminal_rows, entry.terminal_payload_bytes, entry.terminal_rows]
        self._finished = False

    def hold(self):
        with self.window._lock:
            if self._finished:
                raise DataflowError('FENCED', 'Finished invocation cannot acquire a new output owner')
            self._holds += 1
        released = False
        def release():
            nonlocal released
            with self.window._lock:
                if released:
                    return
                released = True
            self.release()
        return release

    def release(self):
        with self.window._lock:
            if self._holds <= 0:
                raise DataflowError('INVALID_CONTRACT', 'Growth reservation returned twice')
            self._holds -= 1
            if self._holds:
                return
            self._finished = True
            self.window._active -= 1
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


class CheckpointWindow:
    """Consume the passive work window without depending on live resource grants."""
    def __init__(self, spec, *, wake):
        self.spec, self._wake = spec, wake
        self._lock = threading.Lock()
        self._next = self._confirmed = self._active = 0
        self._captures = {}
        self._pressure_sequence = 0
        self._pressure_sent = False

    @property
    def active(self):
        with self._lock:
            return self._active

    def reserve(self, entry):
        with self._lock:
            bound = self.spec.entries.get(entry)
            if bound is None or bound.input_rows != 1:
                raise DataflowError('INVALID_CONTRACT', 'Input lacks its sealed whole invocation proof')
            if self._next - self._confirmed >= self.spec.admission_units:
                return None
            if self._next >= 2**63 - 1:
                raise DataflowError('BUDGET_EXCEEDED', 'Finite work admission sequence exhausted')
            self._next += 1
            self._active += 1
            self._pressure_sent = False
            return GrowthReservation(self, self._next, bound)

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

    def capture(self, cut_id):
        with self._lock:
            if self._active:
                raise DataflowError('CAPACITY_PENDING', 'Checkpoint awaits admitted invocation output owners')
            previous = self._captures.get(cut_id)
            if previous is not None and previous != self._next:
                raise DataflowError('FENCED', 'Captured work admission boundary changed')
            if self._captures and cut_id not in self._captures:
                raise DataflowError('FENCED', 'Another original work capture is still pending')
            self._captures[cut_id] = self._next

    def acknowledge(self, cut_id):
        with self._lock:
            through = self._captures.pop(cut_id, None)
            if through is None:
                raise DataflowError('FENCED', 'Receipt lacks its original captured admission boundary')
            if not self._confirmed <= through <= self._next:
                raise DataflowError('FENCED', 'Receipt moved outside original admitted work')
            self._confirmed = through
            self._pressure_sent = False
        self._wake()
