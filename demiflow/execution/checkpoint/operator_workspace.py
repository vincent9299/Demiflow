"""Actual material verification inside the original serial Driver workspace."""
from contextlib import contextmanager
import time

from ..contracts.dataflow_errors import DataflowError
from ..contracts.record_codec import codec_workspace_scope, metadata_bytes


class OperatorVerificationWorkspace:
    """Meter temporary material beside retained heads in one borrowed O grant.

    The caller already acquired the original journal service's operation lane.
    This view cannot allocate capacity or extend that hold beyond dispatch.
    Native body terms remain fully charged; verification takes no alias credit.
    """

    def __init__(self, *, capacity, bounds, deadline):
        if type(capacity) is not int or not 0 < capacity <= bounds.max_resident_bytes:
            raise DataflowError('INVALID_CONTRACT', 'Operator verification needs its original operation capacity')
        self.capacity, self.bounds, self.deadline = capacity, bounds, deadline
        self.retained = 0

    def admit(self, peak):
        """Check actual codec/copy coexistence before constructing its output."""
        if time.monotonic() >= self.deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'Operator verification exceeded its original operation deadline')
        if type(peak) is not int or peak < 0 or self.retained + peak > self.capacity:
            raise DataflowError('BUDGET_EXCEEDED', 'Operator verification exceeds its original operation workspace')

    def _codec(self, peak, retained, maximum, *, native_basis):
        self.admit(peak)

    @contextmanager
    def scope(self):
        """Keep every nested reader/codec inside the same actual dispatch."""
        with codec_workspace_scope(self._codec, available=lambda: self.capacity - self.retained):
            self.admit(0)
            yield self

    @contextmanager
    def holding(self, value, *, extra_bytes=0):
        """Retain original immutable metadata through subsequent nested reads."""
        if type(extra_bytes) is not int or extra_bytes < 0:
            raise DataflowError('INVALID_CONTRACT', 'Metadata bookkeeping requires a nonnegative byte bound')
        amount = metadata_bytes(value) + extra_bytes
        self.admit(amount)
        self.retained += amount
        try:
            yield value
        finally:
            self.retained -= amount

    def frame_call(self, function, *args, retained=0, **kwargs):
        """Use the original codec, adding the current reader's explicit roots."""
        self.admit(0)
        return function(*args, resident_bytes=self.capacity, retained=retained, **kwargs)
