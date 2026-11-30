"""Synchronize use of one already-granted physical Worker memory window.

No reservation is acquired from 07/08 here. The limit is the original immutable
assignment. Business publishes its own observed retained bytes; saving never
reads a mutable runner. A failed save claim unwinds its real I/O before retry.
"""
from contextlib import contextmanager
import threading

from demiflow.execution.contracts.dataflow_errors import DataflowError


class FrameWorkspace:
    def __init__(self, limit, wake):
        self.limit, self._wake = limit, wake
        self._lock = threading.Lock()
        self._business = self._business_peak = self._save_peak = 0
        self._capture = {}
        self._business_depth = 0

    def _used(self):
        return max(self._business, self._business_peak) + sum(self._capture.values()) + self._save_peak

    def query(self):
        with self._lock:
            return max(0, self.limit - self._used())

    def observe_business(self, retained):
        with self._lock:
            released = retained < self._business
            self._business = max(0, retained)
        if released:
            self._wake('business')

    def hold_capture(self, key, retained, *, from_business=False):
        with self._lock:
            old = self._capture.get(key, 0)
            transferred = min(retained, max(0, self._business_peak - self._business)) if from_business else 0
            proposed = self._used() - old + retained - transferred
            if proposed > self.limit:
                raise DataflowError('CAPACITY_PENDING', 'Physical capture memory is still occupied')
            self._business_peak -= transferred
            self._capture[key] = retained

    def release_capture(self, key):
        with self._lock:
            self._capture.pop(key, None)
        self._wake('capture')

    @property
    def save_occupied(self):
        with self._lock:
            return self._save_peak > 0 or bool(self._capture)

    def claim(self, owner, peak, retained=0, maximum=None):
        """Actual codec peak, atomically composed with the other active owner.

        Business peak already includes its observed retained bytes. Save peak
        subtracts only this registered immutable capture, never live business.
        A rejected saving growth retains its earlier claim until real unwind.
        """
        with self._lock:
            captured = sum(self._capture.values())
            if owner == 'business':
                proposed = max(self._business_peak, peak)
                used = max(self._business, proposed) + captured + self._save_peak
                if used > self.limit:
                    raise DataflowError('BUDGET_EXCEEDED', 'Physical codec waits for original checkpoint memory',
                        context={'codec_workspace_bytes': used, 'resident_limit_bytes': self.limit,
                                 'checkpoint_workspace_bytes': captured + self._save_peak})
                self._business_peak = proposed
            elif owner == 'save':
                # Only a codec explicitly supplied this immutable capture in
                # its retained input may subtract it. A direct codec with no
                # retained input still owns its entire measured temporary peak.
                proposed = max(self._save_peak, max(0, peak - min(captured, retained)))
                used = max(self._business, self._business_peak) + captured + proposed
                if used > self.limit:
                    raise DataflowError('CAPACITY_PENDING', 'Checkpoint codec awaits original physical workspace',
                        context={'checkpoint_memory_pending': True})
                self._save_peak = proposed
            else:
                raise DataflowError('INVALID_CONTRACT', 'Unknown local frame owner')

    @contextmanager
    def business_scope(self):
        from demiflow.execution.contracts.record_codec import codec_workspace_scope
        with self._lock:
            self._business_depth += 1
        failed = False
        try:
            # Frame/manifest generators run after _frame_call returns. Keep
            # their actual admissions inside the original business lifetime.
            with codec_workspace_scope(lambda peak, retained, maximum: self.claim('business', peak, retained, maximum)):
                yield
        except BaseException:
            failed = True
            raise
        finally:
            with self._lock:
                self._business_depth -= 1
                released = not failed and not self._business_depth and self._business_peak > self._business
                if not failed and not self._business_depth:
                    self._business_peak = 0
            if released:
                self._wake('business')

    @contextmanager
    def save_scope(self):
        from demiflow.execution.contracts.record_codec import codec_workspace_scope
        try:
            with codec_workspace_scope(lambda peak, retained, maximum: self.claim('save', peak, retained, maximum)):
                yield
        finally:
            with self._lock:
                self._save_peak = 0
            self._wake('save')
