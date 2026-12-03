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
        self._queued = 0
        self._child_control = 0
        self._generation = 0
        self._save_active = False
        self._save_retained_by = None

    def _used(self):
        return (max(self._business, self._business_peak) + sum(self._capture.values())
                + self._save_peak + self._queued + self._child_control)

    @contextmanager
    def hold_child_control(self, size_bytes, *, owner):
        """Hold original IPC memory until the process owner has really closed it.

        The returned single-use context owns the release, including exceptional
        cleanup. It survives work rebinds just like this physical workspace.
        """
        if type(size_bytes) is not int or not 0 <= size_bytes < 2**63 or not owner:
            raise DataflowError('INVALID_CONTRACT', 'Child control needs bounded bytes and its original owner')
        with self._lock:
            if self._used() + size_bytes > self.limit:
                raise DataflowError('CAPACITY_PENDING', 'Child control awaits original physical workspace')
            self._child_control += size_bytes
        try:
            yield
        finally:
            with self._lock:
                self._child_control -= size_bytes
                self._generation += 1
            self._wake('child_control')

    def queue_capacity(self):
        with self._lock:
            return self._generation, max(0, self.limit - self._used())

    def hold_queue(self, size):
        """Admit the original descriptor, without reserving logical payload."""
        if type(size) is not int or size <= 0:
            raise DataflowError('INVALID_CONTRACT', 'Queue holding requires actual positive descriptor bytes')
        with self._lock:
            if self._used() + size > self.limit:
                return False
            self._queued += size
            return True

    def release_queue(self, size, *, to_business=False):
        """A real dequeue either transfers its same object or drops its root."""
        with self._lock:
            if type(size) is not int or not 0 < size <= self._queued:
                raise DataflowError('INVALID_CONTRACT', 'Queue returned bytes it does not own')
            self._queued -= size
            if to_business:
                self._business += size
                self._business_peak += size
            else:
                self._generation += 1
        if not to_business:
            self._wake('queue')

    def query(self):
        with self._lock:
            return max(0, self.limit - self._used())

    def observe_business(self, retained):
        with self._lock:
            released = retained < self._business
            self._business = max(0, retained)
            if released:
                self._generation += 1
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
            self._generation += 1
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
                used = (max(self._business, proposed) + captured + self._save_peak
                        + self._queued + self._child_control)
                if used > self.limit:
                    raise DataflowError('BUDGET_EXCEEDED', 'Physical codec waits for original checkpoint memory',
                        context={'codec_workspace_bytes': used, 'resident_limit_bytes': self.limit,
                                 'checkpoint_workspace_bytes': captured + self._save_peak,
                                 'queued_workspace_bytes': self._queued,
                                 'child_control_workspace_bytes': self._child_control})
                self._business_peak = proposed
            elif owner == 'save':
                # Only a codec explicitly supplied this immutable capture in
                # its retained input may subtract it. A direct codec with no
                # retained input still owns its entire measured temporary peak.
                proposed = max(self._save_peak, max(0, peak - min(captured, retained)))
                used = (max(self._business, self._business_peak) + captured + proposed
                        + self._queued + self._child_control)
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
                        self._generation += 1
            if released:
                self._wake('business')

    @contextmanager
    def save_scope(self, *, key=None, retained_roots=None):
        from demiflow.execution.contracts.record_codec import codec_workspace_scope
        if retained_roots is not None and key is None:
            raise DataflowError('INVALID_CONTRACT', 'Saving roots require their original capture identity')
        with self._lock:
            if self._save_active or self._save_retained_by is not None:
                raise DataflowError('CAPACITY_PENDING', 'Original save resources have not exited')
            self._save_active = True
        try:
            with codec_workspace_scope(lambda peak, retained, maximum: self.claim('save', peak, retained, maximum)):
                yield
        finally:
            pending = retained_roots is not None and retained_roots()
            with self._lock:
                self._save_active = False
                if pending:
                    self._save_retained_by = key
                else:
                    self._save_peak = 0
                    self._generation += 1
            if not pending:
                self._wake('save')

    def release_save_roots(self, key):
        """Return the original save peak only after its retained owners close."""
        with self._lock:
            if self._save_retained_by is None:
                return
            if self._save_active or self._save_retained_by != key:
                raise DataflowError('FENCED', 'Save cleanup differs from its original capture')
            self._save_peak = 0
            self._save_retained_by = None
            self._generation += 1
        self._wake('save')
