"""One action's optional bounded background consumer of numeric samples.

The owner is the original Telemetry object. The driver must keep its admitted
control reservation until ``exited``; close never pretends a blocked write has
already released memory. No run lease, record or artifact reader enters here.
"""
from collections import deque
import math
from threading import Event, Lock, Thread
import time

from .diagnostic_buffer import CATEGORIES, SAMPLE, valid_samples


class SampleExporter:
    SQLITE_CACHE_BYTES = 8192
    # This is an owned working allowance, not a process/native-library RSS cap.
    # The 8 KiB configured page cache, no prepared-statement cache or mmap, plus
    # connection/pager working shells share the original admitted capacity.
    SQLITE_BYTES = SQLITE_CACHE_BYTES + 24576
    FIXED_BYTES = 16384 + SQLITE_BYTES  # Shells and one bounded JSON encoding workspace.
    GROUP_BYTES = 2048
    BUCKET_BYTES = 384  # Dict growth and the temporary sorted quantile view coexist.

    def __init__(self, owner, *, capacity_bytes, action_id, occurrences, probabilities):
        from .run_telemetry import MAX_BYTES
        if (type(capacity_bytes) is not int or not self.FIXED_BYTES <= capacity_bytes <= MAX_BYTES
                or type(action_id) is not str or not 1 <= len(action_id) <= 256
                or type(occurrences) is not tuple or not occurrences
                or len(occurrences) != len(set(occurrences))
                or any(type(item) is not str or not 1 <= len(item) <= 256 for item in occurrences)
                or type(probabilities) is not tuple or not 1 <= len(probabilities) <= 2):
            raise ValueError('Invalid optional exporter capacity or action binding')
        selected = {}
        for category, probability in probabilities:
            if (category not in CATEGORIES or CATEGORIES[category] in selected
                    or type(probability) not in (int, float) or not math.isfinite(probability)
                    or not 0 < probability <= 1):
                raise ValueError('Invalid optional exporter probabilities')
            selected[CATEGORIES[category]] = (category, float(probability))
        fixed = self.FIXED_BYTES + sum(128 + 4 * len(item) for item in (action_id, *occurrences))
        if fixed + self.GROUP_BYTES + self.BUCKET_BYTES > capacity_bytes:
            raise ValueError('Optional exporter binding exceeds its original reservation')
        self.owner, self.capacity_bytes = owner, capacity_bytes
        self.action_id, self.occurrences, self.categories = action_id, occurrences, selected
        self._used = fixed
        self._queue, self._groups = deque(), {}
        self._lock, self._wake, self.exited = Lock(), Event(), Event()
        self._flush_requested = Event()
        self._closing, self.unavailable = False, False
        self._starting = False
        self.thread = Thread(target=owner._drain_samples, name='demiflow-optional-diagnostics', daemon=True)

    def start(self):
        with self._lock:
            if self._closing or self._starting or self.thread.ident is not None:
                raise ValueError('Optional exporter cannot start twice or after close')
            self._starting = True
        try:
            self.thread.start()
        except BaseException:
            # A failed constructor cannot orphan a registered byte hold. A
            # thread that actually started still owns cleanup in its finally.
            if self.thread.ident is None and not self.thread.is_alive():
                self._closing = True
                self._clear()
                self.exited.set()
            raise
        finally:
            with self._lock:
                self._starting = False

    def _clear(self):
        with self._lock:
            self._clear_locked()

    def _clear_locked(self):
        self._queue.clear()
        self._groups.clear()
        self.occurrences, self.categories = (), {}
        self.action_id = None
        self._used = 0

    def release_unstarted(self):
        """Reap a never-started closed owner without waiting for its lock."""
        if not self._closing or not self._lock.acquire(blocking=False):
            return
        try:
            if not self._starting and self.thread.ident is None and not self.thread.is_alive():
                self._clear_locked()
                self.exited.set()
        finally:
            self._lock.release()

    def submit(self, *, action_id, allocation_id, boot_id, work_id, assignment_epoch, samples):
        if (self._closing or self.exited.is_set() or action_id != self.action_id
                or any(type(item) is not str or not 1 <= len(item) <= 256
                       for item in (allocation_id, boot_id, work_id))
                or type(assignment_epoch) is not int or not 0 < assignment_epoch < 2**64
                or type(samples) is not bytes or not samples or len(samples) + 256 > self.capacity_bytes
                or not valid_samples(samples, occurrence_count=len(self.occurrences),
                                     assignment_epoch=assignment_epoch, categories=self.categories)
                or not self._lock.acquire(blocking=False)):
            return False
        try:
            cost = len(samples) + 256
            if self._closing or self._used + cost > self.capacity_bytes:
                return False
            # Authentication strings were checked and need no queued copy.
            # The bytes contain only numbers and are immutable, so borrow them.
            self._queue.append((samples, cost))
            self._used += cost
        finally:
            self._lock.release()
        self._wake.set()
        return True

    def request_flush(self):
        """Coalesce requests in one bit; the caller never performs SQLite I/O."""
        if not self._closing and not self.exited.is_set():
            self._flush_requested.set()
            self._wake.set()

    def _consume(self, raw):
        from .run_telemetry import LatencySummary
        for occurrence, category, duration, size, error, epoch in SAMPLE.iter_unpack(raw):
            if self._closing:
                return
            key = (occurrence, category)
            bucket = min(345601, (duration + 249999999) // 250000000)
            with self._lock:
                group = self._groups.get(key)
                extra = (self.GROUP_BYTES if group is None else 0)
                if group is None or bucket not in group['latency'].buckets:
                    extra += self.BUCKET_BYTES
                if (self._used + extra > self.capacity_bytes or duration >= 2**63
                        or group is not None and
                        (group['count'] + 1 >= 2**63 or group['total_ns'] + duration >= 2**63)):
                    continue
                if group is None:
                    group = self._groups[key] = dict(count=0, total_ns=0, min_ns=duration,
                        max_ns=duration, error_count=0, latency=LatencySummary(), dirty=False)
                self._used += extra
                group['latency'].observe(duration / 1e9)
                group['count'] += 1
                group['total_ns'] += duration
                group['min_ns'] = min(group['min_ns'], duration)
                group['max_ns'] = max(group['max_ns'], duration)
                group['error_count'] += bool(error)
                group['dirty'] = True

    def _flush(self):
        # Only this thread touches group contents; producers only read _used
        # under its lock. One summary is encoded at a time, never all groups.
        for (occurrence, category), group in self._groups.items():
            if self._closing:
                return
            if not group['dirty']:
                continue
            histogram = group['latency'].summary()
            category, probability = self.categories[category]
            summary = dict(kind='engine_sample', time=time.time(), action_id=self.action_id,
                occurrence_id=self.occurrences[occurrence], category=category, probability=probability,
                coverage='partial', **{k: group[k] for k in ('count', 'total_ns', 'min_ns', 'max_ns', 'error_count')},
                overflow_count=histogram['overflow_count'])
            for key in ('p50', 'p95'):
                value = histogram[key + '_upper_s']
                summary[key + '_ns'] = None if value is None else int(value * 1e9)
            self.owner.write(summary)
            group['dirty'] = False

    def run(self):
        try:
            self.owner._open_database(timeout=0)
            next_flush = time.monotonic() + 1
            while not self._closing:
                self._wake.wait(max(0, next_flush - time.monotonic()))
                self._wake.clear()
                while not self._closing:
                    with self._lock:
                        item = self._queue.popleft() if self._queue else None
                    if item is None:
                        break
                    raw, cost = item
                    try:
                        self._consume(raw)
                    finally:
                        del raw, item
                        with self._lock:
                            self._used -= cost
                if self._flush_requested.is_set() or time.monotonic() >= next_flush:
                    self._flush_requested.clear()
                    self._flush()
                    next_flush = time.monotonic() + 1
        except Exception:
            self.unavailable = True  # This exception cannot change business state.
        finally:
            self._closing = True
            if self.owner.db is not None:
                try:
                    self.owner.db.close()
                except Exception:
                    self.unavailable = True
                self.owner.db = None
            self._clear()
            self.exited.set()

    def close(self):
        self._closing = True
        self._wake.set()
        self.release_unstarted()
