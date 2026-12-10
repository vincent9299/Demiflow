"""Optional fixed-size samples; no business body, durable fact or authority.

The worker's existing control pump exports this ring. It creates no thread and
all operations on a busy ring drop samples. The caller admits capacity from an
existing instance grant before constructing it.
"""
import math
import random
import struct
from threading import Lock


SAMPLE = struct.Struct('<6Q')
CATEGORIES = {'callback_timing': 1, 'request_timing': 2}
# Object/lock/PRNG/probability metadata plus transient packing views. Payload
# accounting below separately covers ring + fixed scratch + one returned bytes.
FIXED_BYTES = 8192


def valid_samples(raw, *, occurrence_count, assignment_epoch, categories):
    """Validate only the small neutral samples, never a business control frame."""
    if type(raw) is not bytes or not raw or len(raw) % SAMPLE.size:
        return False
    for occurrence, category, duration, size, error, epoch in SAMPLE.iter_unpack(raw):
        if (occurrence >= occurrence_count or category not in categories or error > 3
                or epoch != assignment_epoch or epoch == 0):
            return False
    return True


class DiagnosticBuffer:
    """One pre-admitted ring for a physical worker's selected timing samples."""
    def __init__(self, *, probabilities, capacity_bytes, assignment_epoch, occurrence_count):
        if (type(capacity_bytes) is not int or capacity_bytes < FIXED_BYTES + 3 * SAMPLE.size
                or type(occurrence_count) is not int or not 0 < occurrence_count < 2**63
                or assignment_epoch is not None and
                   (type(assignment_epoch) is not int or not 0 < assignment_epoch < 2**64)
                or type(probabilities) is not tuple or not 1 <= len(probabilities) <= len(CATEGORIES)):
            raise ValueError('Diagnostic buffer requires finite admitted capacity and identities')
        selected = {}
        for item in probabilities:
            if type(item) is not tuple or len(item) != 2:
                raise ValueError('Invalid diagnostic selection')
            category, probability = item
            if (category not in CATEGORIES or category in selected
                    or type(probability) not in (int, float) or not math.isfinite(probability)
                    or not 0 < probability <= 1):
                raise ValueError('Invalid diagnostic probability')
            selected[category] = float(probability)
        self.capacity_bytes = capacity_bytes
        self._slots = (capacity_bytes - FIXED_BYTES) // (3 * SAMPLE.size)
        self._ring = bytearray(self._slots * SAMPLE.size)
        self._scratch = bytearray(len(self._ring))
        self._probabilities = selected
        self._random = random.Random()
        self._lock = Lock()
        self._head = self._count = 0
        self.assignment_epoch = assignment_epoch
        self.occurrence_count = occurrence_count
        self._closed = False

    def _release(self):
        if self._closed:
            self._ring = self._scratch = None
            self._random = None
            self._probabilities = {}
            self._count = 0
        self._lock.release()

    def bind_epoch(self, assignment_epoch):
        """Drop the previous work's samples before binding the new work epoch."""
        if type(assignment_epoch) is not int or not 0 < assignment_epoch < 2**64:
            return False
        if self._closed or not self._lock.acquire(blocking=False):
            return False
        try:
            if self._closed:
                return False
            self._head = self._count = 0
            self.assignment_epoch = assignment_epoch
            return True
        finally:
            self._release()

    def should_sample(self, category):
        """Choose before the caller reads a diagnostic clock or builds details."""
        if self._closed or type(category) is not str or not self._lock.acquire(blocking=False):
            return False
        try:
            if self._closed:
                return False
            probability = self._probabilities.get(category, 0)
            return self.assignment_epoch is not None and probability > 0 and self._random.random() < probability
        finally:
            self._release()

    def offer(self, occurrence_index, category, value0, value1, error_kind, assignment_epoch):
        """Offer six bounded numbers, rejecting stale epochs without waiting."""
        if (self._closed or type(category) is not str or category not in self._probabilities
                or any(type(value) is not int or not 0 <= value < 2**64
                       for value in (occurrence_index, value0, value1, error_kind, assignment_epoch))
                or occurrence_index >= self.occurrence_count or error_kind > 3
                or assignment_epoch != self.assignment_epoch or not assignment_epoch
                or not self._lock.acquire(blocking=False)):
            return False
        try:
            if self._closed or assignment_epoch != self.assignment_epoch or self._count == self._slots:
                return False
            position = ((self._head + self._count) % self._slots) * SAMPLE.size
            SAMPLE.pack_into(self._ring, position, occurrence_index, CATEGORIES[category],
                             value0, value1, error_kind, assignment_epoch)
            self._count += 1
            return True
        finally:
            self._release()

    def drain(self, *, max_bytes, assignment_epoch):
        """Copy at most one accounted frame into the existing control channel."""
        if (self._closed or type(max_bytes) is not int or max_bytes < SAMPLE.size
                or not self._lock.acquire(blocking=False)):
            return b''
        try:
            if self._closed:
                return b''
            if assignment_epoch != self.assignment_epoch:
                self._head = self._count = 0
                return b''
            count = min(self._count, max_bytes // SAMPLE.size)
            size = count * SAMPLE.size
            if not size:
                return b''
            start = self._head * SAMPLE.size
            first = min(size, len(self._ring) - start)
            ring, scratch = memoryview(self._ring), memoryview(self._scratch)
            scratch[:first] = ring[start:start + first]
            if first < size:
                scratch[first:size] = ring[:size - first]
            result = bytes(scratch[:size])
            self._head = (self._head + count) % self._slots
            self._count -= count
            return result
        finally:
            self._release()

    def close(self):
        """Stop accepting immediately; the current short owner frees its buffers."""
        self._closed = True
        if self._lock.acquire(blocking=False):
            self._release()
