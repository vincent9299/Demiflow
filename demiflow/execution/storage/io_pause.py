"""Physical-operation admission for one original store and its borrowed views.

This counts real calls/iterators and only freezes local I/O. It grants no GC
permission, retires no object, and refunds no artifact or execution budget.
"""
from contextlib import contextmanager
from functools import wraps
import threading
import weakref

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identifier


class StoreIOGate:
    def __init__(self):
        self.lock = threading.RLock()
        self.depths = {}
        self.active = 0
        self.pause_id = None
        self.last_resumed = None
        self.scratches = weakref.WeakValueDictionary()
        self._wakeup = None

    def set_wakeup(self, callback):
        if callback is not None:
            try:
                callback = weakref.WeakMethod(callback)
            except TypeError as exc:
                raise DataflowError('INVALID_CONTRACT', 'Storage wakeup requires a weak bound notification method') from exc
        with self.lock:
            self._wakeup = callback
            ready = self._ready_wakeup()
        if ready is not None:
            ready()

    def _ready_wakeup(self):
        return (self._wakeup() if self.pause_id is not None and self.active == 0
                and self._wakeup is not None else None)

    def acquire(self, *, nestable=True):
        with self.lock:
            owner = threading.get_ident()
            depth = self.depths.get(owner, 0)
            if self.pause_id is not None and not depth:
                raise DataflowError('CAPACITY_PENDING', 'Original artifact storage is paused')
            self.active += 1
            if nestable:
                self.depths[owner] = depth + 1
            return owner if nestable else None

    def release(self, owner):
        with self.lock:
            self.active -= 1
            if owner is not None:
                self.depths[owner] -= 1
                if not self.depths[owner]:
                    del self.depths[owner]
            notify = self._ready_wakeup()
        if notify is not None:
            notify()

    @contextmanager
    def operation(self, *, nestable=True):
        owner = self.acquire(nestable=nestable)
        try:
            yield
        finally:
            self.release(owner)

    def retain_native_lease(self):
        # Called during an admitted construction; close may run on another
        # thread. This surviving FD is a hold, not nested call permission.
        with self.lock:
            self.active += 1

    def release_native_lease(self):
        with self.lock:
            self.active -= 1
            notify = self._ready_wakeup()
        if notify is not None:
            notify()

    def begin_pause(self, pause_id):
        identifier(pause_id)
        with self.lock:
            if self.pause_id is None and self.last_resumed == pause_id:
                raise DataflowError('FENCED', 'Completed artifact pause cannot be reopened')
            if self.pause_id not in (None, pause_id):
                raise DataflowError('FENCED', 'Artifact pause belongs to a different original operation')
            self.pause_id = pause_id
            if self.active:
                raise DataflowError('CAPACITY_PENDING', 'Original artifact I/O has not actually exited')

    def resume(self, pause_id):
        with self.lock:
            if self.pause_id != pause_id:
                raise DataflowError('FENCED', 'Artifact resume differs from its original pause')
            self.last_resumed, self.pause_id = pause_id, None

    def register_scratch(self, scratch):
        with self.lock:
            self.scratches[scratch.operation] = scratch

    def remove_scratch(self, scratch):
        with self.lock:
            if self.scratches.get(scratch.operation) is scratch:
                del self.scratches[scratch.operation]


def store_operation(function):
    @wraps(function)
    def call(self, *args, **kwargs):
        with self._io_gate.operation():
            return function(self, *args, **kwargs)
    return call


def store_iterator(function):
    @wraps(function)
    def iterate(self, *args, **kwargs):
        # A yielded iterator remains active, but its caller is no longer
        # executing inside it and gains no permission for new nested I/O.
        with self._io_gate.operation(nestable=False):
            yield from function(self, *args, **kwargs)
    return iterate


def scratch_operation(function):
    @wraps(function)
    def call(self, *args, **kwargs):
        with self.store._io_gate.operation():
            return function(self, *args, **kwargs)
    return call
