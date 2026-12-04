"""Local temporary use within one already admitted allocation, across processes."""
from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path
import secrets
import tempfile
import threading
import time

from .contracts import ResourceError, document


def _error(message):
    return ResourceError('UNSATISFIABLE_CONSTRAINT', message)


def _safe(path):
    if not path.is_absolute() or '..' in path.parts or any(p.is_symlink() for p in (path, *path.parents)):
        raise _error('Allocation scratch directory is not an original absolute location')


@contextmanager
def _locked(root, deadline):
    fd = os.open(root / 'lock', os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
    try:
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise _error('Allocation scratch lock exhausted the loading deadline')
                time.sleep(min(.01, max(0, deadline - time.monotonic())))
        yield
    finally:
        os.close(fd)


class _BoundedFile:
    def __init__(self, stream, maximum, io_bytes, deadline):
        self._stream, self._maximum, self._io, self._deadline = stream, maximum, io_bytes, deadline
        self._lock = threading.RLock()

    def _check(self):
        if time.monotonic() >= self._deadline:
            raise _error('Allocation payload loading deadline expired')

    def write(self, value):
        with self._lock:
            self._check()
            if type(value) not in (bytes, bytearray, memoryview):
                raise TypeError('Temporary payload write requires bytes')
            # Buffer lengths can count multi-byte elements or array rows.
            # Account and slice the original contiguous bytes without a copy.
            with memoryview(value) as original, original.cast('B') as view:
                if self._stream.tell() + len(view) > self._maximum:
                    raise _error('Temporary payload exceeds its original admitted extent')
                count = 0
                while count < len(view):
                    self._check()
                    written = self._stream.write(view[count:count + self._io])
                    if not written:
                        raise OSError('Incomplete temporary payload write')
                    count += written
                return count

    def writelines(self, values):
        for value in values:
            self.write(value)

    def truncate(self, size=None):
        with self._lock:
            self._check()
            size = self._stream.tell() if size is None else size
            if type(size) is not int or not 0 <= size <= self._maximum:
                raise _error('Temporary truncate exceeds original admitted extent')
            return self._stream.truncate(size)

    def seek(self, offset, whence=0):
        with self._lock:
            self._check()
            result = self._stream.seek(offset, whence)
            if not 0 <= result <= self._maximum:
                raise _error('Temporary seek exceeds original admitted extent')
            return result

    def tell(self):
        with self._lock:
            return self._stream.tell()

    def read(self, size=-1):
        with self._lock:
            self._check()
            if size is None or size < 0 or size > self._io:
                raise _error('Temporary read requires its finite I/O window')
            return self._stream.read(size)

    def readline(self, size=-1):
        with self._lock:
            self._check()
            return self._stream.readline(self._io if size is None or size < 0 else min(size, self._io))

    def close(self):
        with self._lock:
            self._stream.close()


@contextmanager
def allocation_temporary_file(*, max_bytes, max_io_bytes, store, deadline_ms):
    """Borrow bounded scratch/FDs from the original v2 allocation until close.

    Reservation files record use inside the existing grant only. A crashed or
    unknown user retains that local reservation until the original allocation
    exits; no liveness guess, separate allocation, or store write is involved.
    """
    from .capacity import inherited_envelope
    for name, value in (('max_bytes', max_bytes), ('max_io_bytes', max_io_bytes), ('deadline_ms', deadline_ms)):
        if type(value) is not int or not 0 < value < 2**63:
            raise _error('Allocation scratch needs finite positive ' + name)
    envelope = inherited_envelope()
    if envelope is None:
        raise _error('Read-only program loading has no original allocation scratch grant')
    family = envelope['control_reserved']
    limit = envelope['scratch_bytes'] if family is None else family['scratch_bytes']
    if max_bytes > limit:
        raise _error('Program loading exceeds original allocation scratch_bytes')
    if max_io_bytes > envelope['memory_bytes']:
        raise _error('Program loading I/O exceeds original allocation memory_bytes')
    deadline = time.monotonic() + deadline_ms / 1000
    base = Path(envelope['resource_directory'])
    _safe(base)
    root = base / 'payload-scratch'
    root.mkdir(parents=True, exist_ok=True)
    _safe(root)
    hold = root / (secrets.token_hex(16) + '.json')
    admitted = False
    stream = None
    store.require_file_slots(1 + store.READ_FILES)
    # The lock exists before/after the temporary file. Its one descriptor
    # replaces that descriptor in the same slot, never both at once.
    slots = store.file_slots(1)
    slots.__enter__()
    try:
        with _locked(root, deadline):
            total = 0
            with store.file_slots(1), os.scandir(root) as entries:
                for index, entry in enumerate(entries):
                    if index >= 1024:
                        raise _error('Original allocation scratch hold count exceeds bound')
                    if entry.name == 'lock':
                        continue
                    if not entry.name.endswith('.json') or not entry.is_file(follow_symlinks=False):
                        raise _error('Unknown original allocation scratch hold')
                    with store.file_slots(1), open(entry.path, 'rb') as source:
                        raw = source.read(1025)
                    if len(raw) > 1024:
                        raise _error('Invalid original allocation scratch hold')
                    prior = json.loads(raw)
                    if (set(prior) != {'allocation_id', 'spec_hash', 'bytes'}
                            or prior['allocation_id'] != envelope['allocation_id']
                            or prior['spec_hash'] != envelope['spec_hash']
                            or type(prior['bytes']) is not int or prior['bytes'] < 0):
                        raise _error('Allocation scratch owner differs from original grant')
                    total += prior['bytes']
            if total + max_bytes > limit:
                raise _error('Original allocation scratch is still held by another loader')
            with store.file_slots(1):
                fd = os.open(hold, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
                try:
                    raw = document(dict(allocation_id=envelope['allocation_id'], spec_hash=envelope['spec_hash'], bytes=max_bytes), 1024)
                    if os.write(fd, raw) != len(raw):
                        raise OSError('Incomplete allocation scratch reservation')
                    admitted = True
                finally:
                    os.close(fd)
        try:
            stream = _BoundedFile(tempfile.TemporaryFile(mode='w+b', dir=root), max_bytes, max_io_bytes, deadline)
            yield stream
        finally:
            try:
                if stream is not None:
                    stream.close()  # No lock/FD refund if physical close fails.
            finally:
                if admitted and (stream is None or stream._stream.closed):
                    # No new waiting interval. A still-busy lock keeps the
                    # original reservation until its allocation retires.
                    with _locked(root, deadline):
                        hold.unlink()
    finally:
        if stream is None or stream._stream.closed:
            slots.__exit__(None, None, None)
        else:
            # Retain the actual FD window with the original live file. No
            # cancellation or failed close establishes physical completion.
            stream._unclosed_slots = slots
