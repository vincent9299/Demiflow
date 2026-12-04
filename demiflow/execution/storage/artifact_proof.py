"""Bounded checksum proofs, invalidated by replacement or metadata changes."""
from collections import OrderedDict
import hashlib
import math
import os
import stat
import threading
import time

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError


class ArtifactProofs:
    def __init__(self, capacity=256):
        if type(capacity) is not int or not 0 <= capacity < 2**63:
            raise ValueError('Artifact proof cache capacity must be a nonnegative int63')
        self.capacity = capacity
        self.values = OrderedDict()
        self._cache_bytes = 512
        self.lock = threading.Lock()
        self.hashed_bytes = self.hits = 0

    @staticmethod
    def signature(value):
        return (value.st_dev, value.st_ino, value.st_size, value.st_mtime_ns, value.st_ctime_ns)

    @staticmethod
    def _entry_bytes(path):
        # OrderedDict node, key/signature tuples, integers and both strings.
        return 1024 + 4 * len(path)

    def verify(self, path, size, sha256, *, bounds=None, retained=0, deadline=None):
        """Authenticate bytes without decoding or returning the body.

        ``bounds`` is the effective resident ceiling and ``retained`` already
        occupies that ceiling (zero for a caller's remaining-budget bounds).
        The absolute monotonic deadline includes lock waiting and cache hits.
        The original cache and one hash/FD workspace are serialized per run;
        each unbuffered read fits the remaining bytes, at most 64 KiB. Failures
        leave cache order, success counters and the original artifact intact.
        """
        from demiflow.execution.contracts.record_codec import admit_workspace, resident_limit
        if type(retained) is not int or not 0 <= retained < 2**63:
            raise DataflowError('INVALID_CONTRACT', 'Artifact proof retained bytes must be a nonnegative integer')
        if deadline is not None and (type(deadline) not in (int, float) or not math.isfinite(deadline)):
            raise DataflowError('INVALID_CONTRACT', 'Artifact proof requires a finite absolute deadline')

        def check_time():
            if deadline is not None and time.monotonic() >= deadline:
                raise DataflowError('DEADLINE_EXCEEDED', 'Artifact proof exceeded its original deadline')

        check_time()
        maximum = None if bounds is None else resident_limit(bounds)
        # Hash/FD/stat/key shells and one ancestor Path at a time. No buffered
        # file object or tuple of all ancestors can allocate an uncharged tail.
        path_text = str(path)
        workspace = 8192 + 16 * len(path_text)
        entry_bytes = self._entry_bytes(path_text) if self.capacity else 0
        if deadline is None:
            self.lock.acquire()
        elif not self.lock.acquire(timeout=min(threading.TIMEOUT_MAX, max(0, deadline - time.monotonic()))):
            check_time()
            raise DataflowError('DEADLINE_EXCEEDED', 'Artifact proof could not enter its original deadline')
        fd = None
        try:
            def allowance(minimum=0):
                check_time()
                overhead = workspace + self._cache_bytes + entry_bytes
                if bounds is not None:
                    admit_workspace(overhead + minimum, bounds, retained=retained)
                    return min(65536, maximum - retained - overhead)
                return 65536

            allowance()
            ancestor = path
            while True:
                check_time()
                if ancestor.is_symlink():
                    raise RecoveryContractError('Artifact proof path contains a symlink')
                parent = ancestor.parent
                if parent == ancestor:
                    break
                ancestor = parent
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
            before = os.fstat(fd)
            if not stat.S_ISREG(before.st_mode) or before.st_size != size:
                raise RecoveryContractError('Artifact proof size differs')
            key = (path_text, self.signature(before), sha256)
            # Recent writes cannot carry reusable proofs until older than the
            # filesystem granularity window; ctime defeats mtime restoration.
            stable = max(before.st_mtime_ns, before.st_ctime_ns) < time.time_ns() - 2_000_000_000
            cached = stable and key in self.values
            if key in self.values:
                entry_bytes = 0  # Existing key storage is already charged.
            if not cached:
                digest = hashlib.sha256()
                consumed = 0
                while True:
                    raw = os.read(fd, min(allowance(1), size - consumed + 1))
                    check_time()
                    if not raw:
                        break
                    consumed += len(raw)
                    if consumed > size:
                        raise RecoveryContractError('Artifact proof size changed')
                    digest.update(raw)
                    del raw
                if consumed != size or digest.hexdigest() != sha256:
                    raise RecoveryContractError('Artifact checksum differs')
            allowance()
            if (self.signature(before) != self.signature(os.fstat(fd)) or
                    self.signature(before) != self.signature(path.lstat())):
                raise RecoveryContractError('Artifact changed while verifying its proof')
            check_time()
            if cached:
                self.values.move_to_end(key)
                self.hits += 1
            else:
                self.hashed_bytes += size
                if self.capacity:
                    self.values[key] = True
                    self._cache_bytes += entry_bytes
                    while len(self.values) > self.capacity:
                        old, _ = self.values.popitem(last=False)
                        self._cache_bytes -= self._entry_bytes(old[0])
        finally:
            try:
                if fd is not None:
                    os.close(fd)
            finally:
                self.lock.release()


def verify_artifact(run, path, size, sha256, *, bounds=None, retained=0, deadline=None):
    """Verify bytes through the original run cache, using the caller's budget.

    Bounds, already resident bytes and the absolute deadline keep their exact
    meaning at ``ArtifactProofs.verify``; success returns None, never a body.
    """
    run.artifact_proof_verifier().verify(path, size, sha256,
        bounds=bounds, retained=retained, deadline=deadline)
