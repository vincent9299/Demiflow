"""Random-access kernel scratch charged to the original artifact authority.

The registered staging inode and held lease are identical to immutable artifact
staging. A killed worker leaves a journal-owned pending file that the existing
reconciler can remove; it never leaves an uncharged native temporary directory.
"""
import os
import threading

from demiflow.execution.contracts.dataflow import ArtifactCommand, ArtifactRef
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.storage.staging import StagingLease, staging_paths
from demiflow.execution.storage.objects import _file_digest, _sync_directory
from demiflow.execution.contracts.recovery_contract import identity, RecoveryContractError
from .io_pause import scratch_operation


class KernelScratch:
    def __init__(self, store, *, max_bytes, max_io_bytes, stage_id=None, operation_id=None):
        if type(max_bytes) is not int or max_bytes <= 0 or type(max_io_bytes) is not int or max_io_bytes <= 0:
            raise ValueError('Scratch limits must be positive integers')
        if store._readonly:
            raise DataflowError('FENCED', 'Historical artifact store is read-only')
        self.store = store
        self.maximum = min(max_bytes, store._bounds.max_spill_bytes)
        self.max_io_bytes = max_io_bytes
        self.size = self.reserved = 0
        self.fd = None
        self.lease = None
        self.begun = False
        self._file_slots = None
        self._retryable = operation_id is not None
        self.operation = operation_id or (store._staging_operation() if stage_id is None else stage_id)
        self.owner, self.path = staging_paths(store.root, store.store_id, self.operation)
        self._promoting = False
        self._entered = False

    @scratch_operation
    def __enter__(self):
        if self._entered:
            raise DataflowError('FENCED', 'Scratch storage cannot reopen its original operation')
        self._entered = True
        self._file_slots = self.store.file_slots(self.store.SCRATCH_FILES)
        self._file_slots.__enter__()
        try:
            result = self._open()
            self.store._io_gate.register_scratch(self)
            return result
        except BaseException:
            self._release_file_slots()
            raise

    def _release_file_slots(self):
        slots,self._file_slots = self._file_slots,None
        if slots is not None:
            slots.__exit__(None,None,None)

    def _open(self):
        self.store._check_writer_open()
        original = getattr(self.store._journal, 'program_scratch_identity', lambda: None)()
        if self._retryable:
            from .operation_retry import operation_status, claim
            status = operation_status(self.store, self.operation)
            if status is not None and (status[3] is not None or status[4]):
                raise DataflowError('FENCED', 'Published or settled scratch cannot reopen business I/O')
            self.lease, _ = claim(self.store, self.operation, status)
            if self.lease is None:
                raise DataflowError('UNKNOWN_EFFECT', 'Original scratch needs physical reconciliation')
        else:
            self.lease = StagingLease.create(self.owner, original_program_owner=original)
        try:
            self.reserved = min(65536, self.maximum)
            self.store.artifact(ArtifactCommand(self.operation, 'begin_staging',
                None, self.store.store_id, self.reserved))
            self.begun = True
            self.fd = os.open(self.path, os.O_RDWR | os.O_CREAT | (0 if self._retryable else os.O_EXCL) | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
            observed = os.fstat(self.fd)
            import stat
            if not stat.S_ISREG(observed.st_mode) or observed.st_nlink != 1 or observed.st_size > self.maximum:
                raise DataflowError('FENCED', 'Scratch retry lost original physical extent')
            self.size = observed.st_size
            if self.size > self.reserved:
                from .staging import grow_staging
                self.reserved = grow_staging(self.store, self.operation, reserved=self.reserved,
                    required=self.size, maximum=self.maximum, spill_budget=self.store._bounds.max_spill_bytes)
            return self
        except BaseException as exc:
            # A definitive rejection owns no reservation. An unknown reply
            # retains its locked-inode evidence for the original reconciler.
            try:
                if self._retryable:
                    # Opening a retry must not destroy an existing prefix if
                    # admission, file reopening or growth fails. Only a
                    # successfully entered scratch has cleanup authority here.
                    try:
                        if self.fd is not None:
                            os.close(self.fd)
                            self.fd = None
                    finally:
                        self.lease.close()
                        self.lease = None
                        self.begun = False
                elif self.begun:
                    self.__exit__(type(exc), exc, exc.__traceback__)
                else:
                    try:
                        if isinstance(exc, RecoveryContractError):
                            self.lease.remove()
                    finally:
                        self.lease.close()
            except BaseException as cleanup:
                exc.add_note('Scratch admission cleanup also failed: ' + str(cleanup))
            raise

    def _check(self, offset, count):
        if self.fd is None:
            raise ValueError('Scratch file is closed')
        if type(offset) is not int or type(count) is not int or offset < 0 or count < 0:
            raise ValueError('Scratch offset and length must be nonnegative integers')
        if count > self.max_io_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'Scratch I/O exceeds the admitted resident window')

    @scratch_operation
    def read_at(self, offset, count):
        self._check(offset, count)
        if offset + count > self.size:
            raise DataflowError('CORRUPT_ARTIFACT', 'Scratch reference exceeds its owned extent')
        raw = os.pread(self.fd, count, offset)
        if len(raw) != count:
            raise DataflowError('CORRUPT_ARTIFACT', 'Scratch reference is truncated')
        return raw

    @scratch_operation
    def reserve_capacity(self, required):
        """Admit a known future extent on this already-owned staging inode.

        This reserves disk credit before an irreversible producer is invoked;
        it allocates no bytes and does not change the readable extent. The
        original lease, physical close and promotion rules still settle it.
        Unknown authority replies remain charged and are never retried here.
        """
        self.store._check_writer_open()
        self._check(0, 0)
        if type(required) is not int or required <= 0:
            raise DataflowError('INVALID_CONTRACT', 'Scratch capacity requires a positive integer')
        if required > self.maximum:
            raise DataflowError('BUDGET_EXCEEDED', 'Scratch capacity exceeds its original maximum')
        if required > self.reserved:
            from demiflow.execution.storage.staging import grow_staging
            self.reserved = grow_staging(self.store, self.operation,
                reserved=self.reserved, required=required, maximum=self.maximum,
                spill_budget=self.store._bounds.max_spill_bytes)

    @scratch_operation
    def write_at(self, offset, raw):
        self.store._check_writer_open()
        if type(raw) is not bytes:
            raise TypeError('Scratch writes require bytes')
        self._check(offset, len(raw))
        end = offset + len(raw)
        if not 0 <= offset < 2**63 or not 0 <= end < 2**63:
            raise DataflowError('INVALID_CONTRACT', 'Scratch write extent exceeds int63')
        if offset > self.size:
            raise DataflowError('INVALID_CONTRACT', 'Scratch writes cannot create sparse holes')
        if end > self.maximum:
            raise DataflowError('BUDGET_EXCEEDED', 'Kernel scratch exceeds max_spill_bytes')
        if end > self.reserved:
            from demiflow.execution.storage.staging import grow_staging
            self.reserved = grow_staging(self.store, self.operation,
                reserved=self.reserved, required=end, maximum=self.maximum,
                spill_budget=self.store._bounds.max_spill_bytes)
        view = memoryview(raw)
        written = 0
        while written < len(view):
            count = os.pwrite(self.fd, view[written:], offset + written)
            if count <= 0:
                raise OSError('Scratch write made no progress')
            written += count
        self.size = max(self.size, end)

    def append(self, raw):
        start = self.size
        self.write_at(start, raw)
        return start

    @scratch_operation
    def promote(self, *, media_type, digest=None, chunk_bytes=None):
        """Publish this exact staged inode, verifying or computing its digest.

        Hashing uses at most the original scratch I/O window. A failed or lost
        publication keeps its original journal charge for reconciliation;
        physical ownership ends before this method returns or propagates it.
        """
        self.store._check_writer_open()
        self._check(0, 0)
        if chunk_bytes is not None and (type(chunk_bytes) is not int or chunk_bytes <= 0):
            raise DataflowError('INVALID_CONTRACT', 'Scratch promotion requires a positive chunk window')
        window = self.max_io_bytes if chunk_bytes is None else min(chunk_bytes, self.max_io_bytes)
        os.fsync(self.fd)
        with self.store.file_slots(self.store.READ_FILES):
            actual = _file_digest(self.path, max_bytes=self.size, chunk_bytes=window)
            if digest is not None and actual != digest:
                raise DataflowError('CORRUPT_ARTIFACT', 'Staged bytes differ from the verified response')
            ref = ArtifactRef(actual, self.size, self.store.store_id, actual, media_type)
            os.close(self.fd)
            self.fd = None
            self._promoting = True
            try:
                self.store._publish_staged(self.operation, self.path, ref, chunk_bytes=window)
                self.lease.remove()
                return ref
            finally:
                try:
                    self.lease.close()
                    self.lease = None
                finally:
                    self._release_file_slots()
                    self.store._io_gate.remove_scratch(self)

    @scratch_operation
    def close_local(self):
        """Close physical ownership after control shutdown; driver reconciles.

        No refund is claimed here. The original journal row and owner inode stay
        available for the driver's bounded lease-proven reconciliation.
        """
        if self._promoting:
            return
        try:
            if self.fd is not None:
                os.close(self.fd)
                self.fd = None
            self.path.unlink(missing_ok=True)
            _sync_directory(self.path.parent)
        finally:
            if self.lease is not None:
                self.lease.close()
                self.lease = None
            self._release_file_slots()
            self.store._io_gate.remove_scratch(self)

    @scratch_operation
    def __exit__(self, kind, value, traceback):
        if self._promoting:
            return
        if self._retryable and not self.begun:
            # __enter__ already released local descriptors. An unknown begin
            # may still own its original reservation; close grants no refund.
            return
        if self._retryable and self.begun and self.lease is None:
            from .operation_retry import operation_status, claim
            self._file_slots = self.store.file_slots(self.store.SCRATCH_FILES)
            self._file_slots.__enter__()
            try:
                status = operation_status(self.store, self.operation)
                self.lease, _ = claim(self.store, self.operation, status)
                if self.lease is None:
                    self._release_file_slots()
                    if status is not None and status[4]:
                        return
                    raise DataflowError('UNKNOWN_EFFECT', 'Scratch cleanup awaits original owner reconciliation')
            except BaseException:
                self._release_file_slots()
                raise
        try:
            if self.fd is not None:
                os.close(self.fd)
                self.fd = None
            self.path.unlink(missing_ok=True)
            _sync_directory(self.path.parent)
            if self.begun:
                self.store.artifact(ArtifactCommand(identity([self.operation, 'release']),
                    'release_staging', None, self.operation, 0))
                self.lease.remove()
        finally:
            if self.lease is not None:
                self.lease.close()
                self.lease = None
            self._release_file_slots()
            self.store._io_gate.remove_scratch(self)

    def checkpoint_pause_identity(self):
        """Physical facts only, called with this store's I/O admission frozen."""
        import stat
        from .staging import _same_inode
        if self._promoting or not self.begun or self.fd is None or self.lease is None:
            raise DataflowError('CAPACITY_PENDING', 'Scratch publication/close has no settled physical boundary')
        held, visible = os.fstat(self.fd), self.path.lstat()
        if (not stat.S_ISREG(held.st_mode) or held.st_nlink != 1 or held.st_size != self.size
                or (held.st_dev, held.st_ino) != (visible.st_dev, visible.st_ino)):
            raise DataflowError('FENCED', 'Paused scratch differs from its original owned inode')
        device, inode = _same_inode(self.lease.path, self.lease.fd)
        if (device, inode) != self.lease.inode:
            raise DataflowError('FENCED', 'Paused staging lease changed')
        return dict(reservation_id=self.operation, device=device, inode=inode)


class _ScratchRetention:
    """One original charged inode, including immutable prefix readers.

    The lock only changes ownership. Actual pread/close runs outside it. A
    business stream may append while a prefix is read; it cannot overwrite a
    registered prefix or release the original FD/staging lease before readers.
    """
    def __init__(self, file):
        self.file = file
        self._lock = threading.Lock()
        self._prefixes = {}
        self._readers = 0
        self._stream_closed = self._closing = self._closed = False
        self._reconcile = False

    def promote(self, *, media_type, chunk_bytes):
        with self._lock:
            if (self._closed or self._closing or self._stream_closed
                    or self._prefixes or self._readers):
                raise DataflowError('FENCED', 'Scratch promotion requires exclusive original ownership')
            self._closing = self._stream_closed = True
        try:
            return self.file.promote(media_type=media_type, chunk_bytes=chunk_bytes)
        finally:
            with self._lock:
                self._closing = False
                # A publication attempt has relinquished its FD and lease.
                # Its unresolved disk charge belongs to the original journal.
                # Earlier hashing failures still need ordinary physical close.
                self._closed = self.file._promoting

    def retain(self, size, *, start=0):
        with self._lock:
            if (self._closed or self._closing or type(start) is not int
                    or not 0 <= start <= size <= self.file.size):
                raise DataflowError('FENCED', 'Scratch prefix has no original live extent')
            if self._stream_closed and not self._prefixes:
                raise DataflowError('FENCED', 'Scratch prefix cannot reopen a released extent')
            self._prefixes[size] = self._prefixes.get(size, 0) + 1
        return ScratchPrefix(self, size, start=start)

    def check_write(self, offset):
        with self._lock:
            if offset < max(self._prefixes, default=0):
                raise DataflowError('FENCED', 'Scratch write would change an immutable captured prefix')

    def read(self, size, offset, count):
        # Keep the original operation admitted through the final reader drain,
        # which may close this same FD after a concurrent prefix release.
        with self.file.store._io_gate.operation():
            return self._read_owned(size, offset, count)

    def _read_owned(self, size, offset, count):
        with self._lock:
            if self._closed or size not in self._prefixes or offset + count > size:
                raise DataflowError('FENCED', 'Scratch read exceeds its original retained prefix')
            self._readers += 1
        try:
            return self.file.read_at(offset, count)
        finally:
            with self._lock:
                self._readers -= 1
            self.drain()

    def release(self, size):
        with self._lock:
            count = self._prefixes.get(size, 0)
            if count <= 0:
                raise DataflowError('INVALID_CONTRACT', 'Scratch prefix was released twice')
            if count == 1:
                del self._prefixes[size]
            else:
                self._prefixes[size] = count - 1
        self.drain()

    def close_stream(self, *, reconcile=False):
        with self._lock:
            # This is intent only. Every captured prefix and actual reader
            # still owns the original charged inode until the final drain.
            # A later local cancellation may stop a failed control exchange;
            # the original charged owner then remains for driver recovery.
            self._reconcile = reconcile
            self._stream_closed = True
        self.drain()

    def drain(self):
        with self._lock:
            if self._closed or self._closing or not self._stream_closed or self._prefixes or self._readers:
                return
            self._closing = True
        try:
            if self._reconcile:
                self.file.__exit__(None, None, None)
            else:
                self.file.close_local()
        except BaseException:
            with self._lock:
                # KernelScratch has relinquished its physical lease even if
                # settlement was unknown. Retry only local cleanup; the
                # original journal owner must prove any subsequent refund.
                self._reconcile = False
                self._closing = False
            raise
        with self._lock:
            self._closing = False
            self._closed = True


class ScratchPrefix:
    """Independent read cursor over a fixed original scratch extent."""
    def __init__(self, owner, size, *, start=0):
        self._owner, self._end, self._start = owner, size, start
        self.size = size - start
        self._io = owner.file.max_io_bytes
        self._position = 0
        self.closed = False

    def fork(self):
        self.flush()
        return self._owner.retain(self._end, start=self._start)

    @property
    def extent_id(self):
        """Passive identity of the original charged inode, never a new lease."""
        self.flush()
        return self._owner.file.store.store_id, self._owner.file.operation

    def suffix(self, offset):
        """Borrow an immutable suffix while retaining the entire original pin."""
        self.flush()
        if type(offset) is not int or not 0 <= offset <= self.size:
            raise ValueError('Scratch suffix exceeds its fixed extent')
        return self._owner.retain(self._end, start=self._start + offset)

    def flush(self):
        if self.closed:
            raise ValueError('Scratch prefix is closed')

    def seek(self, offset, whence=0):
        self.flush()
        if type(offset) is not int or whence not in (0, 1, 2):
            raise ValueError('Invalid scratch prefix seek')
        position = offset + (self._position if whence == 1 else self.size if whence == 2 else 0)
        if not 0 <= position <= self.size:
            raise ValueError('Scratch prefix seek exceeds its fixed extent')
        self._position = position
        return position

    def read(self, count=-1):
        self.flush()
        remaining = self.size - self._position
        count = remaining if count is None or count < 0 else min(count, remaining)
        if count > self._io:
            raise DataflowError('BUDGET_EXCEEDED', 'Scratch prefix read exceeds its original I/O window')
        raw = self._owner.read(self._end, self._start + self._position, count) if count else b''
        self._position += len(raw)
        return raw

    def close(self):
        if self.closed:
            self._owner.drain()
            return
        self.closed = True
        self._owner.release(self._end)


class ScratchStream:
    """Lazy bounded file interface for worker finite/terminal buffers.

    Construction performs no control RPC (worker load may precede its service
    loop). Reads and writes use one admitted extent; close leaves reconciliation
    to the driver because the worker control mailbox may already be cancelled.
    """
    def __init__(self, store, *, max_bytes, max_io_bytes):
        self._store, self._maximum, self._io = store, max_bytes, max_io_bytes
        self._file = None
        self._retention = None
        self._position = 0
        self._operation = store._staging_operation() if getattr(store, '_kernel_scope', None) is not None else None
        self.closed = False

    def _check(self):
        if self.closed:
            raise ValueError('Scratch stream is closed')

    def tell(self):
        self._check()
        return self._position

    def seek(self, offset, whence=0):
        self._check()
        if type(offset) is not int or whence not in (0, 1, 2):
            raise ValueError('Invalid scratch seek')
        size = self._file.size if self._file is not None else 0
        position = offset + (self._position if whence == 1 else size if whence == 2 else 0)
        if not 0 <= position <= size:
            raise ValueError('Scratch seek cannot create holes')
        self._position = position
        return position

    def write(self, raw):
        self._check()
        if type(raw) is not bytes:
            raise TypeError('Scratch stream writes require bytes')
        if len(raw) > self._io or self._position + len(raw) > self._maximum:
            raise DataflowError('BUDGET_EXCEEDED', 'Scratch stream exceeds admitted extent or I/O window')
        if not raw:
            return 0
        if self._file is None:
            options = {} if self._operation is None else dict(operation_id=self._operation)
            file = self._store.scratch(max_bytes=self._maximum, max_io_bytes=self._io, **options)
            file.__enter__()
            self._file = file
            self._retention = _ScratchRetention(file)
        self._retention.check_write(self._position)
        self._file.write_at(self._position, raw)
        self._position += len(raw)
        return len(raw)

    def read(self, count=-1):
        self._check()
        remaining = (self._file.size if self._file is not None else 0) - self._position
        count = remaining if count is None or count < 0 else min(count, remaining)
        if count > self._io:
            raise DataflowError('BUDGET_EXCEEDED', 'Scratch read exceeds admitted I/O window')
        if not count:
            return b''
        raw = self._file.read_at(self._position, count)
        self._position += count
        return raw

    def readline(self, limit=-1):
        self._check()
        limit = self._io if limit is None or limit < 0 else min(limit, self._io)
        parts, total = [], 0
        while total < limit:
            raw = self.read(min(65536, limit - total))
            if not raw:
                break
            end = raw.find(b'\n')
            if end >= 0:
                self._position -= len(raw) - end - 1
                parts.append(raw[:end + 1])
                break
            parts.append(raw)
            total += len(raw)
        return b''.join(parts)

    def flush(self):
        self._check()

    def promote(self, *, media_type, chunk_bytes):
        """Publish an exclusive complete tail without copying its bytes.

        Captured prefixes and active readers prevent this transfer. On an I/O
        failure the original owner remains reachable for close/reconciliation;
        the tail cannot resume writes or claim a successful publication.
        """
        self._check()
        if self._retention is None:
            raise DataflowError('FENCED', 'Scratch promotion requires its original nonempty file')
        with self._store._io_gate.operation():
            try:
                return self._retention.promote(media_type=media_type, chunk_bytes=chunk_bytes)
            finally:
                # A shared-prefix rejection leaves the original stream usable.
                self.closed = self._retention._stream_closed

    def retain_prefix(self, size):
        """Called at the original completed-write boundary; performs no I/O."""
        self._check()
        if type(size) is not int or size <= 0 or self._retention is None or size > self._file.size:
            raise DataflowError('INVALID_CONTRACT', 'Scratch capture requires a complete nonempty prefix')
        return self._retention.retain(size)

    def close(self, *, reconcile=False):
        """Close this writer; optional settlement still waits for all readers."""
        if type(reconcile) is not bool:
            raise TypeError('Scratch reconciliation intent must be boolean')
        if self.closed:
            if self._retention is not None:
                self._retention.close_stream(reconcile=reconcile)
            return
        self.closed = True
        if self._retention is not None:
            self._retention.close_stream(reconcile=reconcile)

