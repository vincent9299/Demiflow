"""Resume original staging identities; the journal remains the sole authority."""
import hashlib
import os
import stat
from .staging import StagingLease, staging_paths
from .objects import _sync_directory
from ..contracts.dataflow import ArtifactRef, ArtifactCommand
from ..contracts.dataflow_errors import DataflowError
from ..contracts.recovery_contract import identity


def operation_status(store, operation_id):
    """Read the original authenticated staging observation through its narrow port."""
    return store._journal.staging_status(operation_id, bounds=store._bounds,
                                         kernel_scope=getattr(store, '_kernel_scope', None))


def claim(store, operation_id, status):
    """Claim the exact original owner inode, or report its active writer."""
    owner, pending = staging_paths(store.root, store.store_id, operation_id)
    if status is not None and status[0] != store.store_id:
        raise DataflowError('FENCED', 'Retry belongs to another original store')
    try:
        observed = owner.lstat()
    except FileNotFoundError:
        if status is not None:
            return None, pending
        return StagingLease.create(owner), pending
    if not stat.S_ISREG(observed.st_mode) or observed.st_nlink != 1:
        raise DataflowError('FENCED', 'Retry owner was replaced')
    inode = (observed.st_dev, observed.st_ino)
    if status is not None and inode != tuple(status[1:3]):
        raise DataflowError('FENCED', 'Retry changed the registered staging inode')
    lease = StagingLease.claim(owner, inode)
    if lease is None:
        raise DataflowError('CAPACITY_PENDING', 'Original operation is still owned by its writer')
    return lease, pending


def verify_input(chunks, *, maximum, expected):
    """Hash the retry and compare retained prefix before any append/publication."""
    digest, size = hashlib.sha256(), 0
    for chunk in chunks:
        if type(chunk) is not bytes or size + len(chunk) > maximum:
            raise DataflowError('BUDGET_EXCEEDED', 'Retry input exceeds its original byte bound')
        digest.update(chunk)
        size += len(chunk)
    if expected is None or size != expected.size_bytes or digest.hexdigest() != expected.digest:
        raise DataflowError('FENCED', 'Retry changed original immutable content')


def put(store, chunks, *, max_bytes, media_type, operation_id):
    """Retry the same physical reservation across unknown begin/prepare/settle.

    No new operation or reservation substitutes for an uncertain original.
    A retained partial file is compared byte for byte before continuation.
    Prepared/settled content is immutable and a retry hashes the caller stream.
    """
    from .staging import grow_staging
    status = operation_status(store, operation_id)
    expected = None if status is None or status[3] is None else ArtifactRef(**status[3])
    if expected is not None and expected.media_type != media_type:
        raise DataflowError('FENCED', 'Retry changed original artifact media')
    if status is not None and status[4]:
        verify_input(chunks, maximum=max_bytes, expected=expected)
        if not store.inspect(expected):
            raise DataflowError('CORRUPT_ARTIFACT', 'Settled retry lost its original object')
        lease, _ = claim(store, operation_id, status)
        if lease is not None:
            try: lease.remove()
            finally: lease.close()
        return expected
    lease, pending = claim(store, operation_id, status)
    if lease is None:
        raise DataflowError('UNKNOWN_EFFECT', 'Original staging owner must be reconciled before retry')
    try:
        if expected is not None:
            verify_input(chunks, maximum=max_bytes, expected=expected)
            if pending.exists():
                from .objects import _file_digest
                if _file_digest(pending, max_bytes=max_bytes) != expected.digest:
                    raise DataflowError('CORRUPT_ARTIFACT', 'Prepared retry bytes differ from original intent')
                store._publish_staged(operation_id, pending, expected)
            else:
                if not store.inspect(expected):
                    raise DataflowError('UNKNOWN_EFFECT', 'Prepared retry lacks its original publication')
                store.artifact(ArtifactCommand(identity([operation_id, 'settle']),
                    'settle_staging', expected, operation_id, expected.size_bytes))
            lease.remove()
            return expected
        reserved = min(max_bytes, 65536)
        store.artifact(ArtifactCommand(operation_id, 'begin_staging', None, store.store_id, reserved))
        # Retry growth to the same target is idempotent; original global and
        # shared kernel ceilings are checked in15 before any additional byte.
        with store.file_slots(1):
            fd = os.open(pending, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
            try:
                before = os.fstat(fd)
                if not stat.S_ISREG(before.st_mode) or before.st_nlink != 1 or before.st_size > max_bytes:
                    raise DataflowError('FENCED', 'Retry staging extent is invalid')
                existing, size, digest = before.st_size, 0, hashlib.sha256()
                for chunk in chunks:
                    if type(chunk) is not bytes or size + len(chunk) > max_bytes:
                        raise DataflowError('BUDGET_EXCEEDED', 'Retry input exceeds its original byte bound')
                    overlap = min(len(chunk), max(0, existing - size))
                    for start in range(0, overlap, 65536):
                        count = min(65536, overlap - start)
                        if os.pread(fd, count, size + start) != memoryview(chunk)[start:start + count]:
                            raise DataflowError('FENCED', 'Retry changed its original staged prefix')
                    end = size + len(chunk)
                    if end > reserved:
                        reserved = grow_staging(store, operation_id, reserved=reserved, required=end,
                            maximum=max_bytes, spill_budget=store._bounds.max_spill_bytes)
                    view = memoryview(chunk)
                    offset = overlap
                    while offset < len(view):
                        written = os.pwrite(fd, view[offset:], size + offset)
                        if written <= 0: raise OSError('Retry staging write made no progress')
                        offset += written
                    digest.update(chunk)
                    size = end
                    del chunk, view
                if size < existing:
                    raise DataflowError('FENCED', 'Retry truncated its original staged prefix')
                os.fsync(fd)
            finally:
                os.close(fd)
        ref = ArtifactRef(digest.hexdigest(), size, store.store_id, digest.hexdigest(), media_type)
        store._publish_staged(operation_id, pending, ref)
        lease.remove()
        return ref
    finally:
        # Failure keeps the original owner/pending/charge for same-operation
        # retry or existing physical reconciliation. No synthetic success/refund.
        lease.close()
