"""Typed material receipts for files already owned by the original run.

The receipt is a real small ArtifactRef, never a substitute for file bytes.
It binds the existing file registration to the ordinary material closure.
"""
import hashlib
import os
import stat

from ..contracts.dataflow_errors import DataflowError
from ..contracts.recovery_contract import document

MEDIA = 'application/vnd.demiflow.owned-content.v1'
MAX_BYTES = 16384


def bind_owned_content(run, store, *, fact):
    """Create one bounded descriptor after the original writer verified content."""
    value = dict(schema='demiflow.owned-content.v1', run_id=run.ref.run_id, **fact)
    raw = document(value, MAX_BYTES)
    ref = store.put(iter((raw,)), max_bytes=MAX_BYTES, media_type=MEDIA)
    run.journal.bind_owned_content(run.fence, ref, fact=fact)
    return ref


def inspect_owned_content(journal, ref, value, *, check):
    """Validate original ownership and immutable bytes without URI discovery."""
    if (type(value) is not dict or set(value) != {'schema', 'run_id', 'path', 'bytes', 'sha256'}
            or value['schema'] != 'demiflow.owned-content.v1'
            or value['run_id'] != journal.recovery_identity()['run_id']
            or ref.media_type != MEDIA or ref.size_bytes > MAX_BYTES):
        raise DataflowError('CORRUPT_ARTIFACT', 'Owned material descriptor differs from its run')
    fact = {k: value[k] for k in ('path', 'bytes', 'sha256')}
    path = journal.inspect_owned_content(ref, fact=fact)
    # Preserve the original object verifier's held-directory walk. Checking
    # ancestors then opening an absolute path would admit a substituted parent.
    parent = os.open('/', os.O_RDONLY | os.O_DIRECTORY)
    try:
        for part in path.parts[1:-1]:
            child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)
            os.close(parent)
            parent = child
        fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
    finally:
        os.close(parent)
    with os.fdopen(fd, 'rb') as stream:
        before = os.fstat(stream.fileno())
        if not stat.S_ISREG(before.st_mode) or before.st_size != value['bytes']:
            raise DataflowError('CORRUPT_ARTIFACT', 'Owned material size differs')
        consumed, digest = 0, hashlib.sha256()
        while chunk := stream.read(min(65536, value['bytes'] - consumed + 1)):
            check(len(chunk))
            consumed += len(chunk)
            if consumed > value['bytes']:
                raise DataflowError('CORRUPT_ARTIFACT', 'Owned material grew during inspection')
            digest.update(chunk)
        after = os.fstat(stream.fileno())
    if (before.st_dev, before.st_ino, before.st_mtime_ns, before.st_ctime_ns) != (
            after.st_dev, after.st_ino, after.st_mtime_ns, after.st_ctime_ns):
        raise DataflowError('CORRUPT_ARTIFACT', 'Owned material changed during inspection')
    if consumed != value['bytes'] or digest.hexdigest() != value['sha256']:
        raise DataflowError('CORRUPT_ARTIFACT', 'Owned material checksum differs')
