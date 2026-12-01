"""Finite local byte scopes backed by the original run artifact authority."""

from contextlib import contextmanager
from dataclasses import dataclass
import hashlib
import os
from pathlib import Path
import tempfile
import threading
from typing import Callable

from demiflow.execution.contracts.recovery_contract import RecoveryContractError


@dataclass(frozen=True)
class OwnedTemporaryBytes:
    """A private encoded file and a bounded allocator for its producer metadata.

    All paths are local to this scope. The allocator reserves each metadata file
    before its producer writes it; the scope removes files before releasing them.
    """

    uri: str
    sha256: str
    directory: Path
    allocate_metadata: Callable[[Path], None]


@contextmanager
def owned_temporary_bytes(run, raw, *, max_bytes, metadata_file_bytes, max_metadata_files):
    """Stage bounded bytes and at most two private metadata files under one owner.

    Only trusted assembly binds ``run``. Consumers receive file facts and a
    finite allocator, never the run, journal, or permission to choose a scope.
    Actual removal precedes the original authority's release verification.
    """
    if type(max_bytes) is not int or max_bytes <= 0:
        raise RecoveryContractError('Temporary byte ceiling must be positive')
    if type(raw) is not bytes or len(raw) > max_bytes:
        raise RecoveryContractError('Temporary bytes exceed their encoded ceiling')
    if (type(metadata_file_bytes) is not int or not 1 <= metadata_file_bytes <= 32768
            or type(max_metadata_files) is not int or not 0 <= max_metadata_files <= 2):
        raise RecoveryContractError('Temporary metadata exceeds its finite ceiling')
    scratch = run.directory / 'scratch'
    if any(path.is_symlink() for path in (scratch, *scratch.parents)):
        raise RecoveryContractError('Temporary byte root contains a symlink')
    scratch.mkdir(parents=True, exist_ok=True)
    with run.temporary_artifacts() as allocate, tempfile.TemporaryDirectory(
            prefix='owned-bytes-', dir=scratch) as name:
        directory = Path(name)
        encoded = directory / 'encoded'
        allocate(encoded)
        run.reserve_artifact_bytes(encoded, len(raw))
        with run.journal.publication_guard(run.fence):
            run.journal.storage_usage()
            descriptor = os.open(encoded, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
            with os.fdopen(descriptor, 'wb') as output:
                output.write(raw)
        metadata = set()
        lock = threading.RLock()
        active = True

        def allocate_metadata(path):
            path = Path(path)
            with lock:
                if (not active or not path.is_absolute() or '..' in path.parts
                        or not path.is_relative_to(directory) or path == directory
                        or path == encoded or path in metadata):
                    raise RecoveryContractError('Temporary metadata escapes its original scope')
                if len(metadata) >= max_metadata_files:
                    raise RecoveryContractError('Temporary metadata file count exceeds ceiling')
                if any(parent.is_symlink() for parent in (path, *path.parents)) or path.exists():
                    raise RecoveryContractError('Temporary metadata path is already occupied')
                allocate(path)
                run.reserve_artifact_bytes(path, metadata_file_bytes)
                metadata.add(path)

        try:
            yield OwnedTemporaryBytes(encoded.as_uri(), hashlib.sha256(raw).hexdigest(),
                                      directory, allocate_metadata)
        finally:
            with lock:
                active = False
