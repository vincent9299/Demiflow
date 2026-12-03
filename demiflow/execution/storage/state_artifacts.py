"""Owned, bounded state artifacts referenced by the single RunJournal."""
from pathlib import Path
import hashlib
import json
import os
import uuid

from demiflow.execution.contracts.recovery_contract import document, RecoveryContractError, identifier


def atomic_bytes(path, raw):
    _atomic_write(path, (raw,), Path(path).name + ".staging")


def atomic_chunks(path, chunks):
    """Publish a verified stream only after consuming it in full."""
    _atomic_write(path, chunks, Path(path).name + "." + uuid.uuid4().hex + ".staging")


def _atomic_write(path, chunks, staging_name):
    path = Path(path)
    if any(p.is_symlink() for p in (path, *path.parents)):
        raise RecoveryContractError("Artifact path contains a symlink")
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(staging_name)
    created = None
    try:
        with temporary.open("xb") as stream:
            info = os.fstat(stream.fileno())
            created = (info.st_dev, info.st_ino)
            stream.writelines(chunks)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        descriptor = os.open(path.parent, os.O_DIRECTORY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
    finally:
        if created is not None:
            try:
                info = temporary.lstat()
            except FileNotFoundError:
                pass
            else:
                if (info.st_dev, info.st_ino) == created:
                    temporary.unlink()


def _state_bytes(directory, name, size, check):
    from .reading import _held_carrier
    from ..contracts.errors import PlanContractError
    raw = bytearray()
    try:
        with _held_carrier(directory, name, check) as (fd, before):
            if before.st_size != size:
                raise RecoveryContractError("State artifact size differs")
            while len(raw) <= size:
                check()
                chunk = os.read(fd, min(65536, size + 1 - len(raw)))
                check()
                if not chunk:
                    break
                raw.extend(chunk)
                del chunk
    except PlanContractError as exc:
        raise RecoveryContractError("State artifact is unsafe or changed") from exc
    if len(raw) != size:
        raise RecoveryContractError("State artifact size differs")
    return raw



class StateArtifacts:
    def __init__(self, context, *, checkpoint=None):
        self.context = context
        self.root = context.directory / "state"
        self._checkpoint = checkpoint

    def put(self, state_id, value):
        identifier(state_id)
        raw = document(value, self.context.limits["max_state_bytes"])
        sha = hashlib.sha256(raw).hexdigest()
        name = sha + ".json"
        if self._checkpoint is None:
            self.context.allocate_artifact(self.root / name, size=len(raw))
        else:
            self.context.journal.allocate_artifact(self.context.fence, 'state/' + name,
                                                  size=len(raw), checkpoint=self._checkpoint)
        with self.context.journal.publication_guard(self.context.fence):

            total = self.context.journal.storage_usage()
            target = self.root / name
            if not target.exists():
                atomic_bytes(target, raw)
            elif _state_bytes(self.context.directory, 'state/' + name, len(raw),
                              self.context.check_stop) != raw:
                raise RecoveryContractError("Existing state artifact is corrupt")
        self.context.release_temporaries([target.with_name(target.name + ".staging")])
        return dict(state_id=state_id, path="state/" + name, bytes=len(raw), sha256=sha)

    def read(self, reference):
        if type(reference) is not dict or set(reference) != {"state_id", "path", "bytes", "sha256"}:
            raise RecoveryContractError("Invalid state reference")
        identifier(reference["state_id"])
        digest = reference["sha256"]
        if type(digest) is not str or len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
            raise RecoveryContractError("Invalid state checksum")
        if reference["path"] != "state/" + reference["sha256"] + ".json":
            raise RecoveryContractError("State reference escapes its owner")
        size = reference["bytes"]
        if type(size) is not int or not 0 <= size <= self.context.limits["max_state_bytes"]:
            raise RecoveryContractError("State reference exceeds byte budget")
        # Historical output remains readable after its run clocks have ended.
        raw = _state_bytes(self.context.directory, reference['path'], size, lambda: None)
        if hashlib.sha256(raw).hexdigest() != reference["sha256"]:
            raise RecoveryContractError("State artifact checksum differs")
        value = json.loads(raw)
        document(value, self.context.limits["max_state_bytes"])
        return value
