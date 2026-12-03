"""Bounded, authenticated JSON carriers for sealed plans and recovery history."""
from __future__ import annotations

from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.dataflow_codec import validate_sink_reference as _validate_ref

import hashlib
import json
import math
import time
from pathlib import Path
from demiflow.execution.contracts.errors import PlanContractError, require_plan_contract as _require
from demiflow.execution.contracts.artifact import validate_plan_artifact_ref as _validate_artifact_ref
from demiflow.execution.contracts.dataflow_errors import DataflowError as _err
_MAX_SEALED_PLAN_BYTES = 4 * 1024 ** 2


def read_plan_artifact(directory, ref, *, max_bytes: int, deadline: float | None = None,
                       check_read=None) -> dict:
    """Bounded, run-relative, symlink-refusing, digest-gated carrier read."""
    _validate_artifact_ref(ref, "artifact")
    _require(type(max_bytes) is int and max_bytes >= 0,
             "invalid_contract", "max_bytes must be a nonnegative int")
    _require(deadline is None or (type(deadline) in (int, float) and math.isfinite(deadline)),
             "invalid_contract", "deadline must be a finite monotonic timestamp")
    _require(check_read is None or callable(check_read),
             "invalid_contract", "check_read must be callable")
    def check():
        if check_read is not None:
            check_read()
        if deadline is not None and time.monotonic() >= deadline:
            raise DataflowError('BUDGET_EXCEEDED', 'Historical read deadline exceeded')
    check()
    if ref["bytes"] > max_bytes:
        raise PlanContractError("artifact_too_large", "declared artifact bytes exceed the read budget")
    root = Path(directory)
    path = root / Path(ref["path"])
    if any(item.is_symlink() for item in (path, *path.parents)):
        raise PlanContractError("unsafe_artifact", "artifact path contains a symlink")
    resolved, root_resolved = path.resolve(), root.resolve()
    if resolved != root_resolved and root_resolved not in resolved.parents:
        raise PlanContractError("unsafe_artifact", "artifact path escapes the run directory")
    if not path.exists():
        raise PlanContractError("corrupt_artifact", "artifact carrier is missing")
    if not path.is_file():
        raise PlanContractError("unsafe_artifact", "artifact carrier is not a regular file")
    actual = path.stat().st_size
    if actual > max_bytes:
        raise PlanContractError("artifact_too_large", "artifact carrier exceeds the read budget")
    if actual != ref["bytes"]:
        raise PlanContractError("corrupt_artifact", "artifact carrier length differs")
    check()
    digest = hashlib.sha256()
    raw = bytearray()
    with path.open("rb") as stream:
        while len(raw) <= ref['bytes']:
            check()
            chunk = stream.read(min(65536, ref['bytes'] + 1 - len(raw)))
            check()
            if not chunk:
                break
            raw.extend(chunk)
            digest.update(chunk)
    if len(raw) > max_bytes:
        raise PlanContractError("artifact_too_large", "artifact carrier exceeds the read budget")
    if len(raw) != ref["bytes"]:
        raise PlanContractError("corrupt_artifact", "artifact carrier changed while reading")
    check()
    if digest.hexdigest() != ref["sha256"]:
        raise PlanContractError("corrupt_artifact", "artifact carrier digest differs")
    check()
    try:
        value = json.loads(raw)
    except ValueError:
        raise PlanContractError("corrupt_artifact", "artifact carrier is not valid JSON")
    _require(type(value) is dict, "invalid_contract", "artifact carrier is not a JSON object")
    check()
    return value

def read_history_carrier(directory, ref, *, max_bytes):
    """Bounded, run-relative, digest-gated read of one v1/v2 carrier."""
    ceiling = min(max_bytes, _MAX_SEALED_PLAN_BYTES)
    try:
        return read_plan_artifact(directory, ref, max_bytes=ceiling)
    except PlanContractError as exc:
        if exc.reason in ("artifact_too_large",):
            raise _err("BUDGET_EXCEEDED", str(exc.detail))
        if exc.reason in ("unsafe_artifact",):
            raise _err("INVALID_CONTRACT", str(exc.detail))
        raise _err("CORRUPT_ARTIFACT", str(exc.detail))

def read_json_artifact(store, ref, *, max_bytes):
    """Bounded read of one store artifact into a JSON object."""
    from demiflow.execution.contracts.record_codec import admit_workspace, decode_metadata
    from demiflow.execution.contracts.dataflow import Bounds
    bounds = getattr(store, '_bounds', None)
    if type(bounds) is not Bounds:
        raise DataflowError('INVALID_CONTRACT', 'JSON artifact reader requires original store bounds')
    if type(max_bytes) is not int or max_bytes <= 0:
        raise DataflowError('INVALID_CONTRACT', 'JSON artifact read budget must be a positive int')
    if ref.size_bytes > max_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'JSON artifact exceeds read budget')
    admit_workspace(2 * ref.size_bytes + 2 * min(ref.size_bytes, bounds.max_row_bytes) + 512, bounds)
    raw = bytearray()
    chunks = read_sealed_chunks(store, ref, media_type=ref.media_type, max_bytes=max_bytes)
    try:
        for chunk in chunks:
            raw.extend(chunk)
    finally:
        chunks.close()
    try:
        value = decode_metadata(raw, bounds)
    except ValueError:
        raise _err("CORRUPT_ARTIFACT", "artifact is not valid JSON")
    if type(value) is not dict:
        raise _err("INVALID_CONTRACT", "artifact is not a JSON object")
    return value


def read_sealed_chunks(store, ref: ArtifactRef, *, media_type: str, max_bytes=None):
    """Gate the carrier; the store's one complete read authenticates its bytes."""
    if ref.media_type != media_type:
        raise DataflowError("INVALID_CONTRACT", "Sealed artifact media type differs")
    if max_bytes is None:
        max_bytes = max(1, ref.size_bytes)
    if type(max_bytes) is not int or max_bytes <= 0:
        raise DataflowError('INVALID_CONTRACT', 'Sealed artifact read budget must be a positive int')
    if ref.size_bytes > max_bytes:
        raise DataflowError("BUDGET_EXCEEDED", "Sealed artifact exceeds read budget")
    chunks = store.read(ref, max_bytes=max_bytes)
    try:
        yield from chunks
    finally:
        close = getattr(chunks, 'close', None)
        if close is not None:
            close()


def read_sink_json(store, ref: ArtifactRef, *, max_bytes: int, media_type: str):
    _validate_ref(ref, what="sink artifact")
    if ref.media_type != media_type:
        raise DataflowError("INVALID_CONTRACT", "Sink artifact media type differs")
    raw = b"".join(store.read(ref, max_bytes=max_bytes))
    if len(raw) > max_bytes:
        raise DataflowError("BUDGET_EXCEEDED", "Sink artifact exceeds read budget")
    try:
        return json.loads(raw)
    except ValueError as exc:
        raise DataflowError("CORRUPT_ARTIFACT", "Sink artifact is not valid JSON") from exc


def read_f1_carrier(directory, ref, maximum):
    """F1's existing permissive reference shape, with a pinned bounded read."""
    import os
    import stat
    import json
    import hashlib
    from pathlib import Path
    if (type(ref) is not dict or set(ref) != {'sha256', 'path', 'bytes'}
            or type(ref['sha256']) is not str or len(ref['sha256']) != 64
            or type(ref['bytes']) is not int or not 0 <= ref['bytes'] <= 4 * 1024**2):
        raise PlanContractError('invalid_contract', 'Invalid F1 carrier reference')
    name = ref['path']
    if (type(name) is not str or not name or Path(name).is_absolute()
            or any(p in ('', '.', '..') for p in name.split('/')) or '\\' in name):
        raise PlanContractError('unsafe_artifact', 'Carrier path is not run relative')
    path = Path(directory) / name
    try:
        if any(p.is_symlink() for p in (path, *path.parents)):
            raise PlanContractError('unsafe_artifact', 'Carrier path contains a symlink')
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        try:
            before = os.fstat(fd)
            if not stat.S_ISREG(before.st_mode):
                raise PlanContractError('unsafe_artifact', 'Carrier is not regular')
            if before.st_size > maximum or ref['bytes'] > maximum:
                raise PlanContractError('artifact_too_large', 'Carrier exceeds read budget')
            with os.fdopen(fd, 'rb', closefd=False) as stream:
                raw = stream.read(maximum + 1)
            after = os.fstat(fd); linked = path.stat(follow_symlinks=False)
            if (before.st_dev,before.st_ino,before.st_size,before.st_mtime_ns,before.st_ctime_ns) != (after.st_dev,after.st_ino,after.st_size,after.st_mtime_ns,after.st_ctime_ns) or (linked.st_dev,linked.st_ino) != (after.st_dev,after.st_ino):
                raise PlanContractError('corrupt_artifact', 'Carrier changed while reading')
        finally:
            os.close(fd)
    except OSError as exc:
        raise PlanContractError('unsafe_artifact', 'Carrier is unsafe or unreadable') from exc
    if len(raw) > maximum:
        raise PlanContractError('artifact_too_large', 'Carrier exceeds read budget')
    if len(raw) != ref['bytes'] or hashlib.sha256(raw).hexdigest() != ref['sha256']:
        raise PlanContractError('corrupt_artifact', 'Carrier digest or size differs')
    try:
        return json.loads(raw)
    except ValueError as exc:
        raise PlanContractError('corrupt_artifact', 'Carrier is not valid JSON') from exc
