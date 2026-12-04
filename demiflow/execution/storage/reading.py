"""Bounded, authenticated JSON carriers for sealed plans and recovery history."""
from __future__ import annotations

from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.dataflow_codec import validate_sink_reference as _validate_ref

import hashlib
import json
import math
import os
import stat
import time
from contextlib import contextmanager
from pathlib import Path
from demiflow.execution.contracts.errors import PlanContractError, require_plan_contract as _require
from demiflow.execution.contracts.artifact import validate_plan_artifact_ref as _validate_artifact_ref
from demiflow.execution.contracts.dataflow_errors import DataflowError as _err


@contextmanager
def _held_carrier(directory, name, check, *, missing_reason='corrupt_artifact'):
    """Keep no-follow parents and the actual regular-file descriptor together."""
    path = Path(directory).absolute() / name
    parent = os.open('/', os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    body = None
    try:
        for part in path.parts[1:-1]:
            check()
            child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
                            dir_fd=parent)
            os.close(parent)
            parent = child
        check()
        body = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC,
                       dir_fd=parent)
        before = os.fstat(body)
        if not stat.S_ISREG(before.st_mode):
            raise PlanContractError('unsafe_artifact', 'artifact carrier is not a regular file')
        yield body, before
        check()
        after = os.fstat(body)
        linked = os.stat(path.name, dir_fd=parent, follow_symlinks=False)
        version = lambda info: (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)
        if version(before) != version(after) or version(linked) != version(after):
            raise PlanContractError('corrupt_artifact', 'artifact carrier changed while reading')
    except FileNotFoundError as exc:
        raise PlanContractError(missing_reason, 'artifact carrier is missing') from exc
    except OSError as exc:
        raise PlanContractError('unsafe_artifact', 'artifact carrier is unsafe or unreadable') from exc
    finally:
        if body is not None:
            os.close(body)
        os.close(parent)


def read_plan_artifact(directory, ref, *, max_bytes: int, deadline: float | None = None,
                       check_read=None, decode_admit=None) -> dict:
    """Bounded, run-relative, symlink-refusing, digest-gated carrier read.

    A trusted caller may admit the actual authenticated bytearray through
    ``decode_admit(raw)`` before JSON allocates its tree. The callback only
    observes these bytes; it cannot replace the original carrier or identity.
    Reading storage and caller-retained values remain that caller's owners.
    """
    _validate_artifact_ref(ref, "artifact")
    _require(type(max_bytes) is int and max_bytes >= 0,
             "invalid_contract", "max_bytes must be a nonnegative int")
    _require(deadline is None or (type(deadline) in (int, float) and math.isfinite(deadline)),
             "invalid_contract", "deadline must be a finite monotonic timestamp")
    _require(check_read is None or callable(check_read),
             "invalid_contract", "check_read must be callable")
    _require(decode_admit is None or callable(decode_admit),
             "invalid_contract", "decode_admit must be callable")
    def check():
        if check_read is not None:
            check_read()
        if deadline is not None and time.monotonic() >= deadline:
            raise DataflowError('BUDGET_EXCEEDED', 'Historical read deadline exceeded')
    check()
    if ref["bytes"] > max_bytes:
        raise PlanContractError("artifact_too_large", "declared artifact bytes exceed the read budget")
    digest = hashlib.sha256()
    raw = bytearray()
    with _held_carrier(directory, ref['path'], check) as (descriptor, before):
        if before.st_size > max_bytes:
            raise PlanContractError("artifact_too_large", "artifact carrier exceeds the read budget")
        if before.st_size != ref['bytes']:
            raise PlanContractError("corrupt_artifact", "artifact carrier length differs")
        while len(raw) <= ref['bytes']:
            check()
            chunk = os.read(descriptor, min(65536, ref['bytes'] + 1 - len(raw)))
            check()
            if not chunk:
                break
            raw.extend(chunk)
            digest.update(chunk)
            del chunk
    if len(raw) > max_bytes:
        raise PlanContractError("artifact_too_large", "artifact carrier exceeds the read budget")
    if len(raw) != ref["bytes"]:
        raise PlanContractError("corrupt_artifact", "artifact carrier changed while reading")
    check()
    if digest.hexdigest() != ref["sha256"]:
        raise PlanContractError("corrupt_artifact", "artifact carrier digest differs")
    check()
    if decode_admit is not None:
        decode_admit(raw)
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
    try:
        return read_plan_artifact(directory, ref, max_bytes=max_bytes)
    except PlanContractError as exc:
        if exc.reason in ("artifact_too_large",):
            raise _err("BUDGET_EXCEEDED", str(exc.detail))
        if exc.reason in ("unsafe_artifact",):
            raise _err("INVALID_CONTRACT", str(exc.detail))
        raise _err("CORRUPT_ARTIFACT", str(exc.detail))

def read_json_artifact(store, ref, *, max_bytes, bounds, resident_bytes=None, retained=0):
    """Authenticate a JSON object under explicit caller read/resident budgets.

    Only the public store.read protocol is used. Its next chunk may be the whole
    encoded object, so that coexistence is admitted before the first read. The
    caller keeps the decoded value charged for its actual retained lifetime.
    """
    from demiflow.execution.contracts.record_codec import admit_workspace, decode_metadata
    from demiflow.execution.contracts.dataflow import Bounds
    _validate_ref(ref, what='JSON artifact')
    if type(bounds) is not Bounds:
        raise DataflowError('INVALID_CONTRACT', 'JSON artifact reader requires explicit original bounds')
    if type(max_bytes) is not int or not 0 < max_bytes < 2**63:
        raise DataflowError('INVALID_CONTRACT', 'JSON artifact read budget must be a positive int63')
    if ref.size_bytes > max_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'JSON artifact exceeds read budget')
    admit_workspace(4 * ref.size_bytes + 512, bounds, resident_bytes=resident_bytes, retained=retained)
    raw = bytearray()
    chunks = store.read(ref, max_bytes=max_bytes)
    failure = None
    try:
        for chunk in chunks:
            if type(chunk) is not bytes or len(raw) + len(chunk) > ref.size_bytes:
                raise DataflowError('CORRUPT_ARTIFACT', 'JSON artifact chunks exceed the original body')
            raw.extend(chunk)
            del chunk
        if len(raw) != ref.size_bytes:
            raise DataflowError('CORRUPT_ARTIFACT', 'JSON artifact length differs')
    except BaseException as exc:
        failure = exc
        raise
    finally:
        try:
            close = getattr(chunks, 'close', None)
            if close is not None:
                close()
        except BaseException as cleanup:
            if failure is None:
                raise
            failure.add_note('JSON artifact cleanup also failed: ' + str(cleanup))
    try:
        value = decode_metadata(raw, bounds, resident_bytes=resident_bytes, retained=retained)
    except ValueError:
        raise _err('CORRUPT_ARTIFACT', 'artifact is not valid JSON')
    if type(value) is not dict:
        raise _err('INVALID_CONTRACT', 'artifact is not a JSON object')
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
    _require(type(maximum) is int and maximum >= 0,
             'invalid_contract', 'Carrier read budget must be a nonnegative int')
    with _held_carrier(directory, name, lambda: None, missing_reason='unsafe_artifact') as (fd, before):
        if before.st_size > maximum or ref['bytes'] > maximum:
            raise PlanContractError('artifact_too_large', 'Carrier exceeds read budget')
        raw = bytearray()
        while len(raw) <= ref['bytes']:
            chunk = os.read(fd, min(65536, ref['bytes'] + 1 - len(raw)))
            if not chunk:
                break
            raw.extend(chunk)
            del chunk
    if len(raw) > maximum:
        raise PlanContractError('artifact_too_large', 'Carrier exceeds read budget')
    if len(raw) != ref['bytes'] or hashlib.sha256(raw).hexdigest() != ref['sha256']:
        raise PlanContractError('corrupt_artifact', 'Carrier digest or size differs')
    try:
        return json.loads(raw)
    except ValueError as exc:
        raise PlanContractError('corrupt_artifact', 'Carrier is not valid JSON') from exc
