"""Project control I/O, physical root identity, and trusted control-write provenance."""
from __future__ import annotations

import base64
from contextlib import contextmanager
from contextvars import ContextVar
import fcntl
import json
import math
import os
from pathlib import Path, PurePosixPath
import re
import stat

from demiflow.forge.io import directory_handle, no_symlinks, publish_bytes
from demiflow.forge.platform import bounded_json, content_digest
from demiflow.forge.platform_environment import read_bounded
from demiflow.forge.schema import ForgeError

SYSTEM_PRIVATE_PATHS = tuple(Path(path) for path in (
    '/etc/shadow', '/etc/gshadow', '/etc/ssh', '/etc/ssl/private', '/etc/sudoers', '/etc/sudoers.d',
))

CONTROL_ENV = 'DEMIFLOW_FORGE_CONTROL_WRITES'
_CONTROL_FILES = ('workspace.json', '.forge/state.json')
_control_publisher: ContextVar = ContextVar('forge_control_publisher', default=None)


def physical_root(root):
    root = no_symlinks(Path(root).absolute())
    if root != root.resolve(strict=True) or not root.is_dir():
        raise ForgeError('Development needs a physical project root', code='conflict')
    info = root.stat()
    return dict(path=str(root), device=info.st_dev, inode=info.st_ino)


def identifier(value):
    if not isinstance(value, str) or not re.fullmatch(
        r"[A-Za-z][A-Za-z0-9_-]{0,63}", value
    ):
        raise ForgeError("Name must use 1..64 letters, digits, underscores or hyphens")
    return value


def relative_path(root, value):
    if not isinstance(value, str):
        raise ForgeError("Expected a relative path", code='invalid_request')
    path = PurePosixPath(value)
    if (
        not path.parts
        or path.is_absolute()
        or str(path) != value
        or any(p in {".", ".."} for p in path.parts)
        or "\\" in value
    ):
        raise ForgeError("Path must stay within its declared root", code='invalid_request')
    result = Path(root).absolute().joinpath(*path.parts)
    no_symlinks(result)
    return result


def decode_control(raw):
    def unique_fields(pairs):
        value = {}
        for key, item in pairs:
            if key in value:
                raise ForgeError('Duplicate control field: ' + key[:128], code='invalid_request')
            value[key] = item
        return value

    def finite(value):
        number = float(value)
        if not math.isfinite(number):
            raise ValueError('Nonfinite JSON number')
        return number

    try:
        return json.loads(raw, object_pairs_hook=unique_fields, parse_float=finite, parse_constant=finite)
    except ForgeError:
        raise
    except (ValueError, RecursionError) as exc:
        raise ForgeError(f'Invalid control JSON: {exc}', code='invalid_request') from exc


def read_control(path, maximum=1024**2):
    try:
        return decode_control(read_bounded(Path(path), maximum))
    except FileNotFoundError as exc:
        raise ForgeError(f'Control file not found: {Path(path).name}', code='not_found') from exc


@contextmanager
def control_lock(root):
    with directory_handle(Path(root) / '.forge') as parent:
        fd = os.open('control.lock', os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600, dir_fd=parent)
        try:
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                raise ForgeError('Project lock must be a regular file', code='conflict')
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise ForgeError('Workspace is being updated; retry', code='busy') from exc
            yield
        finally:
            os.close(fd)


def write_control(path, value, *, expected=None, create=False):
    path = no_symlinks(Path(path))
    raw = bounded_json(value, 8 * 1024**2)
    if expected is None:
        publish_bytes(path, raw)
        return
    if create:
        raise ForgeError('Cannot create with a previous control digest', code='conflict')
    try:
        current = read_control(path, 8 * 1024**2)
    except ForgeError as exc:
        if exc.code == 'not_found':
            raise ForgeError('Expected control no longer exists', code='conflict') from exc
        raise
    if content_digest(current) != expected:
        raise ForgeError('Control changed; refresh before replacing', code='conflict')
    publish_bytes(path, raw, create=False)


def capture_control_snapshot(root) -> dict[str, tuple[bytes, int]]:
    """Capture initial bytes & modes of `_CONTROL_FILES` for `guarded_control_writes`."""
    root = Path(root)
    snap: dict[str, tuple[bytes, int]] = {}
    for name in _CONTROL_FILES:
        target = no_symlinks(root / name)
        if target.exists():
            snap[name] = (read_bounded(target, 8 * 1024**2), stat.S_IMODE(target.stat().st_mode))
    return snap


@contextmanager
def guarded_control_writes(root, snapshot, authorize):
    """Bind a trusted caller's protected snapshot to exact publications in this operation."""
    root = Path(root)

    def verify():
        authorize()
        for name in _CONTROL_FILES:
            path = no_symlinks(root / name)
            current = read_bounded(path, 8 * 1024**2) if path.exists() else None
            previous = snapshot.get(name)
            if current != (previous[0] if previous else None):
                raise ForgeError('Protected control changed outside the authorized operation', code='inputs_changed')

    def publish(path, raw, *, create):
        name = Path(path).relative_to(root).as_posix()
        if name not in _CONTROL_FILES:
            raise ForgeError('Unexpected control publication', code='conflict')
        verify()
        publish_bytes(path, raw, create=create)
        snapshot[name] = (raw, 0o600)

    verify()
    token = _control_publisher.set(publish)
    try:
        yield
    finally:
        _control_publisher.reset(token)


def record_authorized_tree_write(root, rel_path: str) -> None:
    """Record an authorized tree mutation (e.g. `forge dep vendor/remove`) for trusted local CLI."""
    location = os.environ.get(CONTROL_ENV)
    if not location:
        return
    record_path = no_symlinks(Path(location))
    if not record_path.is_file():
        return
    record = read_control(record_path, 4 * 1024**2)
    if physical_root(root) != record['root']:
        return
    rel = str(rel_path).strip('/')
    if not rel:
        return
    authorized = list(record.get('authorized_paths') or ())
    if rel not in authorized:
        authorized.append(rel)
    record['authorized_paths'] = authorized
    publish_bytes(record_path, bounded_json(record, 4 * 1024**2), create=False)


def publish_project_control(path, raw, *, create=False):
    """Persist exact authorized bytes before a native Forge control publication."""
    publisher = _control_publisher.get()
    if publisher is not None:
        return publisher(path, raw, create=create)
    location = os.environ.get(CONTROL_ENV)
    if not location:
        return publish_bytes(path, raw, create=create)
    record_path = no_symlinks(Path(location))
    record = read_control(record_path, 4 * 1024**2)
    root = Path(record['root']['path'])
    if physical_root(root) != record['root']:
        raise ForgeError('Control publication root changed', code='conflict')
    name = Path(path).relative_to(root).as_posix()
    if name not in _CONTROL_FILES:
        raise ForgeError('Unexpected protected control publication', code='conflict')
    previous = record['files'][name]
    if previous.get('pending'):
        raise ForgeError('Previous control publication needs recovery', code='conflict')
    expected = base64.b64decode(previous['source']) if previous['source'] is not None else None
    current = read_bounded(path, 1024**2) if Path(path).exists() else None
    if current != expected:
        raise ForgeError('Protected control changed outside a Forge operation', code='inputs_changed')
    planned = dict(source=base64.b64encode(raw).decode(), mode=previous['mode'], pending=previous)
    record['files'][name] = planned
    publish_bytes(record_path, bounded_json(record, 4 * 1024**2), create=False)
    publish_bytes(path, raw, create=create)
    planned.pop('pending')
    publish_bytes(record_path, bounded_json(record, 4 * 1024**2), create=False)
