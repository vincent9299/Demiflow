"""Project control I/O, safe project paths, project-owned .env files, and trusted control-write provenance."""
from __future__ import annotations

import base64
from contextlib import contextmanager, nullcontext
from contextvars import ContextVar
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path, PurePosixPath
import re
import stat

from demiflow.forge.io import directory_handle, no_symlinks, publish_bytes
from demiflow.forge.platform import bounded_json, content_digest
from demiflow.forge.platform_environment import read_bounded, regular_file_chunks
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


def plain_path(value):
    if type(value) is not str or not value or len(value) > 2048:
        raise ForgeError('Invalid scoped path', code='operation_rejected')
    if value.startswith('/') or '\\' in value or any(p in {'', '.', '..'} for p in value.split('/')):
        raise ForgeError('Scoped paths must be normalized relative paths', code='operation_rejected')
    return value


def safe_path(root, relative, *, missing=False):
    path = Path(root)
    for component in plain_path(relative).split('/'):
        path = path / component
        try:
            info = path.lstat()
        except FileNotFoundError:
            if missing:
                continue
            raise
        if stat.S_ISLNK(info.st_mode) or not (stat.S_ISREG(info.st_mode) or stat.S_ISDIR(info.st_mode)):
            raise ForgeError('Symbolic links and special files are outside the development scope', code='operation_rejected')
        if stat.S_ISREG(info.st_mode) and info.st_nlink != 1:
            raise ForgeError('Hard-linked files are outside the development scope', code='operation_rejected')
    return path


def source_digest(path, maximum=None) -> str:
    digest = hashlib.sha256()
    for chunk in regular_file_chunks(path, maximum):
        digest.update(chunk)
    return digest.hexdigest()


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
    """Bind a trusted caller's protected snapshot to exact publications in this operation.

    A snapshot shared with the caller's guard carries a `lock`; a publication and its record happen under it.
    """
    root = Path(root)
    lock = getattr(snapshot, 'lock', None) or nullcontext()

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
        with lock:
            verify()
            publish_bytes(path, raw, create=create)
            snapshot[name] = (raw, 0o600)

    with lock:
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


# Project-owned .env / .env.example parsing and prompt credential discovery.
MAX_DOTENV_BYTES = 64 * 1024
_ENV_NAME_RE = re.compile(r'^[A-Z_][A-Z0-9_]{0,127}$')
_SECRET_LITERAL_RE = re.compile(r'(?:sk-proj-[A-Za-z0-9_-]{20,}|sk-[A-Za-z0-9]{20,}|ghp_[A-Za-z0-9]{30,}|AIza[0-9A-Za-z_-]{30,})')
_PLACEHOLDER_VALUE_RE = re.compile(r'^(?:<[^>]*>|\$\{[^}]*\}|YOUR_[A-Z0-9_]+|REPLACE_[A-Z0-9_]+|CHANGEME|TODO|xxx+)$', re.IGNORECASE)


def parse_dotenv(text: str, *, allow_empty: bool = False) -> dict[str, str]:
    """Parse standard KEY=VALUE dotenv text without executing shell syntax."""
    result: dict[str, str] = {}
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith('#'):
            continue
        if line.startswith('export '):
            line = line[len('export '):].strip()
        if '=' not in line:
            continue
        key, raw_val = line.split('=', 1)
        key = key.strip()
        if not _ENV_NAME_RE.fullmatch(key):
            continue
        val = raw_val.strip()
        if len(val) >= 2 and val[0] == val[-1] and val[0] in ('"', "'"):
            val = val[1:-1]
        else:
            # Strip unquoted trailing inline comment (`VALUE # comment`)
            if ' #' in val:
                val = val.split(' #', 1)[0].rstrip()
        if any(ch in val for ch in ('\0', '\r', '\n')):
            raise ForgeError(f'Invalid control character in project environment variable: {key}', code='invalid_request')
        if val or allow_empty:
            result[key] = val
    return result


def load_project_env(root: Path, *, filename: str = '.env', allow_empty: bool = False) -> dict[str, str]:
    """Safely read project-owned <root>/<filename> (rejecting symlinks and oversized files)."""
    root = Path(root).absolute()
    path = root / filename
    if not path.exists() and not path.is_symlink():
        return {}
    if path.is_symlink() or not path.is_file():
        raise ForgeError(f'Project environment file must be a regular file: {filename}', code='invalid_request')
    raw = read_bounded(path, MAX_DOTENV_BYTES)
    try:
        text = raw.decode('utf-8')
    except UnicodeDecodeError as exc:
        raise ForgeError(f'Project environment file must be valid UTF-8: {filename}', code='invalid_request') from exc
    return parse_dotenv(text, allow_empty=allow_empty)


def declared_prompt_env_names(root: Path, *, exclude=()) -> set[str]:
    """Collect api_key_env / base_url_env variable names declared in project prompts/*.yaml."""
    import yaml

    root = Path(root).absolute()
    prompts_dir = root / 'prompts'
    if not prompts_dir.is_dir() or prompts_dir.is_symlink():
        return set()
    names: set[str] = set()
    files = sorted(prompts_dir.rglob('*'))
    for fp in files[:512]:
        if not fp.is_file() or fp.is_symlink() or fp.suffix.lower() not in ('.yaml', '.yml'):
            continue
        rel = fp.relative_to(root).as_posix()
        if any(Path(rel).is_relative_to(parent) for parent in exclude):
            continue
        try:
            raw = read_bounded(fp, 256 * 1024)
            doc = yaml.safe_load(raw.decode('utf-8', errors='ignore'))
        except Exception:
            continue
        _collect_env_fields(doc, names)
    return names


def _collect_env_fields(obj, out: set[str], depth: int = 0):
    if depth > 16:
        return
    if isinstance(obj, dict):
        for k, v in obj.items():
            if k in ('api_key_env', 'base_url_env') and isinstance(v, str):
                cand = v.strip()
                if _ENV_NAME_RE.fullmatch(cand):
                    out.add(cand)
            else:
                _collect_env_fields(v, out, depth + 1)
    elif isinstance(obj, list):
        for item in obj:
            _collect_env_fields(item, out, depth + 1)


def is_placeholder_or_empty(value: str) -> bool:
    s = value.strip()
    return not s or bool(_PLACEHOLDER_VALUE_RE.fullmatch(s))


def find_hardcoded_secret_line(text: str) -> int | None:
    """Return 1-based line number of an obvious hardcoded API secret literal, or None."""
    for lineno, line in enumerate(text.splitlines(), 1):
        if _SECRET_LITERAL_RE.search(line):
            return lineno
    return None


def ensure_gitignore_env(root: Path) -> bool:
    """Ensure <root>/.gitignore ignores local .env files and .forge/ state without clobbering existing rules."""
    root = Path(root).absolute()
    gi = root / '.gitignore'
    if gi.is_symlink():
        return False
    existing = ''
    if gi.is_file():
        try:
            existing = read_bounded(gi, 64 * 1024).decode('utf-8', errors='ignore')
        except Exception:
            return False
    lines = {line.strip() for line in existing.splitlines() if line.strip() and not line.strip().startswith('#')}
    needed = [entry for entry in ('.env', '.env.local', '.forge/') if entry not in lines and entry.rstrip('/') not in lines]
    if not needed:
        return False
    prefix = '' if (not existing or existing.endswith('\n')) else '\n'
    header = '' if existing else '# Project local runtime environment & Forge internal state\n'
    gi.write_text(existing + prefix + header + '\n'.join(needed) + '\n', encoding='utf-8')
    return True
