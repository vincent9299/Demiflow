"""Durable engineering receipts and cooperative writer admission shared by CLI and hosts.

This is an author-interval fence, not a Pipeline resource or run registry. The
owner supplies its existing unit identity and retires only after durable cleanup.
A row fences the physical directory it recorded, so rows of other projects never
block a claim.
"""
from __future__ import annotations

from contextlib import contextmanager
import fcntl
import hashlib
import os
from pathlib import Path
import stat
import time

from ..io import ensure_directory, no_symlinks, publish_bytes
from ..platform import bounded_json, content_digest
from ..project_io import physical_root, read_control, write_control
from ..schema import ForgeError


def _private(directory):
    ensure_directory(directory)
    info = directory.stat()
    if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) & 0o077:
        raise ForgeError('Engineering state must be private to the current UID', code='conflict')
    return directory


def writer_domain():
    """Fixed same-UID domain, deliberately independent of TMPDIR and task state."""
    return _private(Path('/tmp') / ('demiflow-forge-writers-' + str(os.geteuid())))


@contextmanager
def _locked(directory, name, *, wait_seconds=0):
    fd = os.open(directory / name, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_uid != os.geteuid():
            raise ForgeError('Invalid engineering lock', code='conflict')
        deadline = time.monotonic() + wait_seconds
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError as exc:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise ForgeError('Engineering operation is busy', code='busy') from exc
                time.sleep(min(.01, remaining))
        yield
    finally:
        os.close(fd)


@contextmanager
def _writers():
    directory = writer_domain()
    with _locked(directory, 'admission.lock', wait_seconds=1):
        index = directory / 'writers.json'
        rows = read_control(index, 2 * 1024**2) if index.exists() else {}
        if not isinstance(rows, dict) or len(rows) > 512:
            raise ForgeError('Writer admission state exceeds its bound', code='resource_limit')
        yield rows
        publish_bytes(index, bounded_json(rows, 2 * 1024**2), create=not index.exists())


def writer_key(owner):
    """Stable owner key, saved by the host before publishing admission."""
    if not isinstance(owner, str) or not 1 <= len(owner.encode()) <= 512:
        raise ForgeError('Invalid engineering owner', code='invalid_request')
    return hashlib.sha256(owner.encode()).hexdigest()


def _released(row):
    """Only the writer's own unit lock can prove that no process of it remains."""
    from ...resources.process_observation import unit_stopped
    try:
        return unit_stopped(row['unit'], row['unit_identity'])
    except (OSError, KeyError, TypeError):
        return False  # missing ownership evidence is unknown, never proof of stopped execution


def _enclosing(identity):
    """Physical identities of a root and of every directory above it."""
    found = {(identity['device'], identity['inode'])}
    for parent in Path(identity['path']).parents:
        try:
            info = parent.stat()
        except OSError:
            continue
        found.add((info.st_dev, info.st_ino))
    return found


def claim_writer(root, owner, unit_path, unit_identity):
    """Reserve a physical root before spawn or a warm-connection handoff.

    While a recorded directory keeps its identity, its row blocks that directory and
    every nested or enclosing path. A directory that moved or vanished can no longer be
    found by its path: its row blocks only a root that is that directory or lies inside
    it, and the row is dropped once its writer unit proves released.
    """
    identity = physical_root(root)
    key = writer_key(owner)
    unit = no_symlinks(Path(unit_path).absolute())
    info = unit.stat()
    if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
            or unit_identity != dict(device=info.st_dev, inode=info.st_ino)):
        raise ForgeError('Writer unit identity changed', code='conflict')
    path = Path(identity['path'])
    enclosing = None
    refusal = None
    with _writers() as rows:
        for saved_key, row in list(rows.items()):
            recorded = row['root']
            try:
                current = physical_root(recorded['path']) == recorded
            except (OSError, ValueError):
                current = False
            if not current and _released(row):
                del rows[saved_key]
                continue
            if saved_key == key:
                if (recorded, row['unit'], row['unit_identity']) != (identity, str(unit), unit_identity):
                    refusal = ForgeError('Writer owner was rebound', code='conflict')
                    break
                return key
            if current:
                other = Path(recorded['path'])
                if ((recorded['device'], recorded['inode']) == (identity['device'], identity['inode'])
                        or path == other or path in other.parents or other in path.parents):
                    refusal = ForgeError('This physical project has an active or unresolved author; its owner '
                                         f'must finish or recover it (writer unit {row["unit"]})', code='busy')
                    break
                continue
            if enclosing is None:
                enclosing = _enclosing(identity)
            if (recorded['device'], recorded['inode']) in enclosing:
                refusal = ForgeError(f'This project is, or lies inside, a directory moved from {recorded["path"]} '
                                     'while its author was active or unresolved; its owner must finish recovery '
                                     f'(writer unit {row["unit"]})', code='busy')
                break
        else:
            if len(rows) >= 512:
                refusal = ForgeError('Writer admission records require cleanup', code='resource_limit')
            else:
                rows[key] = dict(root=identity, unit=str(unit), unit_identity=unit_identity, phase='admitted')
    if refusal is not None:
        raise refusal  # raised after the ledger saved the rows dropped above
    return key


def start_writer(key):
    with _writers() as rows:
        if key not in rows:
            raise ForgeError('Writer admission is missing', code='conflict')
        try:
            current = physical_root(rows[key]['root']['path']) == rows[key]['root']
        except (OSError, ValueError):
            current = False
        if not current:
            raise ForgeError('Project identity changed before author dispatch', code='conflict')
        rows[key]['phase'] = 'spawning'


def retire_writer(key, *, terminal, cleanup):
    """The original host calls this only after committing its terminal/drain receipt."""
    if not terminal or cleanup != 'complete':
        return False
    with _writers() as rows:
        rows.pop(key, None)
    return True


class DevelopmentState:
    """One private CLI operation with atomic receipts and a stable original session."""

    def __init__(self, directory, root):
        self.directory = _private(no_symlinks(Path(directory).absolute()))
        self.root = physical_root(root)
        if self.directory == Path(root) or Path(root) in self.directory.parents:
            raise ForgeError('Engineering receipts must stay outside author source', code='invalid_request')
        self.path = self.directory / 'receipt.json'

    @contextmanager
    def lock(self):
        with _locked(self.directory, 'operation.lock'):
            yield self

    def load(self):
        value = read_control(self.path, 8 * 1024**2)
        if value.get('root') != self.root or value.get('format') != 'demiflow_forge_development_state_v1':
            raise ForgeError('Engineering receipt belongs to another project or format', code='conflict')
        return value

    def save(self, value):
        if value.get('root') != self.root:
            raise ForgeError('Engineering project identity changed', code='conflict')
        expected = content_digest(read_control(self.path, 8 * 1024**2)) if self.path.exists() else None
        write_control(self.path, value, expected=expected, create=expected is None)


__all__ = [
    'DevelopmentState',
    '_private',
    'claim_writer',
    'physical_root',
    'retire_writer',
    'start_writer',
    'writer_domain',
    'writer_key',
]
