"""Forge protected-file restoration, with explicit trusted control-write provenance."""
from __future__ import annotations

import base64
import os
from pathlib import Path
import shutil
import stat
import threading

from ..io import no_symlinks, publish_bytes
from ..platform import bounded_json
from ..platform_environment import read_bounded
from ..project_io import (
    CONTROL_ENV,
    _CONTROL_FILES,
    guarded_control_writes,
    physical_root,
    publish_project_control,
    read_control,
    record_authorized_tree_write,
)
from ..schema import ForgeError


def prepare_control_writes(root, path, nonce):
    """Record the original control bytes in the current private author interval."""
    files = {}
    for name in _CONTROL_FILES:
        target = no_symlinks(Path(root) / name)
        raw = read_bounded(target, 1024**2) if target.exists() else None
        files[name] = dict(
            source=base64.b64encode(raw).decode() if raw is not None else None,
            mode=stat.S_IMODE(target.stat().st_mode) if raw is not None else 0o600,
        )
    record = dict(root=physical_root(root), nonce=nonce, files=files, authorized_paths=[])
    publish_bytes(path, bounded_json(record, 4 * 1024**2), create=not path.exists())


def apply_control_writes(root, path, nonce, snapshot):
    """Preserve the last authorized version, including a published pending write."""
    record = read_control(path, 4 * 1024**2)
    if record['root'] != physical_root(root) or record['nonce'] != nonce:
        raise ForgeError('Control provenance belongs to another author interval', code='conflict')
    for name, item in record['files'].items():
        if name not in _CONTROL_FILES:
            raise ForgeError('Unexpected protected control evidence', code='conflict')
        raw = base64.b64decode(item['source']) if item['source'] is not None else None
        if item.get('pending'):
            target = Path(root) / name
            current = read_bounded(target, 1024**2) if target.exists() else None
            previous = item['pending']
            before = base64.b64decode(previous['source']) if previous['source'] is not None else None
            if current == before:
                raw, item = before, previous  # Planned publication did not happen.
            elif current != raw:
                raise ForgeError(
                    'Control publication outcome is unknown; automatic continuation stopped',
                    code='inspection_incomplete',
                )
        if raw is not None:
            snapshot[name] = (raw, item['mode'])
    return list(record.get('authorized_paths') or ())


_PROTECTED_GUARD_STATIC = (
    '.env',
    '.env.local',
    '.forge/state.json',
    'workspace.json',
    'AGENTS.md',
    'PIPELINE_SPEC.md',
)
_PROTECTED_GUARD_TREES = ('packages',)
_PROTECTED_GUARD_MAX_BYTES = 512 * 1024
_PROTECTED_TREE_MAX_ENTRIES = 2048
_PROTECTED_TREE_MAX_BYTES = 16 * 1024**2


class _ProtectedSnapshot(dict):
    """Pre-turn bytes of guarded files plus the exact file/dir listing of guarded trees.

    The host's control-channel publications update it from another thread; `lock` keeps a publication and a
    guard pass from interleaving.
    """

    def __init__(self):
        super().__init__()
        self.trees: dict[str, tuple[frozenset, frozenset, bool]] = {}
        self.lock = threading.RLock()


def _tree_listing(root: Path, top: str):
    """Return (files, dirs) relative paths under a guarded tree, or None when it exceeds budget."""
    base = root / top
    files, dirs = set(), set()
    try:
        if base.is_symlink() or not base.is_dir():
            return frozenset(), frozenset()
    except OSError:
        return frozenset(), frozenset()
    pending = [base]
    while pending:
        current = pending.pop()
        try:
            with os.scandir(current) as entries:
                for entry in entries:
                    rel = Path(entry.path).relative_to(root).as_posix()
                    if entry.name == '__pycache__':
                        continue
                    if len(files) + len(dirs) >= _PROTECTED_TREE_MAX_ENTRIES:
                        return None
                    if entry.is_dir(follow_symlinks=False):
                        dirs.add(rel)
                        pending.append(Path(entry.path))
                    else:
                        files.add(rel)
        except OSError:
            continue
    return frozenset(files), frozenset(dirs)


def _purge_pycache_dirs(target: Path) -> None:
    """Recursively remove `__pycache__` directories under an unauthorized tree before rmdir (P2-2)."""
    try:
        if target.is_symlink() or not target.is_dir():
            return
    except OSError:
        return
    pending = [target]
    pycache_dirs: list[Path] = []
    visited = 0
    while pending and visited < _PROTECTED_TREE_MAX_ENTRIES:
        current = pending.pop()
        visited += 1
        try:
            with os.scandir(current) as entries:
                for entry in entries:
                    if entry.is_symlink():
                        continue
                    if entry.is_dir(follow_symlinks=False):
                        child = Path(entry.path)
                        if entry.name == '__pycache__':
                            pycache_dirs.append(child)
                        else:
                            pending.append(child)
        except OSError:
            continue
    for cache_dir in pycache_dirs:
        if not cache_dir.is_symlink():
            shutil.rmtree(cache_dir, ignore_errors=True)


def _authorized_by_host(rel: str, authorized) -> bool:
    """Host controlled layout/dep writes are legitimate; single-segment role dirs authorize only themselves."""
    for item in authorized or ():
        if not isinstance(item, str) or not item:
            continue
        item = item.strip('/')
        if rel == item:
            return True
        if len(Path(item).parts) >= 2 and rel.startswith(item + '/'):
            return True
    return False


def _protected_guard_paths(root: Path) -> list[str]:
    """Return relative paths of project-internal secret/governance files guarded by Forge hooks."""
    paths = list(_PROTECTED_GUARD_STATIC)
    try:
        with os.scandir(root) as entries:
            for entry in entries:
                if (entry.name.startswith('.env.')
                        and entry.name not in {'.env.example', '.env.sample'}
                        and entry.name not in paths):
                    paths.append(entry.name)
    except OSError:
        pass
    return paths


def capture_protected_files(project_root) -> _ProtectedSnapshot:
    """Snapshot protected files and guarded trees (packages/) before a developer turn (OS-independent Forge guard)."""
    root = Path(project_root)
    snap = _ProtectedSnapshot()

    def remember(rel):
        path = root / rel
        try:
            info = path.lstat()
        except OSError:
            return
        if not stat.S_ISREG(info.st_mode) or info.st_size > (
            8 * 1024**2 if rel in _CONTROL_FILES else _PROTECTED_GUARD_MAX_BYTES
        ):
            return
        try:
            snap[rel] = (path.read_bytes(), info.st_mode & 0o777)
        except OSError:
            return

    for rel in _protected_guard_paths(root):
        remember(rel)
    for top in _PROTECTED_GUARD_TREES:
        listing = _tree_listing(root, top)
        if listing is None:
            continue
        files, dirs = listing
        total = 0
        for rel in sorted(files):
            try:
                total += (root / rel).lstat().st_size
            except OSError:
                continue
            if total > _PROTECTED_TREE_MAX_BYTES:
                break
            remember(rel)
        snap.trees[top] = (files, dirs, (root / top).is_dir() and not (root / top).is_symlink())
    return snap


def enforce_protected_files(
    project_root,
    before_snapshot: _ProtectedSnapshot | None,
    authorized=(),
) -> list[str]:
    """Detect and restore unauthorized mutation/deletion/creation of protected files after a developer turn.

    Paths written by controlled Forge layout/dep actions (``authorized``) are legitimate and kept.
    """
    lock = getattr(before_snapshot, 'lock', None)
    if lock is None:
        return _enforce_protected_files(project_root, before_snapshot, authorized)
    with lock:
        return _enforce_protected_files(project_root, before_snapshot, authorized)


def _enforce_protected_files(project_root, before_snapshot, authorized):
    if before_snapshot is None:
        return []
    trees = before_snapshot.trees
    if not before_snapshot and not trees:
        return []
    root = Path(project_root)
    violations: list[str] = []
    for top, (old_files, old_dirs, existed) in sorted(trees.items()):
        listing = _tree_listing(root, top)
        if listing is None:
            continue
        files, dirs = listing
        for rel in sorted(files - old_files):
            if _authorized_by_host(rel, authorized):
                continue
            violations.append(rel)
            try:
                (root / rel).unlink()
            except OSError:
                pass
        for rel in sorted(dirs - old_dirs, key=lambda item: -len(Path(item).parts)):
            if _authorized_by_host(rel, authorized):
                continue
            target_dir = root / rel
            _purge_pycache_dirs(target_dir)
            try:
                target_dir.rmdir()
            except OSError:
                pass
        if not existed and not _authorized_by_host(top, authorized):
            top_dir = root / top
            _purge_pycache_dirs(top_dir)
            try:
                top_dir.rmdir()
            except OSError:
                pass
    for rel, (orig_bytes, orig_mode) in sorted(before_snapshot.items()):
        if _authorized_by_host(rel, authorized):
            continue
        path = root / rel
        mutated = False
        try:
            info = path.lstat()
            if not stat.S_ISREG(info.st_mode):
                mutated = True
            elif path.read_bytes() != orig_bytes:
                mutated = True
        except OSError:
            mutated = True
        if not mutated:
            continue
        violations.append(rel)
        try:
            if path.is_symlink():
                path.unlink()
            path.parent.mkdir(parents=True, exist_ok=True)
            tmp = path.with_name(f'.{path.name}.forge-restore-{os.getpid()}')
            tmp.write_bytes(orig_bytes)
            try:
                os.chmod(tmp, orig_mode)
            except OSError:
                pass
            os.replace(tmp, path)
        except OSError:
            pass
    return violations


__all__ = [
    'CONTROL_ENV',
    'apply_control_writes',
    'capture_protected_files',
    'enforce_protected_files',
    'guarded_control_writes',
    'physical_root',
    'prepare_control_writes',
    'publish_project_control',
    'record_authorized_tree_write',
]
