"""Collect bounded, immutable candidate review evidence without importing business code."""
from __future__ import annotations

import ast
from collections import deque
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import stat
import struct
import zlib

from demiflow.forge.project import (
    discover_project_sources,
    validate_entry,
    validate_parameter_path,
)
from demiflow.forge.runtime.context import ROLE_DIRS
from demiflow.forge.runtime.env import (
    inspect_dependencies,
    redact_declaration_text,
    redact_dependency_urls,
)
from demiflow.forge.schema import ForgeError, canonical, digest
from demiflow.forge.source_snapshot import SOURCE_BYTES

MAX_FILES = 256
FILE_BYTES = SOURCE_BYTES
TOTAL_BYTES = 8 * 1024**2
UNIT_FILES = 48
UNIT_BYTES = 224 * 1024
MAX_UNITS = 32
SCAN_BYTES = 16 * 1024**2
INDEX_BYTES = 2 * 1024**2
MAX_WORKFLOW_BYTES = 256 * 1024
MAX_WORKFLOW_NODES = 64

TEXT_SUFFIXES = {'.py', '.yaml', '.yml', '.json', '.md', '.txt', '.toml', '.rst'}
BULK_ROOTS = {'runs', 'outputs', 'artifacts', 'data', 'datasets', 'build', 'dist', 'venv'}
SKIP_DIRS = {'__pycache__', 'node_modules'}
REVIEWABLE_ROOTS = frozenset({
    'flows', 'operators', 'prompts', 'configs', 'parameters', 'workflows', 'tests', 'docs',
})
REVIEWABLE_ROOT_FILES = frozenset({'README.md', 'pyproject.toml'})
PRIVATE_PART = re.compile(
    r'(?:^|[_.-])(?:auth|credentials?|secrets?|passwords?|private[_-]?key|api[_-]?key|tokens?)(?:$|[_.-])',
    re.I,
)


def _no_symlinks(path: Path) -> Path:
    for part in (path, *path.parents):
        if part.is_symlink():
            raise ForgeError(f'Symlink in Forge path: {part}')
    return path


def _relative_path(root: Path, value: str) -> Path:
    if not isinstance(value, str):
        raise ForgeError('Expected a relative path', code='invalid_request')
    pure = PurePosixPath(value)
    if (
        not pure.parts
        or pure.is_absolute()
        or str(pure) != value
        or any(p in {'.', '..'} for p in pure.parts)
        or '\\' in value
    ):
        raise ForgeError('Path must stay within its declared root', code='invalid_request')
    return _no_symlinks(Path(root).absolute().joinpath(*pure.parts))


def _read_bounded(path: Path, maximum: int) -> bytes:
    path = _no_symlinks(Path(path))
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, 'rb') as stream:
        before = os.fstat(fd)
        if not stat.S_ISREG(before.st_mode):
            raise ForgeError('Metadata must be a regular file')
        if before.st_size > maximum:
            raise ForgeError(f'Metadata exceeds byte budget: {path.name}', code='resource_limit')
        raw = stream.read(before.st_size + 1)
        after = os.fstat(fd)
    current = os.stat(path, follow_symlinks=False)
    keys = ('st_dev', 'st_ino', 'st_size', 'st_mtime_ns', 'st_ctime_ns')
    if (
        len(raw) > maximum
        or len(raw) != before.st_size
        or any(getattr(before, k) != getattr(after, k) or getattr(after, k) != getattr(current, k) for k in keys)
    ):
        raise ForgeError('Metadata changed while reading', code='conflict')
    return raw


def _permitted(name: str, excluded) -> bool:
    parts = Path(name).parts
    return (
        bool(parts)
        and parts[0] not in BULK_ROOTS
        and all(
            not part.startswith('.') and part not in SKIP_DIRS and not PRIVATE_PART.search(part)
            for part in parts
        )
        and not any(name == item or name.startswith(item + '/') for item in excluded)
    )


def _check_path(root: Path, name: str, excluded) -> Path:
    path = _relative_path(root, name)
    if (
        len(name.encode()) > 1024
        or any(ord(char) < 32 for char in name)
        or path.suffix.lower() not in TEXT_SUFFIXES
        or not _permitted(name, excluded)
    ):
        raise ForgeError(
            'Selected evidence is outside the reviewable source scope: ' + name,
            code='invalid_request',
        )
    return path


def is_reviewable_path(root: Path, name: str, excluded=()) -> bool:
    """Return True if ``name`` is an existing, permitted, non-symlink project file eligible for citation."""
    if not isinstance(name, str) or not name:
        return False
    top = name.split('/')[0]
    if name not in REVIEWABLE_ROOT_FILES and top not in REVIEWABLE_ROOTS:
        return False
    try:
        target = _check_path(Path(root).absolute(), name, excluded)
    except ForgeError:
        return False
    return target.is_file() and target.stat().st_size <= FILE_BYTES


# ---------------------------------------------------------------------------
# Pure-Python bounded Git object / tree / index / ignore reader (no subprocess)
# ---------------------------------------------------------------------------

_PACK_TYPES = {1: 'commit', 2: 'tree', 3: 'blob', 4: 'tag'}


def _apply_git_delta(base: bytes, delta: bytes, maximum: int) -> bytes:
    pos = 0
    end = len(delta)

    def read_varint() -> int:
        nonlocal pos
        val = 0
        shift = 0
        while True:
            if pos >= end:
                raise ForgeError('Corrupt Git delta header', code='inspection_incomplete')
            byte = delta[pos]
            pos += 1
            val |= (byte & 0x7F) << shift
            if not (byte & 0x80):
                return val
            shift += 7

    src_size = read_varint()
    dst_size = read_varint()
    if src_size != len(base):
        raise ForgeError('Git delta base size mismatch', code='inspection_incomplete')
    if dst_size > maximum:
        raise ForgeError('Git evidence exceeds its byte limit; narrow the review scope', code='resource_limit')
    out = bytearray()
    while pos < end:
        cmd = delta[pos]
        pos += 1
        if cmd & 0x80:
            cp_off = 0
            cp_size = 0
            for bit, shift in ((0x01, 0), (0x02, 8), (0x04, 16), (0x08, 24)):
                if cmd & bit:
                    cp_off |= delta[pos] << shift
                    pos += 1
            for bit, shift in ((0x10, 0), (0x20, 8), (0x40, 16)):
                if cmd & bit:
                    cp_size |= delta[pos] << shift
                    pos += 1
            if cp_size == 0:
                cp_size = 0x10000
            if cp_off + cp_size > len(base):
                raise ForgeError('Git delta copy out of bounds', code='inspection_incomplete')
            out.extend(base[cp_off:cp_off + cp_size])
        elif cmd:
            if pos + cmd > end:
                raise ForgeError('Git delta insert out of bounds', code='inspection_incomplete')
            out.extend(delta[pos:pos + cmd])
            pos += cmd
        else:
            raise ForgeError('Invalid Git delta opcode', code='inspection_incomplete')
        if len(out) > maximum:
            raise ForgeError('Git evidence exceeds its byte limit; narrow the review scope', code='resource_limit')
    if len(out) != dst_size:
        raise ForgeError('Git delta output size mismatch', code='inspection_incomplete')
    return bytes(out)


def _gitignore_regex(pattern: str) -> tuple[re.Pattern[str], bool]:
    anchored = '/' in pattern
    if pattern.startswith('/'):
        pattern = pattern[1:]
    parts: list[str] = []
    i = 0
    n = len(pattern)
    while i < n:
        if pattern[i:i + 3] == '**/':
            parts.append('(?:.+/)?')
            i += 3
        elif pattern[i:i + 3] == '/**':
            parts.append('(?:/.*)?')
            i += 3
        elif pattern[i:i + 2] == '**':
            parts.append('.*')
            i += 2
        elif pattern[i] == '*':
            parts.append('[^/]*')
            i += 1
        elif pattern[i] == '?':
            parts.append('[^/]')
            i += 1
        elif pattern[i] == '\\' and i + 1 < n:
            parts.append(re.escape(pattern[i + 1]))
            i += 2
        elif pattern[i] == '[':
            end = pattern.find(']', i + 1)
            if end > i:
                inner = pattern[i + 1:end]
                if inner.startswith('!'):
                    inner = '^' + inner[1:]
                parts.append('[' + inner + ']')
                i = end + 1
            else:
                parts.append(re.escape(pattern[i]))
                i += 1
        else:
            parts.append(re.escape(pattern[i]))
            i += 1
    body = ''.join(parts)
    if anchored:
        return re.compile(rf'^{body}$'), True
    return re.compile(rf'^(?:.+/)?{body}$'), False


class _GitIgnore:
    def __init__(self) -> None:
        self._rules: list[tuple[str, bool, bool, re.Pattern[str]]] = []

    def add_file(self, path: Path, base_rel: str) -> None:
        try:
            if not path.is_file() or path.is_symlink() or path.stat().st_size > 256 * 1024:
                return
            lines = path.read_text(encoding='utf-8', errors='ignore').splitlines()
        except OSError:
            return
        for raw in lines:
            line = raw.rstrip('\r\n')
            if not line or line.startswith('#'):
                continue
            while line.endswith(' ') and not line.endswith('\\ '):
                line = line[:-1]
            if not line:
                continue
            negated = line.startswith('!')
            if negated:
                line = line[1:]
            dir_only = line.endswith('/')
            if dir_only:
                line = line.rstrip('/')
            if not line:
                continue
            try:
                regex, _ = _gitignore_regex(line)
            except re.error:
                continue
            self._rules.append((base_rel, negated, dir_only, regex))

    def is_ignored(self, rel_from_worktree: str, *, is_dir: bool) -> bool:
        ignored = False
        for base_rel, negated, dir_only, regex in self._rules:
            if dir_only and not is_dir:
                continue
            if base_rel:
                if not rel_from_worktree.startswith(base_rel + '/'):
                    continue
                sub = rel_from_worktree[len(base_rel) + 1:]
            else:
                sub = rel_from_worktree
            if regex.match(sub):
                ignored = not negated
        return ignored


class _GitRepo:
    def __init__(self, worktree: Path, git_dir: Path, common_dir: Path, prefix: str) -> None:
        self.worktree = worktree
        self.git_dir = git_dir
        self.common_dir = common_dir
        self.prefix = prefix
        self.oid_bytes = 32 if self._is_sha256() else 20
        self.oid_hex_len = self.oid_bytes * 2
        self._packed_refs: dict[str, str] | None = None
        self._pack_indexes: list[tuple[Path, Path, bytes]] | None = None

    @classmethod
    def discover(cls, root: Path) -> _GitRepo | None:
        for cur in (root, *root.parents):
            dot_git = cur / '.git'
            if dot_git.is_symlink():
                raise ForgeError(f'Symlink in Forge path: {dot_git}')
            if dot_git.is_dir():
                prefix = '' if root == cur else root.relative_to(cur).as_posix()
                return cls(cur, dot_git, dot_git, prefix)
            if dot_git.is_file():
                try:
                    raw = dot_git.read_bytes()
                except OSError:
                    return None
                if len(raw) > 4096 or not raw.startswith(b'gitdir:'):
                    return None
                target_str = raw.split(b':', 1)[1].strip().decode('utf-8', errors='replace')
                git_dir = (cur / target_str).resolve()
                common_dir = git_dir
                commondir_file = git_dir / 'commondir'
                if commondir_file.is_file():
                    rel_common = commondir_file.read_text(encoding='utf-8').strip()
                    common_dir = (git_dir / rel_common).resolve()
                prefix = '' if root == cur else root.relative_to(cur).as_posix()
                return cls(cur, git_dir, common_dir, prefix)
        return None

    def _is_sha256(self) -> bool:
        cfg = self.common_dir / 'config'
        if not cfg.is_file():
            return False
        try:
            text = cfg.read_text(encoding='utf-8', errors='ignore')
        except OSError:
            return False
        return bool(re.search(r'^\s*objectformat\s*=\s*sha256\s*$', text, re.I | re.M))

    def _load_packed_refs(self) -> dict[str, str]:
        if self._packed_refs is None:
            refs: dict[str, str] = {}
            packed = self.common_dir / 'packed-refs'
            if packed.is_file() and packed.stat().st_size <= INDEX_BYTES:
                last_ref: str | None = None
                for line in packed.read_text(encoding='utf-8', errors='replace').splitlines():
                    line = line.strip()
                    if not line or line.startswith('#'):
                        continue
                    if line.startswith('^') and last_ref:
                        peeled = line[1:].strip()
                        if re.fullmatch(rf'[0-9a-f]{{{self.oid_hex_len}}}', peeled):
                            refs[last_ref + '^{}'] = peeled
                        continue
                    parts = line.split(' ', 1)
                    if len(parts) == 2 and re.fullmatch(rf'[0-9a-f]{{{self.oid_hex_len}}}', parts[0]):
                        refs[parts[1]] = parts[0]
                        last_ref = parts[1]
            self._packed_refs = refs
        return self._packed_refs

    def _load_pack_indexes(self) -> list[tuple[Path, Path, bytes]]:
        if self._pack_indexes is None:
            loaded: list[tuple[Path, Path, bytes]] = []
            pack_dir = self.common_dir / 'objects' / 'pack'
            if pack_dir.is_dir():
                for idx_path in sorted(pack_dir.glob('*.idx')):
                    pack_path = idx_path.with_suffix('.pack')
                    if not idx_path.is_file() or not pack_path.is_file():
                        continue
                    if idx_path.stat().st_size > 16 * 1024**2:
                        continue
                    data = idx_path.read_bytes()
                    if len(data) >= 1032 and data[:8] == b'\xfftOc\x00\x00\x00\x02':
                        loaded.append((idx_path, pack_path, data))
            self._pack_indexes = loaded
        return self._pack_indexes

    def _read_pack_entry(self, pack_fd: int, pack_path: Path, offset: int, maximum: int, depth: int = 0) -> tuple[str, bytes]:
        if depth > 64:
            raise ForgeError('Git delta chain exceeds depth budget', code='inspection_incomplete')
        header = os.pread(pack_fd, 64, offset)
        if not header:
            raise ForgeError('Truncated Git pack entry', code='inspection_incomplete')
        pos = 0
        byte = header[pos]
        pos += 1
        obj_type = (byte >> 4) & 0x07
        size = byte & 0x0F
        shift = 4
        while byte & 0x80:
            byte = header[pos]
            pos += 1
            size |= (byte & 0x7F) << shift
            shift += 7
        base_offset: int | None = None
        base_oid: str | None = None
        if obj_type == 6:
            byte = header[pos]
            pos += 1
            neg = byte & 0x7F
            while byte & 0x80:
                byte = header[pos]
                pos += 1
                neg = ((neg + 1) << 7) | (byte & 0x7F)
            base_offset = offset - neg
        elif obj_type == 7:
            if pos + self.oid_bytes > len(header):
                extra = os.pread(pack_fd, self.oid_bytes, offset + pos)
                base_oid = extra.hex()
            else:
                base_oid = header[pos:pos + self.oid_bytes].hex()
            pos += self.oid_bytes
        elif obj_type not in _PACK_TYPES:
            raise ForgeError('Unsupported Git pack object type', code='inspection_incomplete')

        if obj_type in _PACK_TYPES and size > maximum:
            raise ForgeError('Git evidence exceeds its byte limit; narrow the review scope', code='resource_limit')

        decomp = zlib.decompressobj()
        out = bytearray()
        cur = offset + pos
        limit = max(maximum, size if obj_type in (6, 7) and size <= 4 * maximum else maximum)
        while not decomp.eof:
            chunk = os.pread(pack_fd, 65536, cur)
            if not chunk:
                raise ForgeError('Unexpected EOF in Git pack stream', code='inspection_incomplete')
            cur += len(chunk) - len(decomp.unconsumed_tail)
            piece = decomp.decompress(chunk, limit - len(out) + 1)
            out.extend(piece)
            if len(out) > limit:
                raise ForgeError('Git evidence exceeds its byte limit; narrow the review scope', code='resource_limit')
            if decomp.unconsumed_tail:
                raise ForgeError('Git evidence exceeds its byte limit; narrow the review scope', code='resource_limit')
        payload = bytes(out)
        if obj_type in _PACK_TYPES:
            if len(payload) != size:
                raise ForgeError('Corrupt Git pack object length', code='inspection_incomplete')
            return _PACK_TYPES[obj_type], payload
        if base_offset is not None:
            base_kind, base_bytes = self._read_pack_entry(pack_fd, pack_path, base_offset, maximum, depth + 1)
        else:
            assert base_oid is not None
            base_kind, base_bytes = self.read_object(base_oid, maximum=maximum)
        return base_kind, _apply_git_delta(base_bytes, payload, maximum)

    def read_object(self, oid: str, *, maximum: int = INDEX_BYTES) -> tuple[str, bytes]:
        if not re.fullmatch(rf'[0-9a-f]{{{self.oid_hex_len}}}', oid):
            raise ForgeError('Invalid Git object identity', code='invalid_request')
        loose = self.common_dir / 'objects' / oid[:2] / oid[2:]
        if loose.is_file():
            decomp = zlib.decompressobj()
            out = bytearray()
            cap = maximum + 128
            with loose.open('rb') as stream:
                while not decomp.eof:
                    chunk = stream.read(65536)
                    if not chunk:
                        break
                    out.extend(decomp.decompress(chunk, cap - len(out) + 1))
                    if len(out) > cap or decomp.unconsumed_tail:
                        raise ForgeError('Git evidence exceeds its byte limit; narrow the review scope', code='resource_limit')
            header, sep, body = bytes(out).partition(b'\0')
            if not sep:
                raise ForgeError('Corrupt Git loose object', code='inspection_incomplete')
            kind_b, _, size_b = header.partition(b' ')
            if int(size_b) != len(body):
                raise ForgeError('Corrupt Git loose object size', code='inspection_incomplete')
            if len(body) > maximum:
                raise ForgeError('Git evidence exceeds its byte limit; narrow the review scope', code='resource_limit')
            return kind_b.decode('ascii'), body

        target = bytes.fromhex(oid)
        first = target[0]
        for _, pack_path, idx in self._load_pack_indexes():
            lo = 0 if first == 0 else struct.unpack('>I', idx[8 + (first - 1) * 4:8 + first * 4])[0]
            hi = struct.unpack('>I', idx[8 + first * 4:8 + (first + 1) * 4])[0]
            total = struct.unpack('>I', idx[8 + 255 * 4:8 + 256 * 4])[0]
            found_index: int | None = None
            while lo < hi:
                mid = (lo + hi) // 2
                pos = 1032 + mid * self.oid_bytes
                entry = idx[pos:pos + self.oid_bytes]
                if entry == target:
                    found_index = mid
                    break
                if entry < target:
                    lo = mid + 1
                else:
                    hi = mid
            if found_index is None:
                continue
            off_table = 1032 + total * (self.oid_bytes + 4)
            off32 = struct.unpack('>I', idx[off_table + found_index * 4:off_table + (found_index + 1) * 4])[0]
            if off32 & 0x80000000:
                off64_table = off_table + total * 4 + (off32 & 0x7FFFFFFF) * 8
                pack_offset = struct.unpack('>Q', idx[off64_table:off64_table + 8])[0]
            else:
                pack_offset = off32
            pack_fd = os.open(pack_path, os.O_RDONLY)
            try:
                return self._read_pack_entry(pack_fd, pack_path, pack_offset, maximum)
            finally:
                os.close(pack_fd)
        raise ForgeError('Git could not read the selected review basis', code='inspection_incomplete')

    def _resolve_ref_or_prefix(self, name: str) -> str | None:
        for depth in range(8):
            candidates = (
                [self.git_dir / name]
                if name == 'HEAD'
                else [
                    self.git_dir / name,
                    self.common_dir / name,
                    self.common_dir / 'refs' / name,
                    self.common_dir / 'refs' / 'heads' / name,
                    self.common_dir / 'refs' / 'tags' / name,
                    self.common_dir / 'refs' / 'remotes' / name,
                ]
            )
            sym_target: str | None = None
            for ref_file in candidates:
                if ref_file.is_file() and not ref_file.is_symlink():
                    val = ref_file.read_text(encoding='utf-8').strip()
                    if val.startswith('ref:'):
                        sym_target = val.split(':', 1)[1].strip()
                        break
                    if re.fullmatch(rf'[0-9a-f]{{{self.oid_hex_len}}}', val):
                        return val
            if sym_target is not None:
                name = sym_target
                continue
            packed = self._load_packed_refs()
            for key in (name, f'refs/{name}', f'refs/heads/{name}', f'refs/tags/{name}', f'refs/remotes/{name}'):
                if key in packed:
                    return packed[key]
            break

        lower = name.lower()
        if re.fullmatch(rf'[0-9a-f]{{{self.oid_hex_len}}}', lower):
            return lower
        if re.fullmatch(r'[0-9a-f]{4,63}', lower) and len(lower) < self.oid_hex_len:
            matches: set[str] = set()
            sub = self.common_dir / 'objects' / lower[:2]
            if sub.is_dir():
                prefix_rest = lower[2:]
                for child in sub.iterdir():
                    if child.name.startswith(prefix_rest):
                        matches.add(lower[:2] + child.name)
            first = int(lower[:2], 16)
            for _, _, idx in self._load_pack_indexes():
                lo = 0 if first == 0 else struct.unpack('>I', idx[8 + (first - 1) * 4:8 + first * 4])[0]
                hi = struct.unpack('>I', idx[8 + first * 4:8 + (first + 1) * 4])[0]
                for i in range(lo, hi):
                    pos = 1032 + i * self.oid_bytes
                    cand = idx[pos:pos + self.oid_bytes].hex()
                    if cand.startswith(lower):
                        matches.add(cand)
            if len(matches) == 1:
                return next(iter(matches))
        return None

    def _peel_commit(self, oid: str) -> tuple[str, bytes]:
        for _ in range(8):
            kind, body = self.read_object(oid, maximum=65536)
            if kind == 'commit':
                return oid, body
            if kind == 'tag':
                target: str | None = None
                for line in body.decode('utf-8', errors='replace').splitlines():
                    if not line:
                        break
                    if line.startswith('object '):
                        target = line[7:].strip()
                        break
                if target:
                    oid = target
                    continue
            break
        raise ForgeError(
            'Cannot resolve the Git review base; select a valid commit or an explicit scope',
            code='invalid_request',
        )

    def resolve_commit(self, spec: str) -> str:
        if (
            not isinstance(spec, str)
            or not spec
            or len(spec) > 256
            or spec.startswith('-')
            or any(c.isspace() or ord(c) < 32 for c in spec)
        ):
            raise ForgeError('Invalid Git review base', code='invalid_request')
        expr = spec
        for suffix in ('^{commit}', '^{}'):
            if expr.endswith(suffix):
                expr = expr[:-len(suffix)]
                break
        ops: list[tuple[str, int]] = []
        while True:
            m = re.search(r'([~^])(\d*)$', expr)
            if not m:
                break
            op = m.group(1)
            num_str = m.group(2)
            count = int(num_str) if num_str else 1
            ops.append((op, count))
            expr = expr[:m.start()]
        if not expr:
            raise ForgeError('Invalid Git review base', code='invalid_request')
        oid = self._resolve_ref_or_prefix(expr)
        if oid is None:
            raise ForgeError(
                'Cannot resolve the Git review base; select a valid commit or an explicit scope',
                code='invalid_request',
            )
        try:
            commit_oid, commit_body = self._peel_commit(oid)
            for op, count in reversed(ops):
                if op == '~':
                    for _ in range(count):
                        parents = self._commit_parents(commit_body)
                        if not parents:
                            raise ForgeError('Invalid Git review base', code='invalid_request')
                        commit_oid, commit_body = self._peel_commit(parents[0])
                elif op == '^':
                    if count == 0:
                        continue
                    parents = self._commit_parents(commit_body)
                    if count > len(parents):
                        raise ForgeError('Invalid Git review base', code='invalid_request')
                    commit_oid, commit_body = self._peel_commit(parents[count - 1])
            return commit_oid
        except ForgeError as exc:
            if exc.code == 'resource_limit':
                raise
            raise ForgeError(
                'Cannot resolve the Git review base; select a valid commit or an explicit scope',
                code='invalid_request',
            ) from exc

    @staticmethod
    def _commit_parents(commit_body: bytes) -> list[str]:
        parents: list[str] = []
        for line in commit_body.decode('utf-8', errors='replace').splitlines():
            if not line:
                break
            if line.startswith('parent '):
                parents.append(line[7:].strip())
        return parents

    def _commit_tree(self, commit_oid: str) -> str:
        kind, body = self.read_object(commit_oid, maximum=65536)
        if kind != 'commit':
            raise ForgeError('Git review base is not a commit', code='invalid_request')
        for line in body.decode('utf-8', errors='replace').splitlines():
            if not line:
                break
            if line.startswith('tree '):
                return line[5:].strip()
        raise ForgeError('Corrupt Git commit tree', code='inspection_incomplete')

    def iter_tree(self, tree_oid: str) -> list[tuple[bytes, str, str]]:
        kind, data = self.read_object(tree_oid, maximum=INDEX_BYTES)
        if kind != 'tree':
            raise ForgeError('Corrupt Git tree object', code='inspection_incomplete')
        entries: list[tuple[bytes, str, str]] = []
        pos = 0
        n = len(data)
        while pos < n:
            space = data.index(b' ', pos)
            mode = data[pos:space]
            nul = data.index(b'\0', space + 1)
            name = data[space + 1:nul].decode('utf-8')
            raw_oid = data[nul + 1:nul + 1 + self.oid_bytes]
            if len(raw_oid) != self.oid_bytes:
                raise ForgeError('Truncated Git tree entry', code='inspection_incomplete')
            entries.append((mode, name, raw_oid.hex()))
            pos = nul + 1 + self.oid_bytes
        return entries

    def project_tree_oid(self, commit_oid: str) -> str | None:
        tree_oid = self._commit_tree(commit_oid)
        if not self.prefix:
            return tree_oid
        for segment in self.prefix.split('/'):
            matched = next(
                (oid for mode, name, oid in self.iter_tree(tree_oid) if name == segment and mode == b'40000'),
                None,
            )
            if matched is None:
                return None
            tree_oid = matched
        return tree_oid

    def read_blob(self, oid: str, *, maximum: int = FILE_BYTES) -> bytes:
        kind, body = self.read_object(oid, maximum=maximum)
        if kind != 'blob':
            raise ForgeError('Expected Git blob object', code='inspection_incomplete')
        return body

    def read_index_paths(self) -> set[str]:
        index_file = self.git_dir / 'index'
        if not index_file.is_file() or index_file.is_symlink():
            return set()
        if index_file.stat().st_size > 16 * 1024**2:
            raise ForgeError('Git index exceeds budget', code='resource_limit')
        data = index_file.read_bytes()
        if len(data) < 12 or data[:4] != b'DIRC':
            return set()
        version, count = struct.unpack('>II', data[4:12])
        if count > 65536 or version not in (2, 3, 4):
            return set()
        pos = 12
        prev_name = b''
        paths: set[str] = set()
        for _ in range(count):
            if pos + 62 > len(data):
                break
            flags = struct.unpack('>H', data[pos + 60:pos + 62])[0]
            extended = version >= 3 and bool(flags & 0x4000)
            hdr = 64 if extended else 62
            if version == 4:
                p = pos + hdr
                strip_len = 0
                byte = data[p]
                p += 1
                strip_len = byte & 0x7F
                while byte & 0x80:
                    byte = data[p]
                    p += 1
                    strip_len = ((strip_len + 1) << 7) | (byte & 0x7F)
                nul = data.index(b'\0', p)
                suffix = data[p:nul]
                raw_name = prev_name[:len(prev_name) - strip_len] + suffix
                prev_name = raw_name
                pos = nul + 1
            else:
                nul = data.index(b'\0', pos + hdr)
                raw_name = data[pos + hdr:nul]
                entry_len = ((hdr + len(raw_name) + 8) // 8) * 8
                pos += entry_len
            rel = raw_name.decode('utf-8', errors='replace')
            if self.prefix:
                if rel.startswith(self.prefix + '/'):
                    paths.add(rel[len(self.prefix) + 1:])
            else:
                paths.add(rel)
        return paths


def _require_repo(root: Path) -> _GitRepo:
    repo = _GitRepo.discover(root)
    if repo is None:
        raise ForgeError(
            'Cannot resolve the Git review base; select a valid commit or an explicit scope',
            code='invalid_request',
        )
    return repo


def _revision(root: Path, base: str) -> str:
    if not isinstance(base, str) or not base or len(base) > 256:
        raise ForgeError('Invalid Git review base', code='invalid_request')
    return _require_repo(root).resolve_commit(base)


def _walk_tree_blobs(
    repo: _GitRepo,
    tree_oid: str,
    prefix: str,
    *,
    excluded,
    text_only: bool = True,
) -> dict[str, str]:
    blobs: dict[str, str] = {}
    queue: deque[tuple[str, str]] = deque([(prefix, tree_oid)])
    visited = 0
    while queue:
        cur_prefix, cur_oid = queue.popleft()
        for mode, name, entry_oid in repo.iter_tree(cur_oid):
            visited += 1
            if visited > 8192:
                raise ForgeError('Git project inventory exceeds the review budget', code='resource_limit')
            rel = f'{cur_prefix}/{name}' if cur_prefix else name
            if text_only and not _permitted(rel, excluded):
                continue
            if mode == b'40000':
                queue.append((rel, entry_oid))
            elif mode in (b'100644', b'100755'):
                if not text_only or Path(rel).suffix.lower() in TEXT_SUFFIXES:
                    blobs[rel] = entry_oid
    return blobs


def _lookup_tree_entry(repo: _GitRepo, root_tree_oid: str, rel_path: str) -> tuple[bytes, str] | None:
    parts = [p for p in rel_path.split('/') if p]
    if not parts:
        return None
    cur_oid = root_tree_oid
    for idx, part in enumerate(parts):
        found = next(((mode, oid) for mode, name, oid in repo.iter_tree(cur_oid) if name == part), None)
        if found is None:
            return None
        mode, oid = found
        if idx < len(parts) - 1:
            if mode != b'40000':
                return None
            cur_oid = oid
        else:
            return mode, oid
    return None


def _baseline(root: Path, base: str, excluded, selected) -> dict[str, str]:
    """Read blob identities only. Tree entries are relative to the selected project."""
    repo = _require_repo(root)
    tree_oid = repo.project_tree_oid(base)
    if tree_oid is None:
        return {}
    if not selected:
        top = [name for _, name, _ in repo.iter_tree(tree_oid) if _permitted(name, excluded)]
        if not top:
            return {}
        if len(top) > 256:
            raise ForgeError('Git project inventory exceeds the review budget', code='resource_limit')
        return _walk_tree_blobs(repo, tree_oid, '', excluded=excluded, text_only=True)

    selected_list = list(dict.fromkeys(selected))
    if len(selected_list) > 256:
        raise ForgeError('Git project inventory exceeds the review budget', code='resource_limit')
    blobs: dict[str, str] = {}
    for target in selected_list:
        hit = _lookup_tree_entry(repo, tree_oid, target)
        if hit is None:
            continue
        mode, oid = hit
        if mode == b'40000':
            blobs.update(_walk_tree_blobs(repo, oid, target, excluded=excluded, text_only=True))
        elif mode in (b'100644', b'100755') and Path(target).suffix.lower() in TEXT_SUFFIXES and _permitted(target, excluded):
            blobs[target] = oid
    return blobs


def _working_files(root: Path, repo: _GitRepo, excluded, *, check_suffix: bool = True) -> set[str]:
    tracked = repo.read_index_paths()
    ignore = _GitIgnore()
    ignore.add_file(repo.common_dir / 'info' / 'exclude', '')
    ancestors: list[Path] = []
    cur = root
    while True:
        ancestors.append(cur)
        if cur == repo.worktree or cur.parent == cur:
            break
        cur = cur.parent
    for anc in reversed(ancestors):
        base_rel = '' if anc == repo.worktree else anc.relative_to(repo.worktree).as_posix()
        ignore.add_file(anc / '.gitignore', base_rel)

    omit_set = BULK_ROOTS | SKIP_DIRS | set(excluded)
    discovered: set[str] = {
        p for p in tracked
        if (not check_suffix or Path(p).suffix.lower() in TEXT_SUFFIXES) and _permitted(p, excluded)
    }
    stack: list[tuple[Path, str]] = [(root, '')]
    visited = 0
    while stack:
        folder, rel_dir = stack.pop()
        if rel_dir:
            wt_dir = f'{repo.prefix}/{rel_dir}' if repo.prefix else rel_dir
            ignore.add_file(folder / '.gitignore', wt_dir)
        try:
            entries = sorted(os.scandir(folder), key=lambda e: e.name)
        except OSError:
            continue
        for entry in entries:
            visited += 1
            if visited > 16384:
                raise ForgeError('Git source inventory exceeds the review budget', code='resource_limit')
            if entry.name.startswith('.') or entry.name in SKIP_DIRS:
                continue
            rel = f'{rel_dir}/{entry.name}' if rel_dir else entry.name
            if any(rel == item or rel.startswith(item + '/') for item in omit_set):
                continue
            wt_rel = f'{repo.prefix}/{rel}' if repo.prefix else rel
            is_symlink = entry.is_symlink()
            is_dir = not is_symlink and entry.is_dir(follow_symlinks=False)
            if rel not in tracked and ignore.is_ignored(wt_rel, is_dir=is_dir):
                continue
            if is_dir:
                stack.append((folder / entry.name, rel))
            else:
                if (not check_suffix or Path(rel).suffix.lower() in TEXT_SUFFIXES) and _permitted(rel, excluded):
                    discovered.add(rel)
    return discovered


def _git_blob_oid(raw: bytes, oid_hex_len: int) -> str:
    algo = 'sha1' if oid_hex_len == 40 else 'sha256'
    hasher = hashlib.new(algo)
    hasher.update(f'blob {len(raw)}\0'.encode())
    hasher.update(raw)
    return hasher.hexdigest()


def _changed_files(root: Path, base: str, excluded) -> tuple[list[str], dict[str, str]]:
    """Compare visible working bytes with Git blobs without clean/smudge filters or subprocesses."""
    repo = _require_repo(root)
    prior = _baseline(root, base, excluded, ())
    names = set(prior) | _working_files(root, repo, excluded)
    if len(names) > 2048:
        raise ForgeError('Git source inventory exceeds the review budget', code='resource_limit')
    changed: list[str] = []
    remaining = SCAN_BYTES
    for name in sorted(names):
        oid = prior.get(name)
        try:
            path = _check_path(root, name, excluded)
        except ForgeError:
            if any(part.is_symlink() for part in ((root / name), *(root / name).parents)):
                if oid:
                    raise ForgeError(
                        'Tracked file now resolves through a symlink: ' + name,
                        code='inspection_incomplete',
                    )
                continue
            raise
        if oid is None or not path.exists():
            if oid or path.exists():
                changed.append(name)
            continue
        raw = _read_bounded(path, min(remaining, 2 * 1024**2))
        remaining -= len(raw)
        if _git_blob_oid(raw, repo.oid_hex_len) != oid:
            changed.append(name)
    return changed, prior


def _changed_dependency_controls(root: Path, revision: str) -> set[str]:
    """Detect changes to ``pyproject.toml`` or ``packages/`` against ``revision`` without subprocesses."""
    repo = _require_repo(root)
    tree_oid = repo.project_tree_oid(revision)
    prior: dict[str, str] = {}
    if tree_oid is not None:
        for ctrl in ('pyproject.toml', 'packages'):
            hit = _lookup_tree_entry(repo, tree_oid, ctrl)
            if hit is None:
                continue
            mode, oid = hit
            if mode == b'40000':
                prior.update(_walk_tree_blobs(repo, oid, ctrl, excluded=(), text_only=False))
            elif mode in (b'100644', b'100755'):
                prior[ctrl] = oid

    current_names: set[str] = set()
    toml = root / 'pyproject.toml'
    if toml.exists() or toml.is_symlink():
        current_names.add('pyproject.toml')
    pkg_dir = root / 'packages'
    if pkg_dir.is_dir() and not pkg_dir.is_symlink():
        stack = [pkg_dir]
        seen = 0
        while stack:
            cur = stack.pop()
            for entry in os.scandir(cur):
                seen += 1
                if seen > 4096:
                    raise ForgeError('Dependency control scan exceeds budget', code='resource_limit')
                if entry.name == '__pycache__' or entry.name.startswith('.'):
                    continue
                if entry.is_dir(follow_symlinks=False):
                    stack.append(cur / entry.name)
                else:
                    current_names.add((cur / entry.name).relative_to(root).as_posix())

    changed: set[str] = set()
    for name in sorted(prior.keys() | current_names):
        oid = prior.get(name)
        target = root / name
        if oid is None or not target.is_file() or target.is_symlink():
            changed.add(name)
            continue
        raw = _read_bounded(target, 2 * 1024**2)
        if _git_blob_oid(raw, repo.oid_hex_len) != oid:
            changed.add(name)
    return changed


# ---------------------------------------------------------------------------
# AST dependency graph & candidate capture
# ---------------------------------------------------------------------------

def _validate_entry_syntax(entry) -> bool:
    if type(entry) is not str or entry.count(':') != 1:
        return False
    file_part, symbol = entry.split(':')
    if not file_part.endswith('.py') or file_part.startswith('/') or '..' in Path(file_part).parts:
        return False
    if not symbol.isidentifier() or symbol.startswith('_'):
        return False
    parts = file_part[:-3].split('/')
    return bool(parts) and all(part.isidentifier() for part in parts)


def _validate_params_syntax(params) -> bool:
    if type(params) is not str or not params or params.startswith('/') or '\\' in params:
        return False
    p = Path(params)
    return p.suffix == '.json' and not any(part.startswith('.') or part == '..' for part in p.parts)


def _local_workflow_bindings(document, entries):
    if not isinstance(document, dict) or not isinstance(document.get('nodes'), list):
        return
    for node in document['nodes'][:MAX_WORKFLOW_NODES]:
        if not isinstance(node, dict) or node.get('project', 'self') != 'self':
            continue
        entry, params = node.get('entry'), node.get('params')
        if not _validate_entry_syntax(entry):
            continue
        if params is None and len(entries.get(entry, ())) == 1:
            params = entries[entry][0]
        yield entry, params if _validate_params_syntax(params) else None


class _ProjectEvidence:
    def __init__(self, root: Path, excluded, deleted: set[str], dependency_packages=()):
        self.deleted = deleted
        self.root = root
        self.excluded = excluded
        self.text: dict[str, str] = {}
        self.edges: dict[str, list[str]] = {}
        self.gaps: dict[str, list[str]] = {}
        self.dependency_packages = dependency_packages
        self.dependency_imports: dict[str, set[str]] = {}
        self.scanned = 0
        self.lookups = 0

    def read(self, name: str) -> str:
        if name not in self.text:
            if len(self.text) >= 256:
                raise ForgeError('Source exploration exceeds its file limit', code='resource_limit')
            raw = _read_bounded(
                _check_path(self.root, name, self.excluded),
                min(FILE_BYTES, SCAN_BYTES - self.scanned),
            )
            self.scanned += len(raw)
            self.text[name] = raw.decode('utf-8')
        return self.text[name]

    def _note(self, file: str, detail: str) -> None:
        messages = self.gaps.setdefault(file, [])
        if len(messages) < 16 and detail not in messages:
            messages.append(detail)

    def _lookup(self, name: str) -> Path | None:
        self.lookups += 1
        if self.lookups > 8192:
            raise ForgeError('Source lookup exceeds the review budget', code='resource_limit')
        if not _permitted(name, self.excluded):
            return None
        try:
            return _relative_path(self.root, name)
        except ForgeError:
            return None

    def _import(self, file: str, line: int, parts: list[str], names: list[str], *, relative: bool) -> set[str]:
        if self.root.name in parts:
            end = parts.index(self.root.name) + 1
            if self.root.parts[-end:] == tuple(parts[:end]):
                relative = True
                parts = list(parts[end:])
        if not parts:
            return set()
        first = parts[0]
        if not relative and first in self.dependency_packages:
            self.dependency_imports.setdefault(file, set()).add(first)
            return set()
        path = '/'.join(parts)
        module_file = path + '.py'
        package_file = path + '/__init__.py'
        local = relative or first in ROLE_DIRS
        if not local:
            local = any(
                candidate is not None and candidate.exists()
                for candidate in (self._lookup(first), self._lookup(first + '.py'))
            )
        if not local:
            return set()
        found: set[str] = set()
        module = self._lookup(module_file)
        if module is not None and (module.is_file() or module_file in self.deleted):
            return found | {module_file}
        folder = self._lookup(path)
        init = self._lookup(package_file)
        if folder is None or not folder.is_dir():
            self._note(file, f'{file}:{line} referenced local module unavailable: {path}')
            return found
        if init is None:
            self._note(file, f'{file}:{line} local package initializer is outside the review scope: {package_file}')
        package_init = init is not None and init.is_file()
        if package_init:
            found.add(package_file)
        for name in names:
            if name == '*':
                continue
            child = path + '/' + name
            implementations = (child + '.py', child + '/__init__.py')
            matched = False
            inaccessible = False
            for implementation in implementations:
                candidate = self._lookup(implementation)
                if candidate is None:
                    inaccessible = True
                elif candidate.is_file() or implementation in self.deleted:
                    found.add(implementation)
                    matched = True
            namespace = self._lookup(child)
            if not matched and (inaccessible or not package_init) and (namespace is None or not namespace.is_dir()):
                self._note(file, f'{file}:{line} referenced local package member unavailable: {child}')
        return found

    def dependencies(self, name: str):
        if name in self.edges:
            return self.edges[name]
        found: set[str] = set()
        path = Path(name)
        if name in self.deleted or path.suffix != '.py':
            return ()
        source = self.read(name)
        try:
            tree = ast.parse(source, name)
        except (SyntaxError, RecursionError, ValueError):
            self._note(name, 'Unable to parse imports in ' + name)
            self.edges[name] = []
            return ()
        for directory in path.parents:
            init = (directory / '__init__.py').as_posix()
            candidate = self._lookup(init)
            if candidate is not None and candidate.is_file():
                found.add(init)
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    found.update(self._import(name, node.lineno, alias.name.split('.'), [], relative=False))
            elif isinstance(node, ast.ImportFrom):
                parents = list(path.parent.parts)
                if node.level > len(parents) + 1:
                    self._note(name, f'{name}:{node.lineno} relative import extends outside the project')
                    continue
                package = parents[:len(parents) + 1 - node.level] if node.level else []
                prefix = package + (node.module.split('.') if node.module else [])
                names = [item.name for item in node.names]
                if prefix:
                    found.update(self._import(name, node.lineno, prefix, names, relative=bool(node.level)))
                else:
                    for member in names:
                        if member != '*':
                            found.update(self._import(name, node.lineno, [member], [], relative=True))
            elif (
                isinstance(node, ast.Constant)
                and isinstance(node.value, str)
                and len(node.value) < 256
                and node.value.isprintable()
            ):
                value = node.value
                if Path(value).suffix.lower() not in {'.yaml', '.yml', '.json'} or value.split('/') != list(Path(value).parts):
                    continue
                candidates = {value}
                if '/' not in value:
                    candidates.update((str(path.parent / value), 'prompts/' + value))
                for possible in candidates:
                    candidate = self._lookup(possible)
                    if candidate is not None and candidate.is_file():
                        found.add(possible)
        self.edges[name] = sorted(found - {name})
        return self.edges[name]

    def closure(self, names) -> set[str]:
        seen: set[str] = set()
        queue = deque(names)
        while queue:
            name = queue.popleft()
            if name not in seen:
                seen.add(name)
                queue.extend(self.dependencies(name))
        return seen


def _local_bindings(source, entries):
    if source is None:
        return []
    try:
        raw_doc = json.loads(source) if isinstance(source, (str, bytes)) else None
        bindings = set(_local_workflow_bindings(raw_doc, entries))
    except (ValueError, RecursionError):
        return []
    return sorted(bindings, key=lambda pair: (pair[0], pair[1] or ''))


def evidence_file_size(item: dict) -> int:
    sources = sum(len(item[side].encode()) for side in ('before', 'after') if item.get(side) is not None)
    return sources + (len(canonical(item['workspace_registration'])) if 'workspace_registration' in item else 0)


def capture_evidence(
    root,
    *,
    entry=None,
    params=None,
    paths=(),
    base=None,
    evidence=(),
    exclude=(),
    prior_sources=None,
    allowed_roots=None,
    denied_paths=(),
    include_readme: bool = False,
):
    """Capture actual candidate bytes, their preimages, dependencies, and explicitly attached evidence."""
    root = _no_symlinks(Path(root).absolute())
    if '..' in root.parts or not root.is_dir() or (entry and paths) or (params and not entry):
        raise ForgeError('Select a project directory and one valid review scope', code='invalid_request')
    if len(paths) + len(evidence) > MAX_FILES or len(exclude) > 256:
        raise ForgeError('Review path list exceeds its limit', code='resource_limit')

    dep_info = inspect_dependencies(
        root,
        allowed_roots=allowed_roots,
        denied_paths=denied_paths,
        check_imports=False,
        check_environment=False,
        allow_partial=True,
    )
    dep_declared = bool(dep_info['declared'] and dep_info['config'] is not None)
    dep_config = dep_info['config'] or {}
    declared_packages = set(dep_config.get('packages', ()))
    excluded = tuple(exclude)

    def is_package_source_path(name: str) -> bool:
        return bool(dep_declared and Path(name).parts[:1] == ('packages',))

    if dep_declared:
        excluded = (*excluded, 'packages')
    for name in (*paths, *evidence):
        if is_package_source_path(name):
            _relative_path(root, name)
        else:
            _check_path(root, name, excluded)

    if prior_sources is not None:
        if not paths or base or not isinstance(prior_sources, dict) or set(prior_sources) != set(paths):
            raise ForgeError(
                'Observed changes require a before/after basis for every selected path',
                code='invalid_request',
            )
        total = 0
        for name, row in prior_sources.items():
            if not isinstance(row, dict) or set(row) != {'before', 'after_sha256'}:
                raise ForgeError('Invalid observed source basis', code='invalid_request')
            before, after_sha = row['before'], row['after_sha256']
            if before is not None and not is_package_source_path(name):
                if not isinstance(before, str) or len(before.encode()) > FILE_BYTES:
                    raise ForgeError('Observed source preimage exceeds budget', code='resource_limit')
                total += len(before.encode())
            if after_sha is not None and (not isinstance(after_sha, str) or not re.fullmatch('[0-9a-f]{64}', after_sha)):
                raise ForgeError('Invalid observed source identity', code='invalid_request')
        if total > TOTAL_BYTES:
            raise ForgeError('Observed source basis exceeds total review budget', code='resource_limit')

    filename = None
    symbol = None
    if entry:
        target, symbol = validate_entry(root, entry)
        filename = target.relative_to(root).as_posix()
        _check_path(root, filename, excluded)
    if params:
        validate_parameter_path(root, params)
        _check_path(root, params, excluded)

    mode = 'entry' if entry else 'paths' if paths else 'changes'
    revision = _revision(root, base or 'HEAD') if base is not None or mode == 'changes' else None
    if prior_sources is not None:
        mode = 'observed_changes'
    if not revision and mode == 'paths' and any(not (root / name).exists() for name in paths):
        revision = _revision(root, 'HEAD')

    explicit = [filename] if entry else list(dict.fromkeys(paths))
    changed_controls = {
        name for name in explicit if is_package_source_path(name) or (dep_declared and name == 'pyproject.toml')
    }
    if mode == 'changes':
        assert revision is not None
        targets, history = _changed_files(root, revision, excluded)
        if dep_declared:
            changed_controls.update(_changed_dependency_controls(root, revision))
            if 'pyproject.toml' in changed_controls and 'pyproject.toml' not in targets and (root / 'pyproject.toml').is_file():
                targets.append('pyproject.toml')
        if not targets and not changed_controls:
            raise ForgeError('No source changes; select an entry, path or another base', code='invalid_request')
    else:
        targets = [name for name in explicit if name is not None and not is_package_source_path(name)]
        history = _baseline(root, revision, excluded, targets) if revision else {}

    repo = _require_repo(root) if revision else None
    view = discover_project_sources(root, exclude=excluded, role_names=('workflows',))
    entries = view['entries']
    control = view['control'] or {}
    declared_entries = control.get('entries', {})
    known_before = history.keys() | (prior_sources or {}).keys()
    deleted = {name for name in targets if name in known_before and not (root / name).exists()}
    project = _ProjectEvidence(root, excluded, deleted, declared_packages)
    affected_packages = {
        Path(name).parts[1]
        for name in changed_controls
        if len(Path(name).parts) > 1 and Path(name).parts[0] == 'packages'
    }
    all_dependencies_changed = 'pyproject.toml' in changed_controls
    imports_by_entry: dict[str, list[str]] = {}

    def dependency_imports(name: str, file_set) -> set[str]:
        packages = sorted({pkg for file in file_set for pkg in project.dependency_imports.get(file, ())})
        if packages:
            imports_by_entry[name] = packages
        return set(packages)

    related: set[str] = set()
    groups: list[list[str]] = []
    for name in targets:
        if (root / name).exists():
            closure = project.closure([name])
            related.update(closure)
            groups.append(sorted(closure))
        elif name not in known_before:
            raise ForgeError('Review target not found: ' + name, code='invalid_request')

    if entry:
        assert filename is not None and symbol is not None
        try:
            tree = ast.parse(project.read(filename), filename)
        except (SyntaxError, RecursionError, ValueError) as exc:
            raise ForgeError('Cannot parse selected entry: ' + entry, code='inspection_incomplete') from exc
        if not any(isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == symbol for node in tree.body):
            raise ForgeError('Review entry symbol not found: ' + entry, code='invalid_request')
        selected_entries = [entry]
        dependency_imports(entry, related)
        groups = [sorted(related | set(targets) | ({params} if params else set(entries.get(entry, ()))))]
    else:
        selected_entries = []
        for declared, bindings in entries.items():
            flow = declared.partition(':')[0]
            if not (root / flow).is_file() and flow not in deleted:
                continue
            closure = {flow} if flow in deleted else project.closure([flow])
            imports = dependency_imports(declared, closure)
            if (
                closure.intersection(targets)
                or set(bindings).intersection(targets)
                or imports & affected_packages
                or (all_dependencies_changed and (imports or dep_config.get('requirements')))
            ):
                selected_entries.append(declared)
                related.update(closure)
                groups.insert(0, sorted(closure | set(bindings)))

    node_groups: list[list[str]] = []
    workflow_targets = {p for p in targets if p.startswith('workflows/') and p.endswith('.json')}
    consumers = view['roles']['workflows'] if selected_entries or any(p.endswith('.py') for p in deleted) else ()
    for workflow in sorted(set(consumers) | workflow_targets):
        if not _permitted(workflow, excluded):
            continue
        texts: list[str | bytes] = []
        if (root / workflow).is_file():
            if workflow in workflow_targets:
                texts.append(project.read(workflow))
            else:
                raw = _read_bounded(
                    _check_path(root, workflow, excluded),
                    min(MAX_WORKFLOW_BYTES, SCAN_BYTES - project.scanned),
                )
                project.scanned += len(raw)
                texts.append(raw)
        if workflow in workflow_targets:
            old = (prior_sources or {}).get(workflow, {}).get('before')
            if old is None and workflow in history and repo is not None:
                old = repo.read_blob(history[workflow], maximum=FILE_BYTES).decode('utf-8')
            if old is not None and old not in texts:
                texts.append(old)
        bindings: set[tuple[str, str | None]] = set()
        for raw in texts:
            bindings.update(_local_bindings(raw, declared_entries))
        for declared, bound in sorted(bindings, key=lambda pair: (pair[0], pair[1] or '')):
            flow = declared.partition(':')[0]
            if workflow not in workflow_targets and declared not in selected_entries and flow not in deleted:
                continue
            deps: set[str] = set()
            for path in (flow, bound):
                if not path:
                    continue
                if not _permitted(path, excluded):
                    project._note(workflow, f'{workflow}: local node material outside review scope')
                    continue
                candidate = project._lookup(path)
                if candidate is not None and candidate.is_file():
                    deps.update(project.closure([path]))
                elif path in targets and path in known_before:
                    deps.add(path)
                else:
                    project._note(workflow, f'{workflow}: local node material unavailable: {path}')
            if workflow not in workflow_targets and (
                (params and bound != params) or (not entry and not deps.intersection(targets))
            ):
                continue
            deps.add(workflow)
            group = sorted(deps)
            if group not in node_groups:
                node_groups.append(group)
                related.update(deps)

    primary_count = len(selected_entries)
    groups[primary_count:primary_count] = node_groups
    selected_params = {params} if params else {p for key in selected_entries for p in entries.get(key, ())}
    related.update(selected_params)
    for name in targets:
        if name.endswith('.py'):
            test = 'tests/test_' + Path(name).stem + '.py'
            if _permitted(test, excluded) and _relative_path(root, test).is_file():
                related.add(test)

    roles = dict.fromkeys(sorted(related), 'dependency')
    roles.update(dict.fromkeys((name for name in evidence if not is_package_source_path(name)), 'evidence'))
    if dep_declared and (root / 'pyproject.toml').is_file() and _permitted('pyproject.toml', excluded):
        roles.setdefault('pyproject.toml', 'dependency')
    if include_readme and _permitted('README.md', excluded):
        try:
            readme_file = _relative_path(root, 'README.md')
        except ForgeError:
            readme_file = None
        if readme_file is not None and readme_file.is_file() and readme_file.stat().st_size <= FILE_BYTES:
            roles.setdefault('README.md', 'dependency')
    roles.update(dict.fromkeys(targets, 'target'))
    if params:
        roles[params] = 'target'
    if len(roles) > MAX_FILES:
        raise ForgeError('Selected evidence exceeds its file budget; narrow the review scope', code='resource_limit')
    if revision:
        history.update(_baseline(root, revision, excluded, roles))

    files: dict[str, dict] = {}
    remaining = TOTAL_BYTES
    changed: list[str] = []
    for name, role in sorted(roles.items()):
        path = _check_path(root, name, excluded)
        after = project.read(name) if path.exists() else None
        before = None
        if revision and name in history and repo is not None:
            before = repo.read_blob(history[name], maximum=FILE_BYTES).decode('utf-8')
        observed = (prior_sources or {}).get(name)
        if observed is not None:
            current_sha = hashlib.sha256(after.encode()).hexdigest() if after is not None else None
            if current_sha != observed['after_sha256']:
                raise ForgeError('Source changed since the observed edit: ' + name, code='inputs_changed')
            before = observed['before']
        if (revision or observed is not None) and after != before:
            changed.append(name)
        if before == after:
            before = None
        if after is None and before is None:
            raise ForgeError('Selected material is missing: ' + name, code='invalid_request')
        presented_after = redact_declaration_text(after) if (name == 'pyproject.toml' and after is not None) else after
        presented_before = redact_declaration_text(before) if (name == 'pyproject.toml' and before is not None) else before
        item: dict = dict(role=role, after=presented_after, before=presented_before)
        if name.startswith('workflows/') and name.endswith('.json'):
            local = []
            for declared, bound in _local_bindings(after, declared_entries):
                if _permitted(declared.partition(':')[0], excluded):
                    visible = bound is None or _permitted(bound, excluded)
                    local.append(
                        dict(
                            entry=declared,
                            entry_registered=declared in declared_entries,
                            params=bound if visible else None,
                            params_bound=bound in declared_entries.get(declared, ()) if visible else None,
                        )
                    )
            item['workspace_registration'] = dict(
                manifest='workspace.json',
                registered=name in control.get('workflows', ()),
                local_bindings=local,
            )
        remaining -= evidence_file_size(item)
        if remaining < 0:
            raise ForgeError('Evidence exceeds its total byte limit; narrow the review scope', code='resource_limit')
        files[name] = item

    scope = dict(
        mode=mode,
        base=revision,
        entry=entry,
        params=params,
        paths=list(paths),
        entries=selected_entries,
        changed=changed,
        evidence=list(evidence),
    )
    result: dict = dict(
        scope=scope,
        files=files,
        groups=groups,
        required_groups=primary_count + len(node_groups),
        gaps=[detail for name in files for detail in project.gaps.get(name, ())],
    )
    if include_readme:
        result['include_readme'] = True
    if dep_declared:
        pkg_summary = {
            name: {k: row[k] for k in ('source', 'file_count', 'bytes', 'tree_sha256')}
            for name, row in sorted(dep_info['packages'].items())
        }
        for missing_row in dep_info['missing_packages']:
            pkg_summary[missing_row['name']] = dict(source=missing_row['source'], status='missing')
        for invalid_row in dep_info['invalid_packages']:
            pkg_summary[invalid_row['name']] = dict(source=invalid_row['source'], status='invalid')
        result['dependencies'] = dict(
            digest=dep_info['digest'],
            declaration_sha256=dep_config['sha256'],
            requirements=[redact_dependency_urls(spec) for spec in dep_config['requirements']],
            packages=pkg_summary,
            changed=bool(changed_controls),
            entries={name: imports_by_entry[name] for name in selected_entries if name in imports_by_entry},
        )
    result['identity'] = digest(result)
    return result


def verify_evidence(root, captured, *, exclude=(), prior_sources=None, allowed_roots=None, denied_paths=()) -> bool:
    """Recheck the fixed baseline and every selected working file before returning findings."""
    scope = captured['scope']
    try:
        current = capture_evidence(
            root,
            entry=scope['entry'],
            params=scope['params'],
            paths=scope['paths'],
            base=scope['base'],
            evidence=scope['evidence'],
            exclude=exclude,
            prior_sources=prior_sources,
            allowed_roots=allowed_roots,
            denied_paths=denied_paths,
            include_readme=bool(captured.get('include_readme', False)),
        )
    except (OSError, ValueError, RecursionError):
        return False
    return current['identity'] == captured['identity']


def review_units(captured) -> list[dict]:
    """Partition a fixed candidate without dropping a target or splitting its dependency closure."""
    files = captured['files']
    targets = {name for name, item in files.items() if item['role'] == 'target'}
    attachments = {name for name, item in files.items() if item['role'] == 'evidence'}
    grouped = {name for group in captured.get('groups', ()) for name in group}
    attachments.update(files.keys() - grouped - targets)
    units: list[set[str]] = []
    covered: set[str] = set()
    sizes = {name: evidence_file_size(item) for name, item in files.items()}

    def fits(names):
        return len(names) <= UNIT_FILES and sum(sizes[name] for name in names) <= UNIT_BYTES

    def add(names):
        names = set(names) & files.keys() | attachments
        if not fits(names):
            raise ForgeError('A Flow dependency closure exceeds one review unit; narrow or simplify the source: '
                             + ', '.join(sorted(names)[:4]), code='resource_limit')
        units.append(names)
        covered.update(names & targets)

    # Flow groups precede individual target closures. Shared sources remain in
    # every affected Flow; unregistered sources and deleted files remain targets.
    for index, group in enumerate(captured.get('groups', ())):
        names = set(group) & files.keys()
        if index >= captured.get('required_groups', len(captured['scope']['entries'])) and not (names & (targets - covered)):
            continue
        add(names)
    for name in sorted(targets - covered):
        add({name})
    # Pack independent tiny groups while retaining every dependency and an
    # achievable number of cited targets. Large Flow groups stay intact.
    packed: list[set[str]] = []
    for names in units:
        if packed and fits(packed[-1] | names) and len((packed[-1] | names) & targets) <= 12:
            packed[-1].update(names)
        else:
            packed.append(set(names))
    if len(packed) > MAX_UNITS:
        raise ForgeError('Review unit count exceeds the delivery budget', code='resource_limit')
    result = []
    for names in packed:
        unit = dict(scope=captured['scope'], files={name: files[name] for name in sorted(names)},
                    gaps=captured['gaps'], identity=captured['identity'])
        if 'dependencies' in captured:
            unit['dependencies'] = captured['dependencies']
        result.append(unit)
    return result


__all__ = [
    'FILE_BYTES',
    'MAX_FILES',
    'MAX_UNITS',
    'REVIEWABLE_ROOT_FILES',
    'REVIEWABLE_ROOTS',
    'TOTAL_BYTES',
    'UNIT_BYTES',
    'UNIT_FILES',
    'capture_evidence',
    'evidence_file_size',
    'is_reviewable_path',
    'review_units',
    'verify_evidence',
]
