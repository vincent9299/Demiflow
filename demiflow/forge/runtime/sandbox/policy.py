"""Canonical Forge OS sandbox policies shared by terminal `forge develop` and Workbench.

Single source of truth for:
  - host-granted read scope (`authorized_read_roots`, `authorize_external_path`),
  - restricted developer sandbox policy (`build_development_sandbox_spec` / `build_sandbox_spec`), and
  - strictly read-only independent review sandbox policy (`build_review_sandbox_spec`).
"""
from __future__ import annotations

import os
from pathlib import Path
import sys

from demiflow.forge.io import no_symlinks
from demiflow.forge.project_io import SYSTEM_PRIVATE_PATHS
from demiflow.forge.project_workspace import scoped_data_location
from demiflow.forge.runtime.sandbox.sandbox import SandboxSpec
from demiflow.forge.schema import ForgeError

CODE_ROOT = Path(__file__).resolve().parents[4]

PROTECTED_PROJECT_NAMES = (
    '.git', '.forge', '.venv', '.env', '.env.local',
    'AGENTS.md', 'workspace.json', 'PIPELINE_SPEC.md', 'data_tools', 'packages',
)
SENSITIVE_PROJECT_FILES = frozenset({
    'access.token', 'auth.json', 'credentials.json',
    '.netrc', '.npmrc', '.pypirc', '.git-credentials',
})
FORBIDDEN_DIRECT_WRITE_ROOTS = frozenset({('data_tools',), ('packages',), ('.forge',)})
DIRECT_NETWORK_READ_PATHS = (
    '/etc/resolv.conf', '/etc/hosts', '/etc/nsswitch.conf', '/etc/gai.conf',
    '/etc/ssl/certs', '/etc/ssl/cert.pem', '/etc/ssl/openssl.cnf',
    '/etc/ca-certificates', '/usr/share/ca-certificates', '/etc/ld.so.cache',
)
ACCOUNT_PRIVATE_PATHS = (
    '.ssh', '.aws', '.azure', '.kube', '.gnupg', '.config/gcloud', '.docker/config.json',
    '.netrc', '.npmrc', '.pypirc', '.git-credentials',
)
_PRIVATE_PATH_SEGMENTS = frozenset({
    '.ssh', '.config', '.aws', '.azure', '.kube',
    '.git', '.gnupg', '.netrc', '.npmrc', '.pypirc', '.git-credentials',
    '.env', 'access.token', 'auth.json', 'credentials.json',
})
_SYSTEM_DENIED_PATHS = (Path('/proc'), Path('/sys'), Path('/dev'), Path('/run'), *SYSTEM_PRIVATE_PATHS)


def _is_within(path: Path, root: Path) -> bool:
    return path == root or path.is_relative_to(root)


def _has_private_segment(parts) -> bool:
    return any(
        part in _PRIVATE_PATH_SEGMENTS
        or (part.startswith('.env.') and part != '.env.example')
        or (part.startswith('demiflow-') and '-preview-' in part)
        for part in parts
    )


def _canonical_roots(roots) -> tuple[Path, ...]:
    out: list[Path] = []
    for raw in roots or ():
        if raw is None or raw == '':
            continue
        p = Path(raw)
        if not p.is_absolute() or '..' in p.parts:
            continue
        try:
            resolved = p.resolve(strict=False)
        except OSError:
            continue
        if resolved == Path('/'):
            continue
        if resolved not in out:
            out.append(resolved)
    return tuple(out)


def authorize_external_path(
    project_root: str | Path,
    target: str | Path,
    *,
    allowed_roots=None,
    denied_paths=(),
    exempt_paths=(),
) -> Path:
    """Verify caller-granted external source scope (allowing `exempt_paths` such as sandbox `$TMPDIR`)."""
    root = Path(project_root).absolute()
    target_path = Path(target)
    if not target_path.is_absolute() or '..' in target_path.parts or '\x00' in str(target_path):
        raise ForgeError('External dependency path must be a clean absolute path', code='operation_rejected')
    if target_path == Path('/') or target_path == root or root.is_relative_to(target_path) or target_path.is_relative_to(root):
        raise ForgeError('External dependency path must be a specific directory outside the project', code='operation_rejected')
    if any(_is_within(target_path, sys_dir) for sys_dir in _SYSTEM_DENIED_PATHS):
        raise ForgeError('External dependency path enters a private or system directory', code='operation_rejected')

    exempt = _canonical_roots(exempt_paths)
    private = _canonical_roots(denied_paths)

    def _check_candidate(cand: Path, *, resolved_phase: bool) -> None:
        matched_exempt = next((ex for ex in exempt if _is_within(cand, ex)), None)
        if matched_exempt is not None:
            rel_parts = cand.relative_to(matched_exempt).parts
            if _has_private_segment(rel_parts):
                raise ForgeError('External dependency path enters a private or system directory', code='operation_rejected')
        elif _has_private_segment(cand.parts):
            msg = ('External dependency path resolves into a private or system directory'
                   if resolved_phase else 'External dependency path enters a private or system directory')
            raise ForgeError(msg, code='operation_rejected')
        for denied in private:
            if matched_exempt is not None and _is_within(matched_exempt, denied):
                continue
            if _is_within(cand, denied) or _is_within(denied, cand):
                msg = ('External dependency path resolves to a denied location'
                       if resolved_phase else 'External dependency path overlaps a denied location')
                raise ForgeError(msg, code='operation_rejected')
        if allowed_roots is not None and matched_exempt is None:
            granted = _canonical_roots(allowed_roots)
            if not any(_is_within(cand, allowed) for allowed in granted):
                msg = (f'External dependency path resolves outside the host-authorized read scope: {cand}'
                       if resolved_phase else f'External dependency path is outside the host-authorized read scope: {cand}')
                raise ForgeError(msg, code='operation_rejected')

    _check_candidate(target_path, resolved_phase=False)
    physical = no_symlinks(target_path)
    if any(_is_within(physical, sys_dir) for sys_dir in _SYSTEM_DENIED_PATHS):
        raise ForgeError('External dependency path resolves into a private or system directory', code='operation_rejected')
    _check_candidate(physical, resolved_phase=True)
    return physical


def _demiflow_denied_paths(*, anchors=(), exempt=()) -> list[Path]:
    """Deny non-current `_demiflow/` deployment/worktree/archive trees while exempting active `CODE_ROOT` and `exempt`."""
    exempt_resolved = {CODE_ROOT}
    for item in exempt:
        if item is not None:
            try:
                exempt_resolved.add(Path(item).resolve(strict=False))
            except OSError:
                pass
    demiflow_roots: list[Path] = []
    for start in (CODE_ROOT, *(Path(a).resolve(strict=False) for a in anchors if a is not None)):
        for anc in start.parents:
            cand = anc / '_demiflow'
            try:
                if cand.is_dir():
                    resolved_cand = cand.resolve()
                    if resolved_cand != CODE_ROOT and not _is_within(resolved_cand, CODE_ROOT) and resolved_cand not in demiflow_roots:
                        demiflow_roots.append(resolved_cand)
            except OSError:
                continue

    denied: list[Path] = []
    budget = 512
    for df_root in demiflow_roots:
        if df_root in exempt_resolved:
            continue
        if not any(_is_within(ex, df_root) for ex in exempt_resolved):
            denied.append(df_root)
            continue
        queue = [df_root]
        while queue and budget > 0:
            cur = queue.pop(0)
            try:
                with os.scandir(cur) as entries:
                    for entry in entries:
                        budget -= 1
                        if budget <= 0:
                            break
                        try:
                            child = Path(entry.path).resolve(strict=False)
                        except OSError:
                            continue
                        if child in exempt_resolved:
                            continue
                        if any(ex != child and _is_within(ex, child) for ex in exempt_resolved):
                            if entry.is_dir(follow_symlinks=False):
                                queue.append(child)
                            continue
                        denied.append(child)
            except OSError:
                continue
    return denied


def default_private_read_paths(extra_private_read_paths=()) -> tuple[Path, ...]:
    """Resolve host OS, account, non-current `_demiflow/`, and caller-supplied private paths."""
    paths: list[Path] = []
    account = Path.home()
    paths.extend(account / name for name in ACCOUNT_PRIVATE_PATHS)
    if os.name == 'posix':
        paths.extend(SYSTEM_PRIVATE_PATHS)
    paths.extend(_demiflow_denied_paths())
    for raw in extra_private_read_paths or ():
        if not raw:
            continue
        p = Path(raw)
        paths.append(p if p.is_absolute() else p.absolute())
    return tuple(dict.fromkeys(paths))


def _project_private_entries(root_path: Path) -> tuple[list[Path], list[Path]]:
    """Collect project-local `.env` / `.env.*` (exempting ONLY `.env.example`) and pre-existing sensitive files."""
    protected_entries: list[Path] = []
    denied_entries: list[Path] = []
    if not root_path.is_dir():
        return protected_entries, denied_entries
    try:
        with os.scandir(root_path) as root_entries:
            for entry in root_entries:
                is_dotenv = (entry.name == '.env' or entry.name.startswith('.env.')) and entry.name != '.env.example'
                is_sensitive = entry.name in SENSITIVE_PROJECT_FILES
                if not (is_dotenv or is_sensitive):
                    continue
                target = root_path / entry.name
                protected_entries.append(target)
                denied_entries.append(target)
    except OSError:
        pass
    return protected_entries, denied_entries


def _declared_readonly_locations(root: Path, denied=(), private_home: Path | None = None) -> list[Path]:
    from demiflow.forge.project import load_project
    try:
        _, workspace = load_project(root)
    except Exception:
        return []
    private = [*(Path(p) for p in denied), *([Path(private_home)] if private_home is not None else [])]
    extra: list[Path] = []
    for loc in (workspace.get('locations') or {}).values():
        if not isinstance(loc, dict) or loc.get('writable', False) or not loc.get('root'):
            continue
        scoped = scoped_data_location(root, loc['root'], private=private)
        if scoped is not None and scoped.is_dir() and scoped not in extra:
            extra.append(scoped)
    return extra


def authorized_read_roots(
    root: str | Path,
    *,
    read_roots=(),
    denied_paths=(),
    private_home: str | Path | None = None,
) -> tuple[str, ...]:
    """Collect host-granted read directories (project root, explicit read_roots, readonly locations)."""
    root_path = Path(root).absolute()
    granted: list[Path] = [root_path.resolve()]
    private = [*(Path(p) for p in denied_paths), *([Path(private_home)] if private_home is not None else [])]
    for raw in (read_roots or ()):
        if not raw:
            continue
        scoped = scoped_data_location(root_path, raw, private=private)
        if scoped is not None and scoped not in granted:
            granted.append(scoped)
    for loc_path in _declared_readonly_locations(root_path, denied_paths, Path(private_home) if private_home else None):
        resolved = loc_path.resolve()
        if resolved not in granted:
            granted.append(resolved)
    return tuple(str(p) for p in granted)


def development_read_scope(root, *, read_roots=(), denied_paths=(), private_home=None):
    """Return the developer's explicit source scope, or None to inherit ordinary OS reads."""
    if not read_roots:
        return None
    return authorized_read_roots(root, read_roots=read_roots, denied_paths=denied_paths, private_home=private_home)


def default_runtime_paths(*, executable: str | Path | None = None, project_python: str | Path | None = None,
                          extra_paths=()) -> tuple[str, ...]:
    """Minimal read-only runtime directories required to run Python/Node tools inside the sandbox."""
    from demiflow.forge.runtime.env import _probe_runtime_dirs, validate_python_executable

    dirs: set[Path] = {
        CODE_ROOT,  # demiflow repo / installed root
        Path(sys.prefix).resolve(),
        Path(sys.base_prefix).resolve(),
        Path(sys.executable).resolve().parent,
    }
    for sys_dir in ('/usr', '/lib', '/lib64', '/bin'):
        p = Path(sys_dir)
        if p.exists():
            dirs.add(p.resolve())
    if executable:
        exe = Path(executable).resolve()
        if exe.exists():
            if exe.name == 'bin.js' or exe.suffix == '.js':
                if exe.parent.parent != Path('/'):
                    dirs.add(exe.parent.parent)
            else:
                dirs.add(exe)
    if project_python:
        try:
            interp = validate_python_executable(project_python)
            dirs.update(_probe_runtime_dirs(interp))
        except Exception:
            p = Path(project_python)
            if p.exists():
                dirs.add(p.parent.resolve())
    for raw in (extra_paths or ()):
        p = Path(raw).resolve()
        if p.exists() and p != Path('/'):
            dirs.add(p)
    return tuple(sorted(str(p) for p in dirs if p != Path('/')))


def _unique_abs(paths) -> tuple[str, ...]:
    return tuple(sorted({str(Path(path).absolute()) for path in paths}))


def _split_scoped_reads_around_denied_dirs(read_paths: list[Path], denied_paths: list[Path]) -> list[Path]:
    """Ensure scoped read directories never subsume a denied directory (e.g. sibling private_home)."""
    denied_non_files = []
    for d in denied_paths:
        try:
            rp = Path(d).resolve(strict=False)
            if not rp.is_file():
                denied_non_files.append(rp)
        except OSError:
            continue
    if not denied_non_files:
        return read_paths

    out: list[Path] = []
    budget = 1024
    for item in read_paths:
        try:
            resolved = item.resolve()
        except OSError:
            continue
        if any(_is_within(resolved, d) for d in denied_non_files):
            continue
        if not resolved.is_dir() or not any(d != resolved and _is_within(d, resolved) for d in denied_non_files):
            out.append(resolved)
            continue
        queue = [resolved]
        while queue and budget > 0:
            cur = queue.pop(0)
            try:
                with os.scandir(cur) as entries:
                    for entry in entries:
                        budget -= 1
                        if budget <= 0:
                            break
                        if entry.is_symlink():
                            continue
                        child = Path(entry.path).resolve()
                        if any(_is_within(child, d) for d in denied_non_files):
                            continue
                        if child.is_dir() and any(d != child and _is_within(d, child) for d in denied_non_files):
                            queue.append(child)
                            continue
                        if child.is_dir() or child.is_file():
                            out.append(child)
            except OSError:
                continue
    return out


def build_development_sandbox_spec(
    root: str | Path,
    *,
    writes=(),
    protected=(),
    read_roots=(),
    extra_read_paths=(),
    runtime_paths=(),
    denied_paths=(),
    extra_private_read_paths=(),
    private_home: str | Path,
    host_state_root: str | Path | None = None,
    kind: str = 'pipeline',
    phase: str = 'implementation',
    readonly: bool = False,
    notebook_op: bool = False,
    direct_network: bool = False,
    active_credential_path: str | Path | None = None,
    extra_protected=(),
    seconds: float = 120,
    rss_bytes: int = 2 * 1024**3,
    processes: int = 32,
    file_bytes: int = 64 * 1024**2,
    private_bytes: int = 256 * 1024**2,
) -> SandboxSpec:
    """Build the single canonical Forge OS SandboxSpec for developer / readonly sessions."""
    root_path = Path(root).absolute()
    home_path = Path(private_home).absolute()
    read: list[Path] = []
    if not notebook_op:
        read.append(root_path)
        for p in extra_read_paths:
            cand = Path(p)
            if cand.exists():
                read.append(cand)
    openssl = Path('/etc/ssl/openssl.cnf')
    if openssl.is_file():
        read.append(openssl)
    active_cred = None
    if direct_network:
        for net_path in DIRECT_NETWORK_READ_PATHS:
            cand = Path(net_path)
            if cand.exists():
                read.append(cand)
        if active_credential_path:
            cred_path = Path(active_credential_path).resolve()
            if cred_path.is_file():
                active_cred = cred_path
                read.append(cred_path)

    project_root_write = (
        not readonly
        and not notebook_op
        and kind == 'pipeline'
        and phase == 'implementation'
    )
    write_list: list[Path] = []
    if not readonly:
        if project_root_write:
            write_list.append(root_path)
        else:
            for name in writes:
                if Path(name).parts[:1] in FORBIDDEN_DIRECT_WRITE_ROOTS:
                    continue
                target = root_path / name
                if target.exists():
                    write_list.append(target)

    protected_list: list[Path] = []
    private_files: list[Path] = []
    if not notebook_op:
        protected_list.extend(root_path / name for name in PROTECTED_PROJECT_NAMES)
        proj_prot, proj_denied = _project_private_entries(root_path)
        protected_list.extend(proj_prot)
        private_files.extend(proj_denied)
        protected_list.extend(root_path / name for name in (protected or ()))
    protected_list.extend(Path(p) for p in (extra_protected or ()))
    if active_cred is not None:
        protected_list.append(active_cred)

    caller_denied = [Path(p) for p in (denied_paths or ())]
    if active_cred is not None and any(active_cred.is_relative_to(path.resolve()) and not (
            host_state_root is not None and path.resolve() == Path(host_state_root).resolve()
            and active_cred.is_relative_to(home_path.resolve())) for path in caller_denied):
        raise ValueError('Selected model credential overlaps a host-denied path')

    state_or_home = Path(host_state_root) if host_state_root is not None else home_path
    auto_private = [
        *(Path.home() / name for name in ACCOUNT_PRIVATE_PATHS),
        *(SYSTEM_PRIVATE_PATHS if os.name == 'posix' else ()),
        *_demiflow_denied_paths(
            anchors=() if notebook_op else (root_path,),
            exempt=(state_or_home, *(() if notebook_op else (root_path,))),
        ),
        *(Path(p) if Path(p).is_absolute() else Path(p).absolute() for p in (extra_private_read_paths or ()) if p),
    ]
    denied_list = [*caller_denied, *auto_private, *private_files]

    if not notebook_op:
        for granted_str in authorized_read_roots(
            root_path, read_roots=read_roots, denied_paths=denied_list, private_home=private_home,
        ):
            granted_path = Path(granted_str)
            if granted_path.exists():
                read.append(granted_path)

    scoped_reads = bool(readonly or read_roots)

    return SandboxSpec(
        read_paths=_unique_abs(read),
        write_paths=_unique_abs(write_list),
        runtime_paths=tuple(sorted({str(Path(p).absolute()) for p in runtime_paths if Path(p).exists()})),
        protected_paths=_unique_abs(protected_list),
        denied_paths=_unique_abs(denied_list),
        credential_read_path=str(active_cred) if active_cred is not None else None,
        host_state_root=str(host_state_root) if host_state_root is not None else None,
        private_home=str(home_path),
        cwd=str(home_path) if notebook_op else str(root_path),
        role='readonly' if readonly else 'developer',
        seconds=seconds,
        rss_bytes=rss_bytes,
        processes=processes,
        file_bytes=file_bytes,
        private_bytes=private_bytes,
        direct_network=direct_network,
        read_policy='scoped' if scoped_reads else 'inherit_os',
        write_policy='project_root' if project_root_write else 'scoped',
    )


build_sandbox_spec = build_development_sandbox_spec


def _infer_review_project_root(author_spec: SandboxSpec | None, project_root: str | Path | None) -> Path | None:
    if project_root is not None:
        return Path(project_root).absolute()
    if author_spec is None:
        return None
    if getattr(author_spec, 'cwd', None):
        cand = Path(author_spec.cwd).absolute()
        if cand != Path(author_spec.private_home).absolute() and cand.is_dir():
            return cand
    if author_spec.write_policy == 'project_root' and author_spec.write_paths:
        cand = Path(author_spec.write_paths[0]).absolute()
        if cand.is_dir():
            return cand
    for raw in author_spec.read_paths:
        if raw.startswith(('/etc/', '/usr/', '/dev/', '/lib')):
            continue
        cand = Path(raw).absolute()
        if cand.is_dir():
            return cand
    return None


def build_review_sandbox_spec(
    author_spec: SandboxSpec | None = None,
    *,
    private_home: str | Path,
    project_root: str | Path | None = None,
    read_roots=(),
    seconds: float = 120,
    extra_runtime_paths=(),
    extra_read_paths=(),
    denied_paths=(),
    extra_private_read_paths=(),
    direct_network: bool = False,
    rss_bytes: int = 2 * 1024**3,
    processes: int = 32,
    file_bytes: int = 64 * 1024**2,
    private_bytes: int = 256 * 1024**2,
) -> SandboxSpec:
    """Build the single canonical strictly read-only Forge SandboxSpec for independent review."""
    home_path = Path(private_home).absolute()
    home_str = str(home_path)
    inferred_root = _infer_review_project_root(author_spec, project_root)

    effective_host_state = None
    if author_spec is not None and author_spec.host_state_root is not None:
        if home_path.resolve(strict=False).is_relative_to(Path(author_spec.host_state_root).resolve(strict=False)):
            effective_host_state = author_spec.host_state_root

    state_or_home = Path(effective_host_state) if effective_host_state is not None else home_path
    denied_items: list[Path] = [
        *(Path(p) for p in (author_spec.denied_paths if author_spec is not None else ())),
        *(([Path(author_spec.private_home)] if author_spec is not None and author_spec.private_home else [])),
        *(Path(p) for p in (denied_paths or ())),
        *(Path.home() / name for name in ACCOUNT_PRIVATE_PATHS),
        *(SYSTEM_PRIVATE_PATHS if os.name == 'posix' else ()),
        *_demiflow_denied_paths(
            anchors=(inferred_root,) if inferred_root is not None else (),
            exempt=(state_or_home, *((inferred_root,) if inferred_root is not None else ())),
        ),
        *(Path(p) if Path(p).is_absolute() else Path(p).absolute() for p in (extra_private_read_paths or ()) if p),
    ]
    # Remove effective_host_state's own mismatch if author_spec had a different host_state_root not containing home_path,
    # and never deny the reviewer's own private_home.
    cleaned_denied: list[Path] = []
    home_res = home_path.resolve(strict=False)
    state_res = Path(effective_host_state).resolve(strict=False) if effective_host_state is not None else None
    for item in denied_items:
        res = Path(item).resolve(strict=False)
        if res == home_res:
            continue
        if _is_within(home_res, res) and (state_res is None or res != state_res):
            continue
        cleaned_denied.append(Path(item))

    protected_items: list[Path] = []
    if author_spec is not None:
        for p in author_spec.protected_paths:
            if p != author_spec.credential_read_path:
                protected_items.append(Path(p))
    if inferred_root is not None and inferred_root.is_dir():
        protected_items.extend(inferred_root / name for name in PROTECTED_PROJECT_NAMES)
        proj_prot, proj_denied = _project_private_entries(inferred_root)
        protected_items.extend(proj_prot)
        cleaned_denied.extend(proj_denied)

    read_items: list[Path] = []
    if inferred_root is not None and inferred_root.is_dir():
        for granted_str in authorized_read_roots(
            inferred_root, read_roots=read_roots, denied_paths=cleaned_denied, private_home=home_path,
        ):
            gp = Path(granted_str)
            if gp.exists():
                read_items.append(gp)
    else:
        for raw in (read_roots or ()):
            if raw and Path(raw).exists():
                read_items.append(Path(raw).absolute())

    if author_spec is not None:
        net_only = set(DIRECT_NETWORK_READ_PATHS) - {'/etc/ssl/openssl.cnf'}
        for p in author_spec.read_paths:
            if p == author_spec.credential_read_path:
                continue
            if not direct_network and p in net_only:
                continue
            cand = Path(p)
            if cand.exists():
                read_items.append(cand)

    for p in (extra_read_paths or ()):
        cand = Path(p)
        if cand.exists():
            read_items.append(cand.absolute())

    openssl = Path('/etc/ssl/openssl.cnf')
    if openssl.is_file():
        read_items.append(openssl)
    if direct_network:
        for net_path in DIRECT_NETWORK_READ_PATHS:
            cand = Path(net_path)
            if cand.exists():
                read_items.append(cand)

    read_items = _split_scoped_reads_around_denied_dirs(
        read_items,
        [p for p in cleaned_denied if state_res is None or p.resolve(strict=False) != state_res],
    )

    base_runtime = default_runtime_paths(extra_paths=extra_runtime_paths)
    merged_runtime = [
        *(p for p in (author_spec.runtime_paths if author_spec is not None else ()) if Path(p).exists()),
        *(p for p in base_runtime if Path(p).exists()),
    ]
    # Strip any runtime path overlapping a denied path.
    denied_res = [
        p.resolve(strict=False)
        for p in cleaned_denied
        if state_res is None or p.resolve(strict=False) != state_res
    ]
    safe_runtime = [
        str(Path(p).absolute())
        for p in merged_runtime
        if not any(_is_within(Path(p).resolve(strict=False), d) for d in denied_res)
    ]

    return SandboxSpec(
        read_paths=_unique_abs(read_items),
        write_paths=(),
        runtime_paths=tuple(sorted(set(safe_runtime))),
        protected_paths=_unique_abs(protected_items),
        denied_paths=_unique_abs(cleaned_denied),
        credential_read_path=None,
        host_state_root=effective_host_state,
        private_home=home_str,
        cwd=str(inferred_root) if inferred_root is not None else home_str,
        role='readonly',
        seconds=seconds,
        rss_bytes=author_spec.rss_bytes if author_spec is not None else rss_bytes,
        processes=author_spec.processes if author_spec is not None else processes,
        file_bytes=author_spec.file_bytes if author_spec is not None else file_bytes,
        private_bytes=author_spec.private_bytes if author_spec is not None else private_bytes,
        direct_network=bool(direct_network),
        read_policy='scoped',
        write_policy='scoped',
    )
