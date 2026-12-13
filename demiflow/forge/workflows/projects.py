"""Projects a workflow involves: path references, host access and run authority.

A workflow names every other project by path in its own ``projects`` table: an absolute path, or a path relative
to the host project's root. Nothing else maps names to directories. The host that runs the workflow (the terminal
and Agents in Forge, or the Workbench) decides only what each resolved project may do and which run authority acts
for it; it never changes where a reference points.
"""
from __future__ import annotations

from pathlib import Path

from demiflow.forge.io import no_symlinks
from demiflow.forge.project import load_project
from demiflow.forge.project_workspace import workspace_id
from demiflow.forge.runs.authority import LocalAuthority
from demiflow.forge.schema import ForgeError, diagnostic
from demiflow.forge.workflow import (
    PROJECT_FORBIDDEN_ROOTS,
    normalized_project_reference,
    project_reference_problem,
    project_reference_syntax_error,
)

PERMISSIONS = ('run_submit', 'run_control', 'attach')
# The lexical rules belong to the declaration; resolution adds what only the filesystem can tell.
FORBIDDEN_ROOTS = PROJECT_FORBIDDEN_ROOTS
reference_syntax_error = project_reference_syntax_error
reference_problem = project_reference_problem


def resolve_reference(host_root: Path | str, ref: str) -> Path:
    """The project directory a ``projects`` value names: an absolute path or a path relative to ``host_root``.

    The normalized path must not pass through a symlink or a hidden directory, must stay out of system directories
    (the roots a table binding may not read), and must hold a Forge project (``workspace.json``).
    """
    problem = reference_problem(host_root, ref)
    if problem is not None:
        raise ForgeError(f'项目引用 {ref!r} {problem}', code='invalid_request')
    target = normalized_project_reference(host_root, ref)
    try:
        no_symlinks(target)
    except ForgeError as exc:
        raise ForgeError(f'项目引用 {ref!r} 经过符号链接：{exc}', code='invalid_request') from exc
    if not target.is_dir():
        raise ForgeError(f'项目引用 {ref!r} 不是一个目录：{target}', code='not_found')
    if not (target / 'workspace.json').is_file():
        raise ForgeError(f'项目引用 {ref!r} 不是 Forge 项目（没有 workspace.json）：{target}', code='not_found')
    return target


class LocalHost:
    """The terminal and Agents in Forge: the caller's own permissions and trusted local run authority.

    ``pythons`` maps a project alias (``self`` for the host project) to the explicit Python executable used when
    that project declares dependencies, as ``demiflow forge run --python`` does for one project.
    """

    mode = 'trusted_local'
    launcher = None
    supervision_launcher = None

    def supervision_domain(self):
        from demiflow.forge.platform import content_digest
        return content_digest(dict(mode=self.mode))

    def supervision_binding(self, root, kind, target):
        return dict(pythons=self.pythons)

    def run_authority(self, root, action):
        return self.authority(root, None, action, 'self')

    verifies_existing_runs = False

    def __init__(self, pythons: dict[str, str | Path] | None = None):
        self.pythons = {str(k): str(Path(v).absolute()) for k, v in (pythons or {}).items()}

    def access(self, root: Path, control: dict, *, is_self: bool) -> dict:
        return dict(workspace_id=workspace_id(root, control), permissions={name: True for name in PERMISSIONS})

    def manifest_fields(self) -> dict:
        return dict(authority_mode=self.mode, registry_path=None, permission_ceiling=None)

    def authority(self, root: str, workspace: str | None, action: str, alias: str):
        return LocalAuthority(str(Path(root).absolute()), python=self.pythons.get(alias))


def _unresolved(alias: str, ref, error: str, root: str | None = None) -> dict:
    return dict(alias=alias, logical_ref=ref, resolved=False, workspace_id=None, name=str(ref), root=root,
                control=None, permissions={name: False for name in PERMISSIONS}, is_self=False, error=error)


def build_project_resolver(host_root: Path | str, *, host=None):
    """A ``project_resolver`` for ``forge.workflow.validate_workflow`` plus the resolved map and host metadata."""
    host = host or LocalHost()
    root = Path(host_root).absolute()
    _, control = load_project(root)
    own = host.access(root, control, is_self=True)
    resolved_map: dict[str, dict] = {
        'self': dict(alias='self', logical_ref=control['name'], resolved=True, workspace_id=own['workspace_id'],
                     name=control['name'], root=str(root), control=control, permissions=dict(own['permissions']),
                     is_self=True, error=None),
    }

    def resolve(alias: str, ref) -> dict:
        if alias in resolved_map:
            return resolved_map[alias]
        try:
            target = resolve_reference(root, ref)
            if target == root:
                info = {**resolved_map['self'], 'alias': alias, 'logical_ref': ref}
            else:
                _, target_control = load_project(target)
                granted = host.access(target, target_control, is_self=False)
                info = dict(alias=alias, logical_ref=ref, resolved=True, workspace_id=granted['workspace_id'],
                            name=target_control['name'], root=str(target), control=target_control,
                            permissions=dict(granted['permissions']), is_self=False, error=None)
        except (ForgeError, OSError, ValueError) as exc:
            info = _unresolved(alias, ref, str(exc))
        resolved_map[alias] = info
        return info

    return resolve, resolved_map, dict(host_workspace_id=own['workspace_id'], **host.manifest_fields())


def check_workflow_permissions(spec: dict, resolved_map: dict[str, dict], *, action: str = 'run_submit') -> list[dict]:
    """Every project ``spec`` involves must be resolved and grant ``action`` to the current host."""
    issues: list[dict] = []
    label = {'run_submit': '管线运行 (run_submit)', 'run_control': '管线停止与控制 (run_control)'}.get(action, action)
    for alias in dict.fromkeys(spec.get('involved_projects') or ('self',)):
        info = resolved_map.get(alias)
        if info is None or not info.get('resolved'):
            issues.append(diagnostic(
                'WF-03', spec.get('path', ''),
                f'项目 {alias} 未解析：{info.get("error") if info else "未知项目别名"}。',
            ))
            continue
        if not (info.get('permissions') or {}).get(action):
            issues.append(diagnostic(
                'WF-05', spec.get('path', ''),
                f'跨项目权限不足：项目「{info["name"]}」（{alias}）未开启「{label}」权限，请先在该项目的项目设置中授权。',
            ))
    return issues


def resolve_involved(host_root: Path | str, spec: dict, *, host=None):
    """Resolve every project ``spec`` declares through ``host``; returns (resolved_map, host metadata)."""
    resolver, resolved_map, meta = build_project_resolver(host_root, host=host)
    for alias, ref in (spec.get('projects') or {}).items():
        resolver(alias, ref)
    return resolved_map, meta


def bindings(manifest: dict, host) -> dict[str, dict]:
    """Run authorities the orchestrator acts with, per involved project: one for submitting, one for stopping."""
    out = {}
    for alias, project in (manifest.get('resolved_projects') or {}).items():
        if not project.get('root'):
            raise ForgeError(f'Workflow manifest missing target project: {alias}', code='conflict')
        out[alias] = {
            action: host.authority(project['root'], project.get('workspace_id'), action, alias).bootstrap()
            for action in ('run_submit', 'run_control')
        }
    return out


__all__ = [
    'FORBIDDEN_ROOTS',
    'LocalHost',
    'PERMISSIONS',
    'bindings',
    'build_project_resolver',
    'check_workflow_permissions',
    'reference_problem',
    'reference_syntax_error',
    'resolve_involved',
    'resolve_reference',
]
