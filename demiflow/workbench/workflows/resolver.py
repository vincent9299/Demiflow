"""The Workbench as a workflow host: registered projects, registry permissions and the author catalog.

Forge resolves every workflow project reference by path (``forge.workflows.projects``). The Workbench only
admits a resolved directory when it is a registered project, grants the registry permissions under the web
ceiling, and acts through ``WebAuthority``; it never maps names to directories for a run.
"""
from __future__ import annotations

import os
from pathlib import Path

from demiflow.forge.runtime.context import flow_summary
from demiflow.forge.project_io import read_control, relative_path
from demiflow.forge.schema import canonical

from demiflow.forge.project import load_project
from demiflow.forge.schema import ForgeError
from demiflow.forge.workflows.projects import resolve_reference
from demiflow.workbench.projects import registry as console
from demiflow.workbench.projects import workspace as ws
from demiflow.workbench.runs.authority import WebAuthority


def _effective_permissions(item: dict, ceiling: dict | None) -> dict[str, bool]:
    base = console.permissions(item)
    if ceiling is None:
        return base
    return {k: bool(base.get(k) and ceiling.get(k, True)) for k in console.PERMISSIONS}


def _find_in_inventory(inventory: dict, logical_ref: str, base: Path | None = None) -> tuple[str, dict] | None:
    projects = inventory.get('projects') or {}
    # 0. A relative workflow path reference, resolved against the current project like a run resolves it.
    #    Absolute host paths are never accepted here, as the catalog never shows them.
    if (base is not None and not os.path.isabs(logical_ref)
            and ('/' in logical_ref or logical_ref.startswith('.'))):
        target = resolve_reference(base, logical_ref)
        matches = [(ws_id, item) for ws_id, item in projects.items() if Path(item['root']).absolute() == target]
        return matches[0] if len(matches) == 1 else None
    # 1. Exact workspace ID match.
    if logical_ref in projects:
        return logical_ref, projects[logical_ref]
    # 2. Exact unique project name match.
    matches = [(ws_id, item) for ws_id, item in projects.items() if item.get('name') == logical_ref]
    if len(matches) == 1:
        return matches[0]
    if len(matches) > 1:
        raise ForgeError(
            f'项目名称 {logical_ref!r} 在注册表中有多个同名项目，请改用唯一的工作区 ID 引用。',
            code='conflict',
        )
    return None


def registered_project_catalog(authority, workspace, root, arguments):
    """Project the current registry and one page of public Flow bindings for an author."""
    if type(arguments) is not dict or set(arguments) - {'project', 'entry', 'params', 'offset', 'limit'}:
        raise ForgeError('Invalid project catalog query', code='invalid_request')
    offset, limit = arguments.get('offset', 0), arguments.get('limit', 8)
    project = arguments.get('project')
    if (type(offset) is not int or not 0 <= offset <= 16384 or type(limit) is not int or not 1 <= limit <= 16
            or ('project' in arguments and (not isinstance(project, str) or not 0 < len(project.encode()) <= 1024))):
        raise ForgeError('Invalid project selector or page', code='invalid_request')
    if any(not project or not isinstance(arguments[k], str) or not 0 < len(arguments[k]) <= 1024
           for k in ('entry', 'params') if k in arguments):
        raise ForgeError('A binding selector requires a registered project', code='invalid_request')
    try:
        inventory = console.load_registry(authority['path'])
        member = inventory['projects'].get(workspace)
        if member is None or Path(member['root']) != Path(root) or ws.workspace_id(root, load_project(root)[1]) != workspace:
            raise ForgeError('Project membership changed')
    except (ValueError, OSError) as exc:
        raise ForgeError('Current project is unavailable in the registry', code='operation_rejected') from exc

    def summary(key, item):
        # path (relative to the current project, never the host path) is what an author writes in projects.
        return dict(workspace_id=key, name=item['name'], path=os.path.relpath(item['root'], Path(root).absolute()),
                    run_submit=bool(authority['run_submit'] and console.permissions(item)['run_submit']))

    if project is None:
        members = sorted(inventory['projects'].items())
        return dict(projects=[summary(key, item) for key, item in members[offset:offset + limit]],
                    next_offset=offset + limit if offset + limit < len(members) else None)
    try:
        found = _find_in_inventory(inventory, project, base=Path(root).absolute())
    except ForgeError as exc:
        raise ForgeError('Project is unavailable in the registry', code='not_found') from exc
    if found is None:
        raise ForgeError('Project is unavailable in the registry', code='not_found')
    key, item = found
    try:
        target = ws.no_symlinks(Path(item['root']))
        # Slim projects initialized elsewhere must already have an identity. Discovery is read-only.
        from demiflow.forge.project import STATE_PATH, is_slim_manifest
        if is_slim_manifest(read_control(target / 'workspace.json')) and not (target / STATE_PATH).exists():
            raise ForgeError('Project identity unavailable')
        _, control = load_project(target)
        if ws.workspace_id(target, control) != key:
            raise ForgeError('Project identity changed')
    except (ValueError, OSError) as exc:
        raise ForgeError('Registered project is unavailable', code='not_found') from exc
    # Page bindings before opening any Flow or parameter file. A heavily bound entry stays pageable.
    bindings = [(entry, path) for entry, paths in sorted(control.get('entries', {}).items())
                if arguments.get('entry', entry) == entry for path in sorted(paths) if arguments.get('params', path) == path]
    rows, titles = [], {}
    budget = 40 * 1024
    for entry, path in bindings[offset:offset + limit]:
        if entry not in titles:
            titles[entry] = flow_summary(target, entry, ()).get('title', '')
        try:
            config = read_control(relative_path(target, path), 64 * 1024)
            keys = sorted(config) if isinstance(config, dict) else []
            bounded_keys = [k for k in keys if len(k.encode('utf-8')) <= 128][:32]
        except (ValueError, OSError, RecursionError):
            keys, bounded_keys = None, []
        row = dict(entry=entry, title=titles[entry], params=path, keys=bounded_keys,
                   keys_complete=keys is not None and len(bounded_keys) == len(keys))
        size = len(canonical(row))
        if size > budget:
            if rows:
                break
            raise ForgeError('Flow binding exceeds catalog response budget', code='resource_limit')
        budget -= size
        rows.append(row)
    end = offset + len(rows)
    return dict(**summary(key, item), flows=rows, next_offset=end if end < len(bindings) else None)


def workflow_review_observations(catalog, definitions):
    """Refresh the public binding facts for the reviewed external nodes, including repair rounds."""
    facts, seen = [], set()
    for definition in definitions:
        for binding in definition.get('external_bindings', ()):
            key = binding['project'], binding['entry'], binding['params']
            if key in seen:
                continue
            if len(seen) == 8:
                return [*facts, dict(source='workbench_registered_binding', detail='超过 8 个外部绑定，其余待核对。')]
            seen.add(key)
            selector = {k:v for k,v in binding.items() if v is not None}
            try:
                result = catalog(dict(selector, limit=2))
                rows = result['flows']
                fact = dict(**selector, workspace_id=result['workspace_id'], match_count_in_page=len(rows))
                if len(rows) == 1:
                    fact.update({k:rows[0][k] for k in ('params', 'keys', 'keys_complete')})
            except (ValueError, OSError):
                fact = dict(**selector, unavailable=True)
            detail = canonical(fact).decode()
            if len(detail.encode()) > 2048:
                detail = '外部绑定摘要超出评审预算，待核对。'
            facts.append(dict(source='workbench_registered_binding', detail=detail))
    return facts


class WorkbenchHost:
    """What the Workbench grants a workflow: registered projects only, registry permissions under the web ceiling."""

    mode = 'web'
    launcher = str(Path(__file__).resolve().with_name('launcher.py'))
    verifies_existing_runs = True

    def __init__(self, *, registry_path=None, inventory=None, permission_ceiling=None, source_scope=None):
        self.registry_path = str(Path(registry_path).absolute()) if registry_path is not None else None
        if inventory is None and self.registry_path is not None:
            inventory = console.load_registry(self.registry_path)
        self.inventory = inventory or {}
        self.ceiling = dict(permission_ceiling) if permission_ceiling is not None else None
        self.source_scope = source_scope

    supervision_launcher = str(Path(__file__).resolve().with_name('supervisor.py'))

    def supervision_domain(self):
        from demiflow.forge.platform import content_digest
        if not self.registry_path:
            raise PermissionError('Detached supervision requires a live project registry')
        return content_digest(dict(mode=self.mode, registry=self.registry_path))

    def supervision_binding(self, root, kind, target):
        from demiflow.forge.workflows.manager import show_workflow_run
        members = {self._member(root)[0]: root}
        if kind == 'workflow':
            view = show_workflow_run(root, target, host=self)
            members.update({n['project_workspace_id']: Path(n['project_root']) for n in view['nodes'].values()})
        if None in members:
            raise PermissionError('Supervision requires registered project identities')
        scopes = {}
        for key, path in members.items():
            allowed, denied = self.source_scope(key, path) if self.source_scope else (None, ())
            scopes[key] = [list(map(str, allowed)) if allowed is not None else None, list(map(str, denied))]
        return dict(registry=self.registry_path, ceiling=self.ceiling, scopes=scopes)

    def run_authority(self, root, action):
        root = Path(root).absolute()
        key, _ = self._member(root)
        if key is None:
            raise PermissionError('Project unavailable')
        return self.authority(str(root), key, action, 'self')

    def _member(self, root: Path):
        for key, item in (self.inventory.get('projects') or {}).items():
            if Path(item['root']).absolute() == root:
                return key, item
        return None, None

    def access(self, root: Path, control: dict, *, is_self: bool) -> dict:
        key, item = self._member(Path(root).absolute())
        if item is None:
            if not is_self:
                raise ForgeError(f'{root} 不是工作台已登记的项目；请先在工作台添加该项目并开启所需权限',
                                 code='operation_rejected')
            permissions = ({k: bool(self.ceiling.get(k, True)) for k in console.PERMISSIONS}
                           if self.ceiling is not None else {k: True for k in console.PERMISSIONS})
            return dict(workspace_id=ws.workspace_id(root, control), permissions=permissions)
        if ws.workspace_id(root, control) != key:
            raise ForgeError('目标项目身份与注册表记录不一致', code='conflict')
        return dict(workspace_id=key, permissions=_effective_permissions(item, self.ceiling))

    def manifest_fields(self) -> dict:
        return dict(authority_mode=self.mode, registry_path=self.registry_path, permission_ceiling=self.ceiling)

    def authority(self, root: str, workspace: str | None, action: str, alias: str):
        ceiling = action == 'read' or bool((self.ceiling or {}).get(action, False))
        if self.registry_path is not None:
            item = (console.load_registry(self.registry_path).get('projects') or {}).get(workspace)
        else:
            item = (self.inventory.get('projects') or {}).get(workspace)
        grant = action == 'read' or (item is not None and console.permissions(item).get(action) is True)
        allowed, denied = self.source_scope(workspace, Path(root)) if self.source_scope is not None else (None, ())
        return WebAuthority(str(Path(root).absolute()), workspace, self.registry_path, action, ceiling, grant,
                            allowed, tuple(map(str, denied)))
