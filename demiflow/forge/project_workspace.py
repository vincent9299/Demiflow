"""Single-project workspace controls, controlled layout operations, change-scope verification, and inspection publication.

Shared by Forge independent runs and Workbench without any Workbench imports.
"""
from __future__ import annotations

import hashlib
import logging
import os
from pathlib import Path
import re
import shutil

from demiflow.forge import index
from demiflow.forge import operation_budget
from demiflow.forge.io import ensure_directory, no_symlinks
from demiflow.forge.platform import bounded_json, content_digest
from demiflow.forge.platform_environment import read_bounded
from demiflow.forge.platform_snapshot import build_snapshot, check_snapshot
from demiflow.forge.project import (
    ASSET_DIRS,
    FORMAT,
    FORMAT_V2,
    FORMAT_V3,
    MODERN_FORMATS,
    load_project as load_workspace_control,
    load_project_snapshot as load_workspace,
    location_root,
    project_name,
    save_project as save_workspace_control,
    slim_project_manifest,
    validate_entry,
    validate_parameter_path,
)
from demiflow.forge.project_bindings import (
    resolve_arguments, resolve_flow_resources, table_binding as local_table_binding, table_identity,
)
from demiflow.forge.project_io import (
    control_lock, declared_prompt_env_names, ensure_gitignore_env, identifier, load_project_env, read_control,
    relative_path, safe_path, source_digest, write_control,
)
from demiflow.forge.schema import ForgeError


def workspace_id(root, value):
    return value.get('id', 'l' + hashlib.sha256(str(Path(root).absolute()).encode()).hexdigest()[:32])


def scoped_data_location(root, path, *, private=()):
    """Admit registered data roots without granting project/host control ancestors."""
    path = Path(path).resolve()
    protected = (Path(root), Path.home(), *map(Path, private),
                 *map(Path, ('/etc', '/proc', '/sys', '/dev', '/run', '/root')))
    if any(path == parent or parent.is_relative_to(path) for parent in protected):
        return None
    if any(path.is_relative_to(parent) for parent in protected[2:]):
        return None
    if any(part.startswith('.') for part in path.parts[1:]):
        return None
    return path


def author_roots(root, value, names):
    from demiflow.forge.audit import roots
    names = roots(names)
    locations = [location_root(root, item) for item in value['locations'].values()]
    for name in names:
        path = relative_path(root, name)
        if any(path.is_relative_to(p) or p.is_relative_to(path) for p in locations):
            raise ForgeError('Author inventory must not overlap a registered data location')
    return names


def scope_baseline(root, value):
    from demiflow.forge import audit
    scope = value.get('audit', {}).get('change_scope')
    if scope is None:
        return None
    baseline = audit.validate_baseline(read_control(
        root / '.forge/audit/baselines' / (scope['baseline'] + '.json'), audit.BASELINE_BYTES))
    if baseline['digest'] != scope['baseline'] or baseline['workspace_id'] != value['id'] or baseline['root'] != str(root):
        raise ForgeError('Change baseline identity differs', code='conflict')
    author_roots(root, value, baseline['watch_roots'])
    audit.writes(scope['writes'], baseline['watch_roots'])
    return baseline


def check_change_scope(root):
    from demiflow.forge import audit
    root, value, _ = load_workspace(root)
    baseline = scope_baseline(root, value)
    scope = value.get('audit', {}).get('change_scope')
    if baseline is None:
        return dict(status='unconfigured', complete=False, scope=None)
    current = audit.inventory(root, baseline['watch_roots'], baseline['limits'])
    if load_workspace_control(root)[1] != value:
        raise ForgeError('Workspace changed during scope check', code='conflict')
    result = audit.compare(baseline, current, scope['writes'], workspace_policy_sha256=audit.workspace_digest(value))
    return dict(result, scope=scope, scope_digest=audit.scope_digest(scope))


def table_binding(root, value, alias):
    return local_table_binding(root, value, alias)


def dataset_ref(value):
    from demiflow.lance.refs import DatasetRef
    return DatasetRef.from_dict(value)


def current_platform_snapshot(snapshot):
    """Inspect the loaded checker; a workspace's historical snapshot is provenance."""
    return build_snapshot(snapshot['scope']['modules'], extras=snapshot['scope']['extras'],
                          limits=snapshot['limits'])


def load_report(root, digest):
    if not isinstance(digest, str) or not re.fullmatch('[0-9a-f]{64}', digest):
        raise ForgeError('Invalid report identity')
    report = read_control(Path(root) / '.forge/inspections' / (digest + '.json'), 8 * 1024**2)
    if (
        report.get('format') not in {'demiflow_forge_flow_inspection_v1', 'demiflow_forge_flow_inspection_v2', 'demiflow_forge_flow_inspection_v3'}
        or report.get('digest') != digest
        or content_digest({k: v for k, v in report.items() if k != 'digest'}) != digest
    ):
        raise ForgeError('Invalid or modified inspection report')
    return report


def report_index_entry(root, digest, *, deadline=None):
    operation_budget.check(deadline)
    from demiflow.forge.audit import digest as valid_digest
    valid_digest(digest)
    path = relative_path(root, '.forge/inspections/' + digest + '.json')
    if not path.exists():
        return None
    report = load_report(root, digest)
    return dict(kind='report', identity=digest, created_at=path.stat().st_mtime_ns / 1e9,
                digest=report['digest'], active=False)


def publish_report_index(root, marker, *, deadline=None):
    try:
        operation_budget.check(deadline)
        entry = report_index_entry(root, marker['identity'], deadline=deadline)
        operation_budget.check(deadline)
        error = index.publish(root, marker, entry)
    except Exception as exc:
        error = str(exc)[:1024]
    if error:
        try:
            logging.getLogger(__name__).warning(
                'Directory report %s: %s; demiflow forge run rebuild-index ROOT',
                marker['identity'], error[:1024],
            )
        except Exception:
            pass
    return error


def report_index_entries(root, *, check, deadline):
    parent = relative_path(root, '.forge/inspections')
    if parent.exists():
        with os.scandir(parent) as entries:
            for entry in entries:
                check()
                if entry.is_symlink() or not entry.is_file(follow_symlinks=False) or not re.fullmatch(r'[0-9a-f]{64}\.json', entry.name):
                    raise ForgeError('Invalid report directory entry')
                value = report_index_entry(root, entry.name[:-5], deadline=deadline)
                if value is None:
                    raise ForgeError('Directory source is incomplete: ' + entry.name)
                yield value


def workspace_policy(value, binding):
    """Bind only this Flow's registration and declared data access locations."""
    used = set()

    def visit(item):
        if type(item) is dict:
            if item.get('kind') in {'output', 'location'} and 'location_id' in item:
                used.add(item['location_id'])
            for child in item.values():
                visit(child)
        elif type(item) is list:
            for child in item:
                visit(child)

    visit(binding['parameters'])
    for table in binding['tables'].values():
        ref = table.get('reference')
        if isinstance(ref, dict) and 'location_id' in ref:
            used.add(ref['location_id'])
    for resource in binding.get('resources', {}).values():
        if 'location_id' in resource:
            used.add(resource['location_id'])
    entry, params = binding['entry'], binding['parameter_path']
    return {'format': value['format'], 'id': value.get('id'), 'platform': value['platform'],
            **({'budgets': value['budgets']} if 'budgets' in value else {}),
            'entry_registered': entry in value.get('entries', {}),
            'parameters_registered': params in value.get('entries', {}).get(entry, []) if params else None,
            'locations': {key: value['locations'].get(key) for key in sorted(used)}}


def publish_inspection(root, value, snapshot, report, *, save=True):
    binding = report['binding']
    path = validate_parameter_path(root, binding['parameter_path']) if binding['parameter_path'] else None
    parameters_value = binding['parameters']
    controls = binding['controls']
    binding.update(root=str(root), platform=snapshot['digests']['snapshot'])
    report['binding']['workspace_policy'] = workspace_policy(value, report['binding'])
    report['binding']['workspace'] = content_digest(report['binding']['workspace_policy'])
    if (
        load_workspace_control(root)[1] != value
        or any(
            content_digest(table_identity(read_control(root / p))) != digest
            for p, digest in controls.items()
        )
        or path
        and read_control(path) != parameters_value
    ):
        raise ForgeError('Workspace inputs changed during inspection')
    final = current_platform_snapshot(snapshot)
    if final['digests']['snapshot'] != snapshot['digests']['snapshot']:
        return {
            'status': 'stale',
            'diagnostics': [
                {'rule': 'FL-10', 'detail': 'Platform changed during flow inspection'}
            ],
        }
    if (
        load_workspace_control(root)[1] != value
        or any(
            content_digest(table_identity(read_control(root / p))) != digest
            for p, digest in controls.items()
        )
        or path
        and read_control(path) != parameters_value
    ):
        raise ForgeError('Workspace inputs changed before report publication')
    for name, sha in report['binding']['sources'].items():
        if source_digest(relative_path(root, name)) != sha:
            raise ForgeError('Candidate source changed before report publication')
    for binding_item in report['binding'].get('resources', {}).values():
        if binding_item['kind'] in {'config', 'file'} and hashlib.sha256(read_bounded(relative_path(root, binding_item['path']), binding_item.get('max_bytes', 1024**2))).hexdigest() != binding_item['sha256']:
            raise ForgeError('Declared resource changed before report publication')
    report.pop('digest', None)
    report['digest'] = content_digest(report)
    if save:
        with control_lock(root):
            index.initialize_if_empty(root)
            directory = root / '.forge/inspections'
            no_symlinks(directory)
            directory.mkdir(exist_ok=True)
            target = directory / (report['digest'] + '.json')
            marker = index.begin(root, 'report', report['digest'])
            interrupted = False
            try:
                if not target.exists():
                    raw = bounded_json(report, 8 * 1024**2)
                    if shutil.disk_usage(root).free < 2 * len(raw) + 8 * 1024**2:
                        raise ForgeError('Insufficient disk headroom for the report')
                    write_control(target, report, create=True)
            except BaseException as exc:
                interrupted = not isinstance(exc, Exception)
                raise
            finally:
                if not interrupted:
                    publish_report_index(root, marker)
    return report


def inspect_variant(root, control, entry, parameters, catalog, *, table_resolver, limits=None,
                    exclude=(), table_describer=None):
    """Produce the sole native report used by both authoring and local run preparation."""
    from demiflow.forge.flow_check import FlowChecker

    args, tables, targets, controls = resolve_arguments(
        root, control, parameters, table_resolver=table_resolver, table_describer=table_describer)
    def resources(tree, references, bindings):
        return resolve_flow_resources(root, tree, references, bindings, control=control)
    report = FlowChecker(root, catalog, tables, targets, limits=limits, exclude=exclude,
                         resource_resolver=resources).inspect(entry, args)
    report['binding'].update(controls=controls, parameters=parameters)
    return report


def inspect_flow(root, entry, *, table_resolver, params, dependencies, save=True, limits=None, shared_sources=None):
    """Inspect and publish one flow variant; `dependencies` is the caller's current project dependency binding or None."""
    root, value, snapshot = load_workspace(root)
    snapshot = current_platform_snapshot(snapshot)
    path = validate_parameter_path(root, params) if isinstance(params, str) else None
    parameters = read_control(path) if path else params
    report = inspect_variant(root, value, entry, parameters, snapshot['catalog'],
                             table_resolver=table_resolver, limits=limits)
    report['binding']['parameter_path'] = str(path.relative_to(root)) if path else None
    if shared_sources:
        report['binding']['shared_sources'] = shared_sources
    if dependencies is not None:
        report['binding']['project_dependencies'] = dependencies['digest']
    return publish_inspection(root, value, snapshot, report, save=save)


def verify_declared_entry(root, control, entry):
    """Confirm that a native flow entry is declared in workspace.json and resolves to a function."""
    import ast
    if entry not in (control.get('entries') or {}):
        raise ForgeError('Native entry must be declared by this project')
    target, symbol = validate_entry(root, entry)
    raw = read_bounded(target, 4 * 1024**2)
    try:
        tree = ast.parse(raw.decode('utf-8'), filename=str(target))
    except (SyntaxError, UnicodeDecodeError, RecursionError) as exc:
        raise ForgeError('Native entry source cannot be parsed') from exc
    if not any(isinstance(node, ast.FunctionDef) and node.name == symbol for node in tree.body):
        raise ForgeError('Native entry function not found in declared source')
    return target, symbol


def report_status(root, digest, *, table_resolver, platform_check=True, dependency_binding=None):
    """Verify a published report; `dependency_binding` returns the caller's live project dependency binding."""
    from demiflow.errors import DemiflowError
    from demiflow.lance.preview import describe_table

    root, value, _ = load_workspace(root)
    report = load_report(root, digest)
    binding = report['binding']
    reasons, checks = [], []
    complete = True
    total = 0

    def check(kind, subject, read, expected, reason, unavailable_reason=None):
        nonlocal complete, total
        total += 1
        try:
            actual = read()
            outcome = 'match' if actual == expected else 'mismatch'
            code = 'matches' if outcome == 'match' else 'content_differs'
        except (OSError, ValueError, RuntimeError, DemiflowError):
            outcome, code, complete = 'unavailable', 'cannot_verify', False
        if outcome != 'match':
            reasons.append(unavailable_reason if outcome == 'unavailable' and unavailable_reason else reason)
        if len(checks) < 256:
            checks.append(dict(kind=kind, subject=subject, outcome=outcome, reason_code=code))

    if dependency_binding is not None and 'project_dependencies' in binding:
        def current_dependency_digest():
            live = dependency_binding()
            return live['digest'] if live else None

        check('dependency', 'project_dependencies', current_dependency_digest, binding['project_dependencies'],
              'project_dependencies_changed', 'project_dependencies_unverifiable')

    if report['format'] != 'demiflow_forge_flow_inspection_v3':
        reasons.append('historical_contract_read_only')
        complete = False
    for resource in binding.get('resources', {}).values():
        if resource['kind'] in {'config', 'file'}:
            check('resource', resource['path'],
                  lambda r=resource: hashlib.sha256(read_bounded(relative_path(root, r['path']), r.get('max_bytes', 1024**2))).hexdigest(),
                  resource['sha256'], 'resource_changed:' + resource['path'])
    check('workspace', 'root', lambda: str(root), binding.get('root'), 'workspace_root_changed')
    current_policy = workspace_policy(value, binding) if report['format'] == 'demiflow_forge_flow_inspection_v3' else value
    original_policy = binding.get('workspace_policy')
    if type(original_policy) is dict:
        if content_digest(original_policy) != binding['workspace']:
            raise ForgeError('Original workspace policy digest differs', code='conflict')
        current_policy = {**current_policy, 'platform': original_policy.get('platform')}
    check('workspace', 'policy', lambda: content_digest(current_policy), binding['workspace'], 'workspace_changed')
    for path, sha in binding['sources'].items():
        check('source', path, lambda p=path: source_digest(relative_path(root, p)),
              sha, 'source_changed:' + path)
    for path, sha in binding['controls'].items():
        def read_binding(p=path):
            control = read_control(relative_path(root, p))
            return content_digest(table_identity(control) if p.startswith('tables/') else control)
        check('table_binding', path, read_binding, sha, 'table_binding_changed:' + path)
    for alias, table in binding['tables'].items():
        if isinstance(table.get('reference'), dict) and table['reference'].get('format') == 'demiflow_forge_table_uri_v1':
            def read_table(t=table):
                metadata = describe_table(Path(t['uri']), t['version'])
                return [t['uri'], metadata['schema_hash'], metadata['version']]
        else:
            def read_table(a=alias):
                _, ref, uri = table_resolver(root, value, a)
                metadata = describe_table(uri, ref.lance_version)
                return [str(uri), metadata['schema_hash'], metadata['version']]
        check('table', alias, read_table, [table['uri'], table['schema_hash'], table['version']],
              'table_identity_changed:' + alias, 'table_unavailable:' + alias)
    path = binding['parameter_path']
    if path:
        check('parameters', path, lambda: read_control(relative_path(root, path)), binding['parameters'], 'parameters_changed')
    provenance = check_snapshot(root / value['platform']['path']) if platform_check else None
    return dict(status='stale' if reasons else report['status'], report=report, changes=reasons,
                platform_checked=platform_check, platform_provenance=provenance,
                verification=dict(complete=complete, checks=checks, check_count=total, truncated=total > len(checks)))


def register_workflow(root, path, *, authorize=None):
    """Validate and register a workflows/*.json file in workspace.json['workflows']."""
    from demiflow.forge.workflow import (
        MAX_WORKFLOW_BYTES, MAX_WORKFLOWS_PER_PROJECT, validate_workflow, validate_workflow_path,
    )
    root, value = load_workspace_control(root)
    if value['format'] != FORMAT_V3:
        raise ForgeError('Workflow registration requires a v3 project', code='invalid_request')
    target = validate_workflow_path(root, path)
    rel = target.relative_to(root).as_posix()
    spec = validate_workflow(root, rel, control=value)
    if spec['status'] != 'passed':
        detail = '; '.join(item['detail'][:256] for item in spec['diagnostics'][:4])
        raise ForgeError('Workflow registration requires a valid workflow definition: ' + detail,
                         code='operation_rejected')
    manifest = root / 'workspace.json'
    with control_lock(root):
        if authorize is not None:
            authorize()
        _, current = load_workspace_control(root)
        try:
            raw = read_bounded(validate_workflow_path(root, rel), MAX_WORKFLOW_BYTES)
        except (OSError, ValueError) as exc:
            raise ForgeError('Workflow changed before registration', code='inputs_changed') from exc
        if current != value or hashlib.sha256(raw).hexdigest() != spec['digest']:
            raise ForgeError('Project declaration or workflow changed before registration', code='inputs_changed')
        existing = list(current.get('workflows') or ())
        already = rel in existing
        if not already:
            if len(existing) >= MAX_WORKFLOWS_PER_PROJECT:
                raise ForgeError('Registered workflow count exceeds the project limit', code='resource_limit')
            expected = content_digest(current)
            current['workflows'] = [*existing, rel]
            bounded_json(current, 1024**2)
            save_workspace_control(root, current, expected=expected)
        return dict(
            status='unchanged' if already else 'registered',
            role='workflow',
            root=str(root),
            path=rel,
            name=spec['name'],
            registered=True,
            workflow_digest=spec['digest'],
            manifest_sha256=hashlib.sha256(read_bounded(manifest, 1024**2)).hexdigest(),
            diagnostics=[],
        )


def workflow_selectors(root, value, entry):
    """Declared workflow nodes running ``entry`` of this project: (workflow path, node id, params as written)."""
    from demiflow.forge.workflow import load_workflow
    found = []
    for rel in value.get('workflows') or ():
        try:
            _, document, _ = load_workflow(root, rel)
        except (OSError, ValueError):
            continue  # an unreadable workflow is reported by its own check
        nodes = document.get('nodes')
        for node in nodes if type(nodes) is list else ():
            if type(node) is dict and node.get('project', 'self') == 'self' and node.get('entry') == entry:
                found.append((rel, node.get('id'), node.get('params')))
    return found


def single_binding(root, entry):
    """The only parameter file of a registered entry: what a rebind without the old file replaces."""
    _, value = load_workspace_control(root)
    bound = (value.get('entries') or {}).get(entry)
    if bound is None:
        raise ForgeError(f'Entry is not registered in workspace.json: {entry}', code='not_found')
    if len(bound) != 1:
        raise ForgeError(f'{entry} has several parameter files; name the one to replace: ' + ', '.join(bound),
                         code='invalid_request')
    return bound[0]


def unregister_flow(root, entry, *, params=None, authorize=None):
    """Remove one parameter file from a registered entry, or the entry with all of them.

    Removing an entry's last parameter file removes the entry. The files themselves stay; a pair that a declared
    workflow node still runs is kept.
    """
    root, value = load_workspace_control(root)
    if value['format'] != FORMAT_V3:
        raise ForgeError('Flow registration requires a v3 project', code='invalid_request')
    validate_entry(root, entry)
    bound = list((value.get('entries') or {}).get(entry) or ())
    if not bound:
        raise ForgeError(f'Entry is not registered in workspace.json: {entry}', code='not_found')
    if params is not None and params not in bound:
        raise ForgeError(f'{params} is not a parameter file of {entry}; registered: ' + ', '.join(bound),
                         code='not_found')
    remaining = [] if params is None else [p for p in bound if p != params]
    for workflow, node, written in workflow_selectors(root, value, entry):
        if not remaining or written == params or (written is None and len(remaining) != 1):
            raise ForgeError(f'Workflow {workflow} node {node} still runs {entry}'
                             + (f' with {written}' if written else '') + '; change the workflow first.',
                             code='conflict')
    manifest = root / 'workspace.json'
    with control_lock(root):
        if authorize is not None:
            authorize()
        if load_workspace_control(root)[1] != value:
            raise ForgeError('Project declaration changed before the registration change', code='inputs_changed')
        expected = content_digest(value)
        if remaining:
            value['entries'][entry] = remaining
        else:
            del value['entries'][entry]
        save_workspace_control(root, value, expected=expected)
    return dict(status='updated' if remaining else 'unregistered', role='flow', root=str(root), entry=entry,
                removed=bound if params is None else [params], bound=remaining, registered=bool(remaining),
                manifest_sha256=hashlib.sha256(read_bounded(manifest, 1024**2)).hexdigest(), diagnostics=[])


_STANDARD_PROJECT_DIRS = frozenset({
    'flows', 'operators', 'prompts', 'configs', 'workflows', 'data', 'logs', 'tests', 'docs',
})
_MOVE_DEST_DIRS = frozenset({
    'flows', 'operators', 'prompts', 'configs', 'workflows', 'tests', 'docs',
})
_PROTECTED_TOP_DIRS = frozenset({'.forge', '.git', '.venv', 'runs', 'data', 'logs', 'packages'})
_PROTECTED_ROOT_FILES = frozenset({'workspace.json', 'AGENTS.md', 'PIPELINE_SPEC.md', 'README.md'})
_PROTECTED_DATA_SUFFIXES = frozenset({'.lance', '.parquet', '.arrow', '.db', '.sqlite', '.sqlite3', '.ipynb'})


def _registered_control_paths(root: Path) -> set[str]:
    try:
        _, value = load_workspace_control(root)
    except Exception:
        return set()
    entries = value.get('entries') or {}
    used = {e.partition(':')[0] for e in entries}
    for plist in entries.values():
        used.update(plist)
    for wf in value.get('workflows') or ():
        used.add(wf)
    return used


def _validate_tree_mutable(root: Path, rel: str, target: Path, *, allow_ipynb_move: bool, registered: set[str]):
    parts = Path(rel).parts
    if not parts or any(p.startswith('.') for p in parts):
        raise ForgeError(f'Protected or hidden path cannot be modified: {rel}', code='operation_rejected')
    top = parts[0]
    if top in _PROTECTED_TOP_DIRS or top in ASSET_DIRS:
        raise ForgeError(f'Protected project directory cannot be modified: {rel}', code='operation_rejected')
    if len(parts) == 1 and top in _PROTECTED_ROOT_FILES:
        raise ForgeError(f'Protected root file cannot be modified: {rel}', code='operation_rejected')
    if rel in registered:
        raise ForgeError(f'Registered entry or bound parameter cannot be moved/removed directly: {rel}', code='conflict')
    if target.is_symlink():
        raise ForgeError(f'Symbolic link cannot be moved/removed: {rel}', code='operation_rejected')
    if target.is_file():
        suf = target.suffix.lower()
        if suf in _PROTECTED_DATA_SUFFIXES and not (allow_ipynb_move and suf == '.ipynb'):
            raise ForgeError(f'Protected data file cannot be deleted: {rel}', code='operation_rejected')
        return
    if target.is_dir():
        count = 0
        stack = [target]
        while stack:
            cur = stack.pop()
            for child in cur.iterdir():
                count += 1
                if count > 4096:
                    raise ForgeError(f'Directory tree exceeds modification budget: {rel}', code='resource_limit')
                if child.is_symlink():
                    raise ForgeError(f'Directory contains symbolic link: {rel}', code='operation_rejected')
                child_rel = child.relative_to(root).as_posix()
                if child_rel in registered:
                    raise ForgeError(f'Directory contains registered entry or parameter: {child_rel}', code='conflict')
                suf = child.suffix.lower()
                if suf in _PROTECTED_DATA_SUFFIXES and not (allow_ipynb_move and suf == '.ipynb'):
                    raise ForgeError(f'Directory contains protected data file: {child_rel}', code='operation_rejected')
                if child.is_dir():
                    stack.append(child)


def run_project_layout(project_root, arguments, *, allowed_roots=None, denied_paths=()):
    """Execute controlled project layout & manifest operations (CLI and sandbox control channel)."""
    from demiflow.forge.io import atomic_write_text

    if type(arguments) is not dict:
        raise ForgeError('Invalid project layout arguments', code='invalid_request')
    action = arguments.get('action')
    root = Path(project_root).absolute()
    if action == 'ensure_dirs':
        dirs = arguments.get('dirs')
        if not isinstance(dirs, list) or not dirs or len(dirs) > 16:
            raise ForgeError('ensure_dirs requires a non-empty list of standard directory names', code='invalid_request')
        created, existing = [], []
        for item in dirs:
            if not isinstance(item, str) or item not in (_STANDARD_PROJECT_DIRS | set(ASSET_DIRS)):
                raise ForgeError(f'Directory not in standard Forge layout: {item!r}', code='invalid_request')
            target = safe_path(root, item, missing=True)
            if target.exists():
                if not target.is_dir():
                    raise ForgeError(f'Path exists and is not a directory: {item}', code='conflict')
                existing.append(item)
            else:
                ensure_directory(target)
                created.append(item)
        return dict(status='ok', action='ensure_dirs', created=created, existing=existing)
    if action == 'register_workflow':
        wf_path = arguments.get('path')
        if not isinstance(wf_path, str) or not wf_path:
            raise ForgeError('register_workflow requires path (e.g. workflows/demo.json)', code='invalid_request')
        return register_workflow(root, wf_path)
    if action == 'unregister_flow':
        entry = arguments.get('entry')
        params = arguments.get('params')
        if not isinstance(entry, str) or not entry or (params is not None and not isinstance(params, str)):
            raise ForgeError('unregister_flow requires entry and an optional params path', code='invalid_request')
        return unregister_flow(root, entry, params=params)
    if action == 'move_path':
        src_raw = arguments.get('src')
        dst_raw = arguments.get('dst')
        if not isinstance(src_raw, str) or not src_raw or not isinstance(dst_raw, str) or not dst_raw:
            raise ForgeError('move_path requires non-empty relative src and dst paths', code='invalid_request')
        src_path = safe_path(root, src_raw, missing=False)
        dst_path = safe_path(root, dst_raw, missing=True)
        src_rel = src_path.relative_to(root).as_posix()
        dst_rel = dst_path.relative_to(root).as_posix()
        src_parts = Path(src_rel).parts
        dst_parts = Path(dst_rel).parts
        allowed_dest = _MOVE_DEST_DIRS | set(ASSET_DIRS)
        if len(dst_parts) < 2 or dst_parts[0] not in allowed_dest or any(p.startswith('.') for p in dst_parts):
            raise ForgeError(f'move_path destination must be inside a standard role directory: {dst_rel}', code='invalid_request')
        if src_parts and src_parts[0] in ASSET_DIRS:
            raise ForgeError(f'Files already inside {src_parts[0]}/ cannot be moved out: {src_rel}', code='operation_rejected')
        has_nb = src_path.suffix.lower() == '.ipynb' or (
            src_path.is_dir() and any(p.suffix.lower() == '.ipynb' for p in src_path.rglob('*.ipynb'))
        )
        if has_nb and dst_parts[0] != 'notebooks':
            raise ForgeError(f'ipynb files may only be moved into notebooks/: {src_rel} -> {dst_rel}', code='operation_rejected')
        if dst_path.exists() or dst_path.is_symlink():
            raise ForgeError(f'move_path destination already exists: {dst_rel}', code='conflict')
        if src_path == dst_path or src_path in dst_path.parents:
            raise ForgeError('move_path source and destination overlap', code='invalid_request')
        with control_lock(root):
            registered = _registered_control_paths(root)
            _validate_tree_mutable(root, src_rel, src_path, allow_ipynb_move=True, registered=registered)
            ensure_directory(dst_path.parent)
            shutil.move(str(src_path), str(dst_path))
        return dict(status='moved', src=src_rel, dst=dst_rel)
    if action == 'remove_path':
        raw_paths = arguments.get('paths')
        if not isinstance(raw_paths, list) or not raw_paths or len(raw_paths) > 64:
            raise ForgeError('remove_path requires a non-empty list of 1..64 relative paths', code='invalid_request')
        targets = []
        for item in raw_paths:
            if not isinstance(item, str) or not item:
                raise ForgeError('remove_path entries must be non-empty relative path strings', code='invalid_request')
            target = safe_path(root, item, missing=False)
            targets.append((target.relative_to(root).as_posix(), target))
        removed = []
        with control_lock(root):
            registered = _registered_control_paths(root)
            for rel, target in targets:
                _validate_tree_mutable(root, rel, target, allow_ipynb_move=False, registered=registered)
            for rel, target in targets:
                if target.is_dir():
                    shutil.rmtree(target)
                elif target.exists():
                    target.unlink()
                removed.append(rel)
        return dict(status='removed', removed=removed)
    if action == 'sync_env_example':
        extra = arguments.get('variables')
        names = set(declared_prompt_env_names(root))
        if extra is not None:
            if not isinstance(extra, list) or len(extra) > 64:
                raise ForgeError('sync_env_example variables must be a list of at most 64 env variable names', code='invalid_request')
            for item in extra:
                if not isinstance(item, str) or not re.fullmatch(r'[A-Z_][A-Z0-9_]{0,127}', item.strip()):
                    raise ForgeError(f'Invalid environment variable name: {item!r}', code='invalid_request')
                names.add(item.strip())
        example_path = root / '.env.example'
        if example_path.is_symlink():
            raise ForgeError('.env.example must be a regular file, not a symlink', code='operation_rejected')
        if example_path.is_file():
            names.update(load_project_env(root, filename='.env.example', allow_empty=True).keys())
        sorted_names = sorted(names)
        lines = [
            '# Project runtime environment template (copy to .env locally; never commit real secrets)',
            *(f'{name}=' for name in sorted_names),
        ]
        content = '\n'.join(lines) + '\n'
        with control_lock(root):
            atomic_write_text(example_path, content)
            gi_updated = ensure_gitignore_env(root)
        return dict(status='synced', path='.env.example', variables=sorted_names, gitignore_updated=gi_updated)
    if action == 'slim_manifest':
        return slim_project_manifest(root)
    raise ForgeError('Unsupported project layout action', code='invalid_request')
