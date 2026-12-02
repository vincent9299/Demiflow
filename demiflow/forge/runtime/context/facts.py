"""Shared project, input-table, dependency, rule, and SDK context facts (`runtime.context.facts`).

Zero upward imports into `pipeline_check`, `development`, `project_rules`, or `workbench`.
"""
from __future__ import annotations

import ast
from hashlib import sha256
import json
from pathlib import Path
from typing import Any, Sequence

from demiflow.forge.io import no_symlinks
from demiflow.forge.platform import content_digest
from demiflow.forge.platform_environment import read_bounded
from demiflow.forge.project_io import relative_path
from demiflow.forge.schema import ForgeError, canonical
from .session_update import CHANGES_RESOURCE, platform_changes, skill_text
from .rules_meta import GUIDE_DIGEST, GUIDE_RESOURCE, ROLE_DIRS, ROLE_TOPICS, RULES_ID, TOPICS, guidance
from .sdk import (
    api_markdown,
    build_reference,
    discover_project_sdk_symbols,
    flow_api_summaries,
    module_symbol_index,
    normalize_api_selectors,
    sdk_identity,
    select_apis,
)

CONTEXT_BYTES = 64 * 1024
SOURCE_LIMIT = 32
FILE_BYTES = 256 * 1024
SECTION_TOPICS = ('sdk', 'rules', 'files', 'changes', 'skill')
CONTEXT_TOPICS = (*SECTION_TOPICS, *TOPICS)


def _first_doc_line(doc, limit=120):
    if not isinstance(doc, str):
        return ''
    for line in doc.splitlines():
        clean = line.strip()
        if clean:
            return clean[:limit]
    return ''


def flow_summary(root, entry, excluded):
    rel, _, symbol = entry.partition(':')
    if not rel or _hidden(rel, excluded):
        return {}
    try:
        raw = read_bounded(relative_path(root, rel), FILE_BYTES)
        tree = ast.parse(raw.decode('utf-8'), filename=rel)
    except (OSError, ValueError, SyntaxError, RecursionError):
        return {}
    mod_doc = _first_doc_line(ast.get_docstring(tree))
    fn = next((node for node in tree.body
               if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == symbol), None)
    fn_doc = _first_doc_line(ast.get_docstring(fn)) if fn is not None else ''
    title = (fn_doc or mod_doc).rstrip('。.')
    info = {}
    if title:
        info['title'] = title
    if mod_doc and mod_doc.rstrip('。.') != title:
        info['summary'] = mod_doc
    return info


def _sample(items, budget):
    selected = []
    for item in items:
        budget -= len(canonical(item)) + 1
        if budget < 0 or len(selected) == 64:
            break
        selected.append(item)
    return {'total': len(items), 'items': selected}


def _hidden(name, excluded):
    parts = Path(name).parts
    return (any(part.startswith('.') or part == '__pycache__' for part in parts)
            or any(name == item or name.startswith(item + '/') for item in excluded))


def _direct_references(tree, symbol, filename, target_paths):
    """Return source evidence for direct lexical references in one registered function."""
    function = next((node for node in tree.body if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
                     and node.name == symbol), None)
    if function is None:
        return []
    names = {node.id for node in ast.walk(function) if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load)}
    literals = {node.value for node in ast.walk(function)
                if isinstance(node, ast.Constant) and isinstance(node.value, str)}
    imported = set()
    for node in [*tree.body, *ast.walk(function)]:
        if isinstance(node, ast.Import):
            imported.update(alias.name for alias in node.names
                            if (alias.asname or alias.name.split('.')[0]) in names)
        elif isinstance(node, ast.ImportFrom):
            prefix = list(Path(filename).parent.parts)
            if node.level > len(prefix):
                continue
            prefix = prefix[:len(prefix) - node.level + 1] if node.level else []
            module = '.'.join([*prefix, *((node.module or '').split('.') if node.module else [])])
            for alias in node.names:
                if (alias.asname or alias.name) in names:
                    imported.add(module)
                    imported.add('.'.join(filter(None, (module, alias.name))))
    result = []
    for name in target_paths:
        module = Path(name).with_suffix('').as_posix().replace('/', '.')
        if name in literals or (name.endswith('.py') and module in imported):
            result.append(name)
    return result


def _targets(root, entries, paths, coverage, diagnostics):
    selected = {entry for entry, configs in entries.items()
                if entry.partition(':')[0] in paths or any(name in configs for name in paths)}
    resources = [name for name in paths if name.split('/')[0] in ('operators', 'prompts')]
    consumers = []
    if resources:
        modules = {}
        for entry in entries:
            filename, _, symbol = entry.partition(':')
            modules.setdefault(filename, []).append((entry, symbol))
        remaining = 2 * 1024**2
        for index, (filename, symbols) in enumerate(modules.items()):
            if index >= SOURCE_LIMIT or remaining <= 0:
                message = '入口模块引用扫描达到上限'
                diagnostics.append(dict(code='resource_limit', path=filename, detail=message))
                coverage['unverified'].append(message)
                break
            try:
                raw = read_bounded(relative_path(root, filename), min(FILE_BYTES, remaining))
                remaining -= len(raw)
                tree = ast.parse(raw, filename)
            except (OSError, ValueError, SyntaxError, RecursionError) as exc:
                message = '无法读取入口模块的静态引用：' + filename
                diagnostics.append(dict(code=getattr(exc, 'code', 'source_unavailable'), path=filename,
                                        detail=message + ' · ' + str(exc)))
                coverage['unverified'].append(message)
                continue
            digest = sha256(raw).hexdigest()
            for entry, symbol in symbols:
                for name in _direct_references(tree, symbol, filename, resources):
                    consumers.append(dict(path=name, entry=entry, evidence='direct_source_reference',
                                          source_sha256=digest))
                    selected.add(entry)
        coverage['unverified'].append('间接引用和动态调用需结合目标源码及入口检查核实')
    return dict(paths=list(paths), entries=sorted(selected),
                parameter_paths=sorted({p for e in selected for p in entries[e]}), known_consumers=consumers)


def _project_sources(root, requested, excluded, coverage, diagnostics):
    selected = list(requested)
    if 'README.md' not in selected and not _hidden('README.md', excluded):
        readme = no_symlinks(root / 'README.md')
        if readme.is_file() and readme.stat().st_size <= 8192:
            selected.append('README.md')
    rows = []
    for name in selected:
        try:
            raw = read_bounded(relative_path(root, name), FILE_BYTES)
            text = raw.decode('utf8')
            excerpt = raw[:2048].decode('utf8', 'ignore')
            rows.append(dict(origin='project', path=name, sha256=sha256(raw).hexdigest(),
                             excerpt=excerpt, range=[0, len(excerpt.encode())]))
            coverage['checked'].append(name)
            if len(excerpt) < len(text):
                coverage['unverified'].append('正文仅节选：' + name)
        except (OSError, ValueError) as exc:
            coverage['unverified'].append(name)
            if name in requested:
                diagnostics.append(dict(code='source_unavailable', path=name, detail=str(exc)))
    return rows


def _runtime_environment(data):
    env = {}
    if isinstance(data.get('execution_mode'), str):
        env['execution_mode'] = data['execution_mode']
    if isinstance(data.get('write_policy'), str):
        env['write_policy'] = data['write_policy']
    py = data.get('python')
    env['python'] = py if isinstance(py, str) and py else None
    writes = data.get('writes')
    if isinstance(writes, list):
        env['writes'] = [str(item) for item in writes[:64]]
        if len(writes) > 64:
            env['writes_total'] = len(writes)
    if isinstance(data.get('shared_sources'), list):
        env['shared_sources'] = [str(item) for item in data['shared_sources'][:32]]
    if isinstance(data.get('input_access'), bool):
        env['input_access'] = data['input_access']
    if isinstance(data.get('dev_network'), bool):
        env['dev_network'] = data['dev_network']
    return env


def _within_any(target: Path, roots: Sequence[Path]) -> bool:
    for base in roots:
        if target == base or base in target.parents:
            return True
    return False


def _inspect_lance_contract(target: Path, version: int | None) -> dict[str, Any] | None:
    """Read bounded Lance table schema & row_count metadata without decoding row payloads."""
    try:
        no_symlinks(target)
        if not target.is_dir():
            return None
        versions_dir = target / '_versions'
        if versions_dir.exists():
            no_symlinks(versions_dir)
        from demiflow.lance.storage import open_lance_dataset
        ds = open_lance_dataset(str(target), version, index_cache_size_bytes=0, metadata_cache_size_bytes=512 * 1024)
        cols = [
            {'name': f.name, 'type': str(f.type)[:64], 'nullable': bool(f.nullable)}
            for f in list(ds.schema)[:24]
        ]
        info: dict[str, Any] = {
            'version': int(ds.version),
            'row_count': int(ds.count_rows()),
            'columns': cols,
        }
        if len(ds.schema) > 24:
            info['columns_truncated'] = True
        return info
    except Exception:
        return None


def collect_input_table_facts(
    root: Path,
    entries: dict[str, list[str]],
    config_files: Sequence[str],
    *,
    excluded=(),
    allowed_roots=None,
    denied_paths=(),
) -> dict[str, Any]:
    """Collect bounded fixed input-table contracts from parameter configs and legacy tables/*.json."""
    from demiflow.forge.project_bindings import declared_table_uris, resolve_table_uri

    root_resolved = root.resolve() if root.exists() else root.absolute()
    denied_resolved = tuple(
        q for p in (denied_paths or ())
        for q in (Path(p).absolute(), Path(p).resolve() if Path(p).exists() else Path(p).absolute())
    )
    allowed_resolved = (
        tuple(
            dict.fromkeys((
                root_resolved,
                *(Path(p).resolve() if Path(p).exists() else Path(p).absolute() for p in allowed_roots),
            ))
        )
        if allowed_roots is not None
        else None
    )

    candidate_configs: list[str] = []
    for plist in entries.values():
        for rel in plist:
            if not _hidden(rel, excluded) and rel not in candidate_configs:
                candidate_configs.append(rel)
    for rel in config_files:
        if rel.endswith('.json') and not _hidden(rel, excluded) and rel not in candidate_configs:
            candidate_configs.append(rel)
            if len(candidate_configs) >= 32:
                break

    rows: list[dict[str, Any]] = []
    seen_tables: set[tuple[str, int | None]] = set()
    inspected_physical = 0

    for cfg_rel in candidate_configs[:32]:
        try:
            raw = read_bounded(relative_path(root, cfg_rel), 65536)
            doc = json.loads(raw.decode('utf-8'))
        except Exception:
            continue
        if not isinstance(doc, dict):
            continue
        try:
            declared = list(declared_table_uris(doc))
        except Exception:
            continue
        for pointer, raw_uri, pinned_ver in declared[:16]:
            try:
                target, ver = resolve_table_uri(root, raw_uri, pinned_ver)
            except Exception:
                continue
            is_local = False
            try:
                rel_uri = target.relative_to(root.absolute()).as_posix()
                is_local = True
            except ValueError:
                rel_uri = ''
            if is_local and _hidden(rel_uri, excluded):
                continue

            target_check = target.resolve() if target.exists() else target.absolute()
            if _within_any(target_check, denied_resolved):
                continue
            if not is_local and allowed_resolved is not None and not _within_any(target_check, allowed_resolved):
                redacted_uri = f'<external>/{target.name}'
                key = (redacted_uri, ver)
                if key not in seen_tables:
                    seen_tables.add(key)
                    rows.append({
                        'uri': redacted_uri,
                        'pinned_version': ver,
                        'source': f'{cfg_rel}#{pointer}',
                        'status': 'outside_read_scope',
                    })
                continue

            display_uri = rel_uri if is_local else str(target)
            key = (display_uri, ver)
            if key in seen_tables:
                continue
            seen_tables.add(key)

            item: dict[str, Any] = {
                'uri': display_uri,
                'pinned_version': ver,
                'source': f'{cfg_rel}#{pointer}',
                'status': 'missing',
            }
            if target.is_dir() and inspected_physical < 8:
                inspected_physical += 1
                meta = _inspect_lance_contract(target, ver)
                if meta is not None:
                    item.update(meta, status='ready')
                else:
                    item['status'] = 'unverified'
            elif target.is_dir():
                item['status'] = 'available'
            rows.append(item)
            if len(rows) >= 24:
                break
        if len(rows) >= 24:
            break

    return _sample(rows, 4 * 1024)


def build_context(
    root,
    *,
    paths=(),
    topic=None,
    api=None,
    apis=None,
    sources=(),
    reference=None,
    exclude=(),
    python=None,
    allowed_roots=None,
    denied_paths=(),
    runtime_config=None,
):
    """Collect bounded context facts; a caller inside a sandbox passes that sandbox's `runtime_config` binding,
    whose read scope then applies and whose execution facts are reported."""
    from demiflow.forge.project import discover_project_sources, load_project
    from demiflow.forge.runtime.env import inspect_dependencies, redact_dependency_urls
    from demiflow.forge.workflow import discover_workflows

    root = Path(root).absolute()
    if '..' in root.parts:
        raise ForgeError('Project root must be normalized', code='invalid_request')
    no_symlinks(root)
    runtime = runtime_config or {}
    if runtime:
        allowed_roots = runtime.get('allowed_read_roots')
        denied_paths = (*denied_paths, *(runtime.get('denied_paths') or ()))
    if (root.exists() and not root.is_dir()) or (not root.exists() and not root.parent.is_dir()):
        raise ForgeError('Select a project directory or an existing parent', code='invalid_request')
    if len(paths) + len(sources) > SOURCE_LIMIT - 3:
        raise ForgeError('Selected paths exceed context budget', code='resource_limit')
    paths, sources, excluded = tuple(dict.fromkeys(paths)), tuple(dict.fromkeys(sources)), tuple(exclude)
    for name in (*paths, *sources):
        if not isinstance(name, str):
            raise ForgeError('Select a project-relative text path', code='invalid_request')
        if _hidden(name, excluded):
            raise ForgeError('Selected project path is protected', code='operation_rejected')
        relative_path(root, name)
    if topic is not None and topic not in CONTEXT_TOPICS:
        raise ForgeError(
            f'Unknown context topic: {topic}. Choose one of: {", ".join(CONTEXT_TOPICS)}',
            code='invalid_request',
        )

    selectors = normalize_api_selectors(api=api, apis=apis)
    if not selectors:
        view_api = None
    elif len(selectors) == 1 and apis is None and isinstance(api, str) and ',' not in api:
        view_api = selectors[0]
    else:
        view_api = list(selectors)

    chosen = {topic} if topic in TOPICS else set()
    chosen.update(ROLE_TOPICS[name.split('/')[0]] for name in paths if name.split('/')[0] in ROLE_TOPICS)
    rules, notes = guidance(topics=chosen)
    coverage = dict(checked=[], unverified=[])
    diagnostics = []
    result = dict(
        status='ready',
        root=str(root),
        diagnostics=diagnostics,
        coverage=coverage,
        rules=rules,
        rules_id=RULES_ID,
        guidance=notes,
        topics=list(CONTEXT_TOPICS),
        view=dict(topic=topic, api=view_api, has_paths=bool(paths), has_sources=bool(sources)),
        sdk=dict(sdk_revision=None, catalog_id=None, apis=[]),
    )
    if topic == 'changes':
        result['changes'] = platform_changes()
    elif topic == 'skill':
        result['skill'] = skill_text()
    try:
        if reference is None:
            reference = build_reference()
        elif (content_digest(reference['catalog']) != reference['catalog_id']
              or sdk_identity(reference['catalog']) != reference['sdk_revision']):
            raise ForgeError('Cached SDK identity differs from loaded sources', code='conflict')
        sdk_max = 28 * 1024 if len(selectors) > 1 else 20 * 1024
        unresolved = []
        sdk_payload = dict(
            sdk_revision=reference['sdk_revision'],
            catalog_id=reference['catalog_id'],
            apis=select_apis(reference, apis=selectors if selectors else None, maximum=sdk_max,
                             unresolved=unresolved),
        )
        if unresolved:
            sdk_payload['unresolved'] = [item['selector'] for item in unresolved]
            diagnostics.extend(dict(code='not_found', detail=item['detail']) for item in unresolved)
        if topic == 'sdk':
            sdk_payload['symbol_index'] = module_symbol_index(reference)
        result['sdk'] = sdk_payload
    except ForgeError as exc:
        if exc.code == 'invalid_request':
            raise
        diagnostics.append(dict(code=exc.code, detail=str(exc)))
        coverage['unverified'].append('SDK')

    result['sources'] = [dict(origin='forge', path=GUIDE_RESOURCE, sha256=GUIDE_DIGEST)]
    try:
        view = discover_project_sources(root, exclude=excluded)
    except ForgeError as exc:
        if exc.code != 'resource_limit':
            raise
        diagnostics.append(dict(code=exc.code, detail=str(exc)))
        coverage['unverified'].append('项目目录枚举未完成')
        unknown = dict(total=None, items=[])
        result.update(
            project=dict(state='unknown', name=root.name),
            registered_flows=unknown,
            workflows=dict(unknown),
            input_tables=dict(unknown),
            role_files={role: dict(unknown) for role in ROLE_DIRS},
            targets=dict(paths=list(paths), entries=[], parameter_paths=[], known_consumers=[]),
        )
    else:
        control = view['control']
        project = dict(state='uninitialized', name=root.name)
        if control is not None:
            project = dict(
                state='initialized',
                name=control['name'],
                id=control.get('id'),
                platform_digest=control.get('platform', {}).get('digest'),
            )
            if isinstance(control.get('locations'), dict) and control['locations']:
                project['locations'] = {
                    str(k): (dict(root=str(v.get('root', '')), writable=bool(v.get('writable', False)))
                             if isinstance(v, dict) else str(v))
                    for k, v in sorted(control['locations'].items())[:32]
                }
            raw = read_bounded(root / 'workspace.json', 1024**2)
            if load_project(root)[1] != control:
                raise ForgeError('Project declaration changed during discovery', code='conflict')
            result['sources'].append(dict(origin='project', path='workspace.json',
                                          sha256=sha256(raw).hexdigest()))
            coverage['checked'].append('workspace.json')
        entries = {key: [p for p in configs if not _hidden(p, excluded)]
                   for key, configs in sorted(view['entries'].items()) if not _hidden(key.split(':')[0], excluded)}
        workflow_paths = view['roles']['workflows']
        workflows = discover_workflows(root, control=control, paths=workflow_paths, exclude=excluded)
        workflow_summary = _sample([
            {key: row[key] for key in ('path', 'name', 'registered', 'status', 'node_count',
                                       'projects', 'involved_projects', 'unverified_projects')}
            for row in workflows], 6 * 1024)
        workflow_summary['total'] = len({p for p in (*workflow_paths, *((control or {}).get('workflows') or ()))
                                         if not _hidden(p, excluded)})
        input_tables = collect_input_table_facts(
            root,
            entries,
            view['roles'].get('configs', ()),
            excluded=excluded,
            allowed_roots=allowed_roots,
            denied_paths=denied_paths,
        )
        result.update(
            project=project,
            workflows=workflow_summary,
            input_tables=input_tables,
            registered_flows=_sample([dict(entry=key, parameters=values[:4], parameter_count=len(values),
                                           **flow_summary(root, key, excluded))
                                      for key, values in entries.items()], 8 * 1024),
            role_files={role: _sample([p for p in files if not _hidden(p, excluded)], 2 * 1024)
                        for role, files in view['roles'].items()},
            targets=_targets(root, entries, paths, coverage, diagnostics),
        )
    requested = tuple(dict.fromkeys([*sources, *(name for name in paths
                                                   if name != 'workspace.json' and (root / name).is_file())]))
    result['sources'].extend(_project_sources(root, requested, excluded, coverage, diagnostics))
    if runtime:
        result['environment'] = _runtime_environment(runtime)
    explicit_py = str(python).strip() if python is not None and str(python).strip() else None
    if explicit_py:
        result.setdefault('environment', {})['python'] = explicit_py
    try:
        eff_py = explicit_py or result.get('environment', {}).get('python')
        dep_info = inspect_dependencies(
            root,
            python=eff_py,
            allowed_roots=allowed_roots,
            denied_paths=denied_paths,
            check_imports=False,
            check_environment=True,
            allow_partial=True,
        )
        if dep_info['declared'] or dep_info['orphan_packages']:
            if dep_info['declaration_error']:
                diagnostics.append(dict(code='project_dependencies', path='pyproject.toml', detail=dep_info['declaration_error']))
            else:
                cfg = dep_info['config'] or {}
                result['project_dependencies'] = dict(
                    digest=dep_info['digest'],
                    python=eff_py,
                    requirements=[redact_dependency_urls(spec) for spec in cfg.get('requirements', ())],
                    packages={
                        name: {k: row[k] for k in ('source', 'file_count', 'bytes', 'tree_sha256')}
                        for name, row in sorted(dep_info['packages'].items())
                    },
                    missing_packages=[dict(name=m['name'], source=m['source'], path=m['path']) for m in dep_info['missing_packages']],
                    invalid_packages=[dict(name=m['name'], source=m['source'], detail=m['detail']) for m in dep_info['invalid_packages']],
                    orphan_packages=[m['path'] for m in dep_info['orphan_packages']],
                    missing_requirements=[dict(spec=redact_dependency_urls(m['spec']), code=m['code'])
                                          for m in dep_info['missing_requirements']],
                    shadowed_packages=[m['name'] for m in dep_info['shadowed_packages']],
                    environment_skipped=dep_info['environment_skipped'],
                )
    except (OSError, ValueError) as error:
        diagnostics.append(dict(code='project_dependencies', path='pyproject.toml', detail=str(error)))
    if topic == 'sdk' and not selectors and reference is not None and result['sdk'].get('apis'):
        headroom = CONTEXT_BYTES - len(canonical(result)) - 2048
        if headroom > 1024:
            used_symbols = discover_project_sdk_symbols(root, reference, exclude=excluded)
            if used_symbols:
                base_bytes = len(canonical(result['sdk']['apis']))
                extra_budget = min(max(headroom - 6 * 1024, headroom // 2), 14 * 1024)
                if extra_budget > 512:
                    result['sdk']['apis'] = select_apis(
                        reference, api=None, extra_apis=used_symbols,
                        maximum=max(20 * 1024, base_bytes + extra_budget),
                    )
                    headroom = CONTEXT_BYTES - len(canonical(result)) - 1024
            summary_budget = min(max(headroom, 0), 8 * 1024)
            if summary_budget > 256:
                summaries = flow_api_summaries(
                    reference,
                    exclude_ids={item['id'] for item in result['sdk']['apis']},
                    maximum=summary_budget,
                )
                if summaries:
                    result['sdk']['flow_api_summaries'] = summaries
    if diagnostics:
        result['status'] = 'incomplete'
    if len(canonical(result)) > CONTEXT_BYTES:
        raise ForgeError('Selected context exceeds 64 KiB; narrow the target', code='resource_limit')
    return result


def collect_project_facts(
    root: str | Path,
    *,
    python: str | Path | None = None,
    reference: dict[str, Any] | None = None,
    exclude: Sequence[str] = (),
    allowed_roots: Sequence[Path] | None = None,
    denied_paths: Sequence[Path] = (),
) -> dict[str, Any]:
    """Collect shared project, registered entry, input-table, dependency, and SDK facts."""
    return build_context(
        root,
        python=python,
        reference=reference,
        exclude=exclude,
        allowed_roots=allowed_roots,
        denied_paths=denied_paths,
    )


def render_context(result):
    view = result.get('view') or {}
    topic = view.get('topic')
    api = view.get('api')
    has_api = bool(api) if isinstance(api, (list, tuple)) else (api is not None)
    has_paths = bool(view.get('has_paths') or result.get('targets', {}).get('paths'))
    has_sources = bool(view.get('has_sources'))
    overview_only = topic is None and not has_api and not has_paths and not has_sources
    sdk = result['sdk']
    rows = []

    def append_project_header():
        rows.append('## 当前项目')
        rows.append(f"{result['project']['name']} · {result['root']} · {result['project']['state']}")
        dependencies = result.get('project_dependencies')
        if dependencies:
            if dependencies.get('python'):
                rows.append('项目 Python：' + dependencies['python'])
            if dependencies.get('packages'):
                rows.append('已就绪外部源码包（packages/ 或 local_ref，可直接 import）：' + '、'.join(sorted(dependencies['packages'])))
            if dependencies.get('missing_packages'):
                miss_items = [f"{m['name']}({m['source']})" for m in dependencies['missing_packages']]
                rows.append('缺失外部源码包：' + '、'.join(miss_items) + '（获取命令：demiflow forge dep vendor <包名> <来源目录> --root .）')
            if dependencies.get('invalid_packages'):
                inv_items = [f"{m['name']}: {m['detail']}" for m in dependencies['invalid_packages']]
                rows.append('异常外部源码包：' + '；'.join(inv_items))
            if dependencies.get('orphan_packages'):
                rows.append('packages/ 未声明孤儿条目：' + '、'.join(dependencies['orphan_packages']) + '（清理命令：demiflow forge dep remove <包名> --root .）')
            if dependencies.get('requirements'):
                rows.append('声明的 A 类环境包（[project].dependencies）：' + '、'.join(dependencies['requirements'][:32]))
            if dependencies.get('missing_requirements'):
                miss_reqs = [m['spec'] for m in dependencies['missing_requirements']]
                rows.append('缺失或版本不符的 A 类依赖：' + '、'.join(miss_reqs) + '（请由项目所有者在终端运行 demiflow forge dep install --root . --python <项目Python>）')
            if dependencies.get('shadowed_packages'):
                rows.append('B 类包名与环境已安装模块冲突：' + '、'.join(dependencies['shadowed_packages']))
            if dependencies.get('environment_skipped'):
                rows.append('提示：当前未传入项目 Python，已跳过 A 类环境版本核验。')
            rows.append('依赖管理说明：pyproject.toml 可直接新建或编辑；packages/ 与 .forge/ 只读，通过 demiflow forge dep vendor/remove/list/verify --root . 操作。')
        locations = result['project'].get('locations')
        if locations:
            loc_parts = [
                f"{k}={v['root']}({'可写' if v.get('writable') else '只读'})" if isinstance(v, dict) else f'{k}={v}'
                for k, v in locations.items()
            ]
            rows.append('项目自定义目录（locations）：' + '、'.join(loc_parts))

    def append_registered_flows():
        flows = result['registered_flows']
        rows.append(f"\n### 已登记管道（共 {flows['total'] if flows['total'] is not None else '未知'} 个）")
        if not flows['items']:
            rows.append('- （暂无已登记入口）')
            return
        for flow in flows['items']:
            title = f"{flow['title']} | " if flow.get('title') else ''
            params_str = ', '.join(flow['parameters']) if flow['parameters'] else '无绑定参数'
            rows.append(f"- {title}{flow['entry']} | 参数：{params_str}（共 {flow['parameter_count']} 个）")
            if flow.get('summary'):
                rows.append(f"  摘要：{flow['summary']}")

    def append_input_tables():
        tables = result.get('input_tables')
        if not isinstance(tables, dict) or not tables.get('items'):
            return
        rows.append(f"\n### 固定输入表契约（共 {tables['total']} 项）")
        for tbl in tables['items']:
            ver = tbl.get('version') if tbl.get('version') is not None else tbl.get('pinned_version')
            ver_label = f'v{ver}' if ver is not None else '未固定版本'
            count_label = f" · {tbl['row_count']} 行" if tbl.get('row_count') is not None else f" · {tbl['status']}"
            cols = tbl.get('columns') or ()
            col_str = '，字段：' + '、'.join(f"{c['name']}:{c['type']}" for c in cols[:12]) if cols else ''
            if tbl.get('columns_truncated'):
                col_str += '…'
            rows.append(f"- `{tbl['uri']}`（{ver_label}{count_label} · 来源 `{tbl['source']}`）{col_str}")

    def append_workflows():
        summary = result['workflows']
        if summary['total'] == 0:
            return
        rows.append('项目编排（登记与草稿）')
        for item in summary['items']:
            state = '已登记' if item['registered'] else '草稿'
            projects = '、'.join(f"{p} → {item['projects'][p]}" for p in item['involved_projects']
                                if p in item['projects'])
            rows.append(f"- {item['name']} · {item['path']} · {state} · {item['node_count']} 节点"
                        + (f" · {projects}" if projects else '') + (f" · {item['status']}" if item['status'] != 'passed' else ''))
        if summary['total'] is None or len(summary['items']) < summary['total']:
            rows.append(f"已显示 {len(summary['items'])} 项，文件清单见 --topic files。")

    def append_environment():
        env_cfg = result.get('environment')
        if not isinstance(env_cfg, dict):
            return
        rows.append('\n## 项目运行与沙箱配置')
        if env_cfg.get('execution_mode'):
            net_label = '已开启项目联网' if env_cfg.get('dev_network') else '默认断网（可在项目设置中开启联网）'
            if env_cfg.get('write_policy') == 'scoped':
                write_label = '只可写授权列出的路径（见下）及 $TMPDIR' if env_cfg.get('writes') else '项目目录只读，只有 $TMPDIR 可写'
            else:
                write_label = '写入限于本项目目录及 $TMPDIR'
            rows.append('执行模式：' + (f'受限开发沙箱（{write_label}，受保护文件由 Forge 钩子守护；读权限继承当前用户操作系统权限，{net_label}）'
                                     if env_cfg['execution_mode'] == 'restricted' else env_cfg['execution_mode']))
        if env_cfg.get('python'):
            rows.append('业务 Python 环境（只读）：' + env_cfg['python'] + '（受管会话中已加入 PATH：直接运行 `python` / `pytest`，'
                        '即接通项目依赖、只读 demiflow SDK 与 pytest 沙箱参数；写这个解释器的绝对路径会绕过这些设置）')
        else:
            rows.append('业务 Python 环境：未配置（工作台不默认继承平台环境；请勿在宿主机搜索 Python/pytest，如需运行测试请提示用户在项目设置中配置业务 Python）')
        if env_cfg.get('writes'):
            extra = f"（共 {env_cfg['writes_total']} 项）" if env_cfg.get('writes_total') else ''
            rows.append('授权可写范围' + extra + '：' + '、'.join(env_cfg['writes'][:20]))
        if env_cfg.get('shared_sources'):
            rows.append('已声明只读共享模块根包：' + '、'.join(env_cfg['shared_sources']))

    def append_role_counts():
        parts = [f"{role}={files['total'] if files['total'] is not None else '未知'}"
                 for role, files in result['role_files'].items()]
        rows.append('\n## 角色目录统计')
        rows.append('、'.join(parts) + '（完整文件列表可用 `--topic files` 展开）')

    def append_role_files(only_role=None):
        rows.append('\n## 项目角色文件')
        for role, files in result['role_files'].items():
            if only_role is not None and role != only_role:
                continue
            rows.append(f"- {role} 文件（共 {files['total'] if files['total'] is not None else '未知'} 个） " +
                        '、'.join(files['items']))

    def append_rules(include_notes=True):
        rows.append('\n## Forge 开发规范')
        rows.extend(f"- {r['id']} · {r['text']}（{r['source']}）" for r in result['rules'])
        if include_notes:
            rows.extend(f"\n{n['text']}（{n['source']}）" for n in result['guidance'])
        rows.append('强制条款版本 ' + result['rules_id'])

    def append_sdk(full=False):
        if full:
            flow_summaries = sdk.get('flow_api_summaries') or []
            if flow_summaries:
                rows.append('\n### 其余实时发现的原生流程 API 速览（按需执行 `demiflow forge context --root . --api <SYM1> --api <SYM2>` 查完整契约、参数/返回值说明与关联回调公开契约）')
                for item in flow_summaries:
                    role = f" ({item['role']})" if item.get('role') else ''
                    summary = f"：{item['summary']}" if item.get('summary') else ''
                    rows.append(f"- `{item['id']}`{role}{summary}")
            rows.append('\n' + api_markdown(sdk['apis']))
            sym_index = sdk.get('symbol_index') or {}
            if sym_index:
                rows.append('\n### 其余已实时发现的公开 SDK 符号（按需执行 `demiflow forge context --root . --api <SYM1> --api <SYM2>` 查完整契约、参数/返回值说明与源码文档）')
                for mod, syms in sym_index.items():
                    rows.append(f"- `{mod}`：" + '、'.join(syms))
        else:
            names = [item['id'] for item in sdk.get('apis') or ()]
            rows.append('\n## SDK 索引（完整契约、训练与预测等原生流程见 `--topic sdk`；'
                        '可用 `--api Dataset.fit --api ModelSelection.predict` 一次查询多个符号及其关联回调公开契约）')
            if names:
                rows.append('、'.join(names))
        rows.append(f"SDK 版本依据 {sdk['sdk_revision']} · API 目录 {sdk['catalog_id']}")

    if overview_only:
        append_project_header()
        append_registered_flows()
        append_input_tables()
        append_workflows()
        append_environment()
        append_role_counts()
        append_sdk(full=False)
        rows.append('强制条款版本 ' + result['rules_id'])
    elif topic == 'sdk':
        append_project_header()
        append_sdk(full=True)
    elif topic == 'rules':
        append_rules(include_notes=True)
    elif topic == 'changes':
        rows.append('\n## 平台变化说明（' + CHANGES_RESOURCE + '）')
        rows.extend(f"\n### {item['id']} · {item['date']} · {item['version']}\n{item['text']}"
                    for item in result.get('changes') or ())
    elif topic == 'skill':
        rows.append(result.get('skill') or '')
    elif topic == 'files':
        append_project_header()
        append_registered_flows()
        append_input_tables()
        append_workflows()
        append_role_files()
    elif topic in TOPICS:
        role_dir = next(role for role, name in ROLE_TOPICS.items() if name == topic)
        if topic == 'workflow':
            append_workflows()
        append_rules(include_notes=True)
        append_role_files(only_role=role_dir)
    else:
        # Focused query: --api and/or --path and/or --source
        append_project_header()
        append_registered_flows()
        append_input_tables()
        append_workflows()
        if has_api:
            append_sdk(full=True)
        else:
            append_sdk(full=False)
        if has_paths:
            append_rules(include_notes=True)
        else:
            rows.append('强制条款版本 ' + result['rules_id'])
        if result['targets']['paths']:
            rows.append('本次目标与已知直接引用：' + canonical(result['targets']).decode())
        for source in result['sources']:
            if source.get('excerpt'):
                rows.append(f"来源 {source['origin']} · {source['path']} · sha256 {source['sha256']}")
                rows.append(f"\n### {source['path']}［字节 {source['range'][0]}–{source['range'][1]}］\n{source['excerpt']}")

    rows.extend('待核对：' + item for item in result['coverage']['unverified'])
    rows.extend(d['detail'] for d in result['diagnostics'])
    rows.append('\n渐进展开：`demiflow forge context --root . --topic <' + '|'.join(result['topics']) + '>`，或 `--api <SYM1> --api <SYM2>`、`--path <REL>`')
    text = '\n'.join(rows)
    if len(text.encode()) > CONTEXT_BYTES:
        raise ForgeError('Rendered context exceeds budget', code='resource_limit')
    return text


__all__ = [
    'CONTEXT_BYTES',
    'CONTEXT_TOPICS',
    'FILE_BYTES',
    'SECTION_TOPICS',
    'SOURCE_LIMIT',
    'build_context',
    'collect_input_table_facts',
    'collect_project_facts',
    'flow_summary',
    'render_context',
]
