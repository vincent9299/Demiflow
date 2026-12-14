"""Actual app entrypoints share facts and rules without reverse imports."""
import hashlib
import json
from pathlib import Path
import subprocess
import sys

import pytest
from click.testing import CliRunner

from demiflow.forge.runs import tools
from demiflow.forge.schema import ForgeError
from demiflow.forge.runs import context

from test_forge_runtime_review_fixes import control_fixture


def test_forge_imports_without_product_or_interactive_runtime():
    root = Path(__file__).resolve().parents[1]
    result = subprocess.run([sys.executable, '-I', '-B', '-c',
        'import sys;sys.path.insert(0,sys.argv[1]);import demiflow.forge.cli;import demiflow.forge.runtime.context.sdk;import demiflow.forge.pipeline_check;'
        'assert not any(n.startswith(("demiflow.workbench", "jupyter", "ipykernel")) for n in sys.modules)', str(root)],
        capture_output=True, text=True, timeout=20)
    assert result.returncode == 0, result.stderr


def test_forge_guidance_and_check_use_the_same_public_catalogue(tmp_path):
    from demiflow.forge.runtime.context.sdk import build_reference, render_reference
    from demiflow.forge.pipeline_check import check_project

    flows = tmp_path / 'flows'
    flows.mkdir()
    source = flows / 'example.py'
    source.write_text("from demiflow.data import from_items\ndef example():\n    return from_items([{'id': 1}]).materialize()\n")
    before = source.read_bytes()
    reference = build_reference()
    text, symbols = render_reference(reference)
    assert 'demiflow.data:Dataset.materialize' in symbols
    assert 'Dataset.materialize' in text
    inspected = check_project(tmp_path, paths=['flows/example.py'], reference=reference)
    assert inspected['catalog_id'] == reference['catalog_id']
    assert inspected['native_flow']['status'] == 'passed', inspected
    assert inspected['project_layout']['status'] == 'passed'
    assert list(tmp_path.iterdir()) == [flows] and source.read_bytes() == before


def test_run_context_is_project_read_only_and_does_not_reconcile(tmp_path, monkeypatch):
    from demiflow.forge.runs import manager

    manifest, target, journal = control_fixture(tmp_path)
    journal.transition({'prepared'}, 'starting', launch_phase='spawning', execution_stopped=False)
    def forbidden(*a, **kw): raise AssertionError('Read must not reconcile or initialize')
    monkeypatch.setattr(manager, 'reconcile', forbidden)
    before = hashlib.sha256((target / 'run.sqlite').read_bytes()).hexdigest()
    result = context.query(tmp_path, manifest['run_id'])
    value = result['facts'][0]['value']
    assert value['state']['status'] == 'starting' and value['state']['launch_phase'] == 'spawning'
    assert value['attempt'] == 1 and value['seal_digest'] == manifest['digest']
    assert hashlib.sha256((target / 'run.sqlite').read_bytes()).hexdigest() == before
    assert not (tmp_path / '.forge/index.sqlite').exists()
    with pytest.raises(ForgeError): context.query(tmp_path, manifest['run_id'], attempt=True)
    with pytest.raises(ForgeError): tools.invoke('run.start', tmp_path, {'run_id':manifest['run_id'],'expected':manifest['digest']})


def test_run_context_rechecks_access(tmp_path):
    manifest, target, journal = control_fixture(tmp_path)
    class Denied:
        def require(self, root, permission): raise PermissionError('revoked')
    with pytest.raises(PermissionError, match='revoked'):
        context.query(tmp_path, manifest['run_id'], authority=Denied())


def test_registry_authority_rechecks_current_grant_and_project(tmp_path, monkeypatch):
    from demiflow.workbench.projects import registry, workspace
    from demiflow.workbench.runs.authority import WebAuthority, from_bootstrap
    from demiflow.forge.platform import content_digest
    identity = 'w' + '1' * 32
    project = tmp_path / 'project'; project.mkdir()
    path = tmp_path / 'registry.json'
    value = dict(format=registry.FORMAT, projects={identity: dict(root=str(project), name='project', allow_runs=True)})
    path.write_text(json.dumps(value))
    monkeypatch.setattr(workspace, 'load_workspace', lambda root: (root, {'id':identity}, {}))
    authority = WebAuthority(str(project), identity, str(path), 'run_submit', True, True)
    authority.require(project, 'run_submit')
    registry.set_permissions(path, identity, expected=content_digest(value), run_submit=False, run_control=False, attach=False)
    with pytest.raises(PermissionError):
        with authority.guard(project, 'run_submit'): raise AssertionError('revoked grant committed')
    authority.require(project, 'read')
    with pytest.raises(PermissionError): authority.require(tmp_path, 'read')
    with pytest.raises(ForgeError): from_bootstrap({**authority.bootstrap(), 'extra':True}, project)


def test_forge_zero_workbench_imports_ast():
    import ast
    repo = Path(__file__).resolve().parents[1]
    violations = []
    for path in sorted((repo / 'demiflow' / 'forge').rglob('*.py')):
        tree = ast.parse(path.read_text(encoding='utf-8'), filename=str(path))
        rel = path.relative_to(repo).as_posix()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name == 'demiflow.workbench' or alias.name.startswith('demiflow.workbench.'):
                        violations.append(f'{rel}:{node.lineno}: import {alias.name}')
            elif isinstance(node, ast.ImportFrom) and node.module:
                if node.module == 'demiflow.workbench' or node.module.startswith('demiflow.workbench.'):
                    violations.append(f'{rel}:{node.lineno}: from {node.module} import ...')
    assert not violations, 'Forge must never import demiflow.workbench:\n' + '\n'.join(violations)


def test_workbench_zero_agent_tool_or_notebook_cli_contracts_ast():
    import ast
    repo = Path(__file__).resolve().parents[1]
    forbidden_names = {'INPUT_TOOL', 'CATALOG_TOOL', 'PROJECT_LAYOUT_TOOL', 'REVIEW_TOOL'}
    violations = []
    for path in sorted((repo / 'demiflow' / 'workbench').rglob('*.py')):
        tree = ast.parse(path.read_text(encoding='utf-8'), filename=str(path))
        rel = path.relative_to(repo).as_posix()
        for node in ast.walk(tree):
            # Reject defining Agent MCP tool schemas in Workbench
            if isinstance(node, ast.Assign):
                for target in node.targets:
                    if isinstance(target, ast.Name) and target.id in forbidden_names:
                        violations.append(f'{rel}:{node.lineno}: defines {target.id}')
            if isinstance(node, ast.Call):
                for kw in node.keywords:
                    if kw.arg == 'inputSchema':
                        violations.append(f'{rel}:{node.lineno}: defines Agent tool inputSchema')
                    if kw.arg == 'input_schema' and any(
                        isinstance(k.value, ast.BinOp) for k in node.keywords if k.arg == 'name'
                    ):
                        violations.append(f'{rel}:{node.lineno}: defines run.* tool input_schema')
                if isinstance(node.func, ast.Attribute) and node.func.attr == 'ArgumentParser':
                    for kw in node.keywords:
                        if kw.arg == 'prog' and isinstance(kw.value, ast.Constant) and kw.value.value == 'data':
                            violations.append(f'{rel}:{node.lineno}: defines Notebook assistant data CLI')
            if isinstance(node, ast.Dict):
                for key in node.keys:
                    if isinstance(key, ast.Constant) and key.value == 'inputSchema':
                        violations.append(f'{rel}:{node.lineno}: defines Agent tool inputSchema dict')
    assert not violations, 'Workbench must not define Agent tool or Notebook assistant CLI contracts:\n' + '\n'.join(violations)


def test_forge_bridge_and_runtime_import_with_workbench_blocked():
    repo = Path(__file__).resolve().parents[1]
    script = (
        'import importlib.abc, sys\n'
        'sys.path.insert(0, sys.argv[1])\n'
        'class BlockWB(importlib.abc.MetaPathFinder):\n'
        '    def find_spec(self, fullname, *a):\n'
        '        if fullname == "demiflow.workbench" or fullname.startswith("demiflow.workbench."):\n'
        '            raise ImportError("blocked: " + fullname)\n'
        'sys.meta_path.insert(0, BlockWB())\n'
        'import demiflow.forge.runtime\n'
        'import demiflow.forge.runtime.context\n'
        'import demiflow.forge.runtime.env\n'
        'import demiflow.forge.runtime.sandbox\n'
        'import demiflow.forge.runtime.agents\n'
        'import demiflow.forge.runtime.session\n'
        'import demiflow.forge.development\n'
        'import demiflow.forge.review\n'
        'from demiflow.forge.runs.tools import describe\n'
        'import demiflow.forge.operations.diagnosis, demiflow.forge.operations.supervision\n'
        'assert len(describe()) == 11 and all(o["version"] == "demiflow_run_operations_v2" for o in describe())\n'
        'assert not any(m == "demiflow.workbench" or m.startswith("demiflow.workbench.") for m in sys.modules)\n'
    )
    proc = subprocess.run([sys.executable, '-I', '-B', '-c', script, str(repo)], capture_output=True, text=True, timeout=20)
    assert proc.returncode == 0, proc.stderr


def _resolve_imported_modules(py_path: Path, repo: Path) -> list[tuple[int, str]]:
    import ast
    pkg_parts = py_path.relative_to(repo).with_suffix('').parts
    if pkg_parts[-1] == '__init__':
        pkg = list(pkg_parts[:-1])
    else:
        pkg = list(pkg_parts[:-1])
    tree = ast.parse(py_path.read_text(encoding='utf-8'), filename=str(py_path))
    resolved: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                resolved.append((node.lineno, alias.name))
        elif isinstance(node, ast.ImportFrom):
            base = pkg[: len(pkg) - (node.level - 1)] if node.level > 0 else []
            mod_parts = base + (node.module.split('.') if node.module else [])
            mod = '.'.join(mod_parts)
            if mod:
                resolved.append((node.lineno, mod))
            for alias in node.names:
                if alias.name != '*':
                    sub = f'{mod}.{alias.name}' if mod else alias.name
                    resolved.append((node.lineno, sub))
    return resolved


# Retired compatibility re-export modules under demiflow/forge (deleted; callers use formal paths).
_RETIRED_FORGE_MODULES = ('api_reference', 'context', 'control_client', 'dependencies', 'development_cli',
                          'development_state', 'native_exec', 'project_env', 'project_guard', 'readonly_guard',
                          'review_evidence', 'sandbox')
_PROJECT_LAYER = ('project', 'project_io', 'project_workspace', 'workflow', 'project_bindings', 'index')
_STATIC_CHECK = ('demiflow.forge.pipeline_check', 'demiflow.forge.project_rules')


def _imported_modules(py_path: Path, repo: Path) -> list[tuple[int, str]]:
    """Module- and function-level imports plus literal `importlib`/`__import__` imports."""
    import ast
    found = list(_resolve_imported_modules(py_path, repo))
    tree = ast.parse(py_path.read_text(encoding='utf-8'), filename=str(py_path))
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call) or not node.args:
            continue
        func = node.func
        name = func.id if isinstance(func, ast.Name) else func.attr if isinstance(func, ast.Attribute) else ''
        target = node.args[0]
        if name in {'import_module', '__import__'} and isinstance(target, ast.Constant) and isinstance(target.value, str):
            found.append((node.lineno, target.value))
    return found


def _import_violations(files, repo: Path, forbidden, label: str) -> list[str]:
    violations = []
    for pf in files:
        rel = pf.relative_to(repo).as_posix()
        for lineno, mod in _imported_modules(pf, repo):
            if any(mod == p or mod.startswith(p + '.') for p in forbidden):
                violations.append(f'{rel}:{lineno}: {label} imports {mod}')
    return violations


def test_v113_project_layer_has_zero_upward_dependencies():
    """`project` defines the business project and workflow model with zero upward dependencies (v1.13 §1.1)."""
    repo = Path(__file__).resolve().parents[1]
    forge_dir = repo / 'demiflow' / 'forge'
    forbidden = (
        'demiflow.forge.runtime',
        'demiflow.forge.development',
        'demiflow.forge.review',
        'demiflow.forge.runs',
        'demiflow.forge.cli',
        *_STATIC_CHECK,
        'demiflow.workbench',
    )
    files = [forge_dir / f'{name}.py' for name in _PROJECT_LAYER]
    violations = _import_violations(files, repo, forbidden, 'project layer')
    assert not violations, 'project must not depend on runtime, check or upper domains:\n' + '\n'.join(violations)


def test_v113_runtime_sandbox_imports_no_runtime_peers_or_upper_domains():
    """`runtime.env` launches through `runtime.sandbox`; the sandbox never reaches back up or sideways."""
    repo = Path(__file__).resolve().parents[1]
    forbidden = (
        'demiflow.forge.runtime.env',
        'demiflow.forge.runtime.context',
        'demiflow.forge.runtime.agents',
        'demiflow.forge.runtime.session',
        'demiflow.forge.development',
        'demiflow.forge.review',
        'demiflow.forge.runs',
        'demiflow.forge.cli',
        *_STATIC_CHECK,
        'demiflow.workbench',
    )
    files = sorted((repo / 'demiflow' / 'forge' / 'runtime' / 'sandbox').rglob('*.py'))
    violations = _import_violations(files, repo, forbidden, 'runtime.sandbox')
    assert not violations, 'runtime.sandbox reverse or sideways imports:\n' + '\n'.join(violations)


def test_v113_runtime_context_never_depends_on_static_check():
    """`runtime.context` has zero reverse dependency on the static check AST engines (v1.13 §2.1.1)."""
    repo = Path(__file__).resolve().parents[1]
    forbidden = (
        *_STATIC_CHECK,
        'demiflow.forge.flow_check',
        'demiflow.forge.operator_check',
        'demiflow.forge.development',
        'demiflow.forge.review',
        'demiflow.forge.runs',
        'demiflow.forge.cli',
        'demiflow.workbench',
    )
    files = sorted((repo / 'demiflow' / 'forge' / 'runtime' / 'context').rglob('*.py'))
    violations = _import_violations(files, repo, forbidden, 'runtime.context')
    assert not violations, 'runtime.context must not depend on static checks or upper domains:\n' + '\n'.join(violations)


def _forge_component(module: str) -> str:
    parts = module.split('.')[2:]
    if not parts:
        return 'forge'
    if parts[0] == 'runtime':
        return '.'.join(parts[:2])
    if parts[0] in {'development', 'review', 'runs', 'workflows', 'operations', 'delegation', 'cli'}:
        return parts[0]
    if parts[0] in _PROJECT_LAYER:
        return 'project'
    if module in _STATIC_CHECK:
        return 'check'
    return 'base'


def test_v113_forge_import_graph_has_no_cross_component_cycle():
    """No import cycle contains `project`, and no cycle spans two Forge components (e.g. runtime.env <-> runtime.sandbox)."""
    import sys
    repo = Path(__file__).resolve().parents[1]
    forge_dir = repo / 'demiflow' / 'forge'
    modules = {}
    for pf in sorted(forge_dir.rglob('*.py')):
        parts = pf.relative_to(repo).with_suffix('').parts
        modules['.'.join(parts[:-1] if parts[-1] == '__init__' else parts)] = pf

    def resolve(name):
        parts = name.split('.')
        while parts:
            candidate = '.'.join(parts)
            if candidate in modules:
                return candidate
            parts.pop()
        return None

    graph = {name: set() for name in modules}
    for name, pf in modules.items():
        for _, mod in _imported_modules(pf, repo):
            target = resolve(mod)
            if target is not None and target != name:
                graph[name].add(target)

    index, low, stack, on_stack, components = {}, {}, [], set(), []
    sys.setrecursionlimit(max(sys.getrecursionlimit(), 10000))

    def strongconnect(node):
        index[node] = low[node] = len(index)
        stack.append(node)
        on_stack.add(node)
        for succ in graph[node]:
            if succ not in index:
                strongconnect(succ)
                low[node] = min(low[node], low[succ])
            elif succ in on_stack:
                low[node] = min(low[node], index[succ])
        if low[node] == index[node]:
            members = []
            while True:
                member = stack.pop()
                on_stack.discard(member)
                members.append(member)
                if member == node:
                    break
            components.append(sorted(members))

    for node in sorted(graph):
        if node not in index:
            strongconnect(node)
    offending = [
        members for members in components
        if len(members) > 1 and ('project' in {_forge_component(m) for m in members}
                                 or len({_forge_component(m) for m in members}) > 1)
    ]
    assert not offending, 'Cross-component import cycles:\n' + '\n'.join(' <-> '.join(m) for m in offending)


def test_v113_no_compatibility_shim_modules_remain_under_forge():
    """Retired re-export modules are deleted; callers use the formal module paths (passes after shim removal)."""
    import ast
    repo = Path(__file__).resolve().parents[1]
    forge = repo / 'demiflow' / 'forge'
    remaining = sorted(
        name for name in _RETIRED_FORGE_MODULES
        if (forge / (name + '.py')).exists() or any((forge / name).glob('*.py'))
    )
    retired = tuple('demiflow.forge.' + name for name in _RETIRED_FORGE_MODULES)
    rewrites = []
    for pf in sorted([*(repo / 'demiflow').rglob('*.py'), *(repo / 'tests').rglob('*.py')]):
        rel = pf.relative_to(repo).as_posix()
        for lineno, mod in _resolve_imported_modules(pf, repo):
            if any(mod == name or mod.startswith(name + '.') for name in retired):
                rewrites.append(f'{rel}:{lineno}: imports retired {mod}')
        if not rel.startswith('demiflow/forge/'):
            continue
        tree = ast.parse(pf.read_text(encoding='utf-8'), filename=str(pf))
        for node in ast.walk(tree):
            if isinstance(node, ast.Assign) and any(
                isinstance(t, ast.Subscript) and isinstance(t.value, ast.Attribute) and t.value.attr == 'modules'
                and isinstance(t.value.value, ast.Name) and t.value.value.id == 'sys'
                for t in node.targets
            ):
                rewrites.append(f'{rel}:{node.lineno}: rewrites sys.modules')
            if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == 'update'
                    and isinstance(node.func.value, ast.Call) and isinstance(node.func.value.func, ast.Name)
                    and node.func.value.func.id == 'globals'):
                rewrites.append(f'{rel}:{node.lineno}: copies another namespace into globals()')
    assert not remaining and not rewrites, (
        'Compatibility shims remain under demiflow/forge:\n' + '\n'.join([*remaining, *rewrites])
    )


def test_v113_unidirectional_acyclic_dag():
    import ast
    repo = Path(__file__).resolve().parents[1]
    forge_dir = repo / 'demiflow' / 'forge'

    # 1. forge/runtime/__init__.py must be a pure namespace package (zero logic / imports)
    rt_init = forge_dir / 'runtime' / '__init__.py'
    rt_tree = ast.parse(rt_init.read_text(encoding='utf-8'), filename=str(rt_init))
    for stmt in rt_tree.body:
        if isinstance(stmt, ast.Expr) and isinstance(stmt.value, ast.Constant) and isinstance(stmt.value.value, str):
            continue
        if isinstance(stmt, ast.ImportFrom) and stmt.module == '__future__':
            continue
        if isinstance(stmt, ast.Assign) and all(isinstance(t, ast.Name) and t.id == '__all__' for t in stmt.targets):
            continue
        raise AssertionError(f'demiflow/forge/runtime/__init__.py must remain pure namespace, found {type(stmt).__name__} at L{stmt.lineno}')

    violations: list[str] = []
    upper_prefixes = (
        'demiflow.forge.development',
        'demiflow.forge.development.cli',
        'demiflow.forge.development.state',
        'demiflow.forge.development.guard',
        'demiflow.forge.review',
        'demiflow.forge.review.evidence',
        'demiflow.forge.runs',
        'demiflow.forge.workflows',
        'demiflow.forge.operations',
        'demiflow.forge.delegation',
        'demiflow.workbench',
    )

    # 2. forge.project & pure static AST engines: zero upward imports into development/review/runs/session/agents
    project_files = [
        forge_dir / name
        for name in (
            'project.py',
            'workflow.py',
            'project_bindings.py',
            'project_workspace.py',
            'index.py',
            'project_io.py',
            'pipeline_check.py',
            'flow_check.py',
            'operator_check.py',
            'project_rules.py',
        )
    ]
    project_forbidden = (*upper_prefixes, 'demiflow.forge.runtime.agents', 'demiflow.forge.runtime.session')
    for pf in project_files:
        rel = pf.relative_to(repo).as_posix()
        for lineno, mod in _imported_modules(pf, repo):
            if any(mod == p or mod.startswith(p + '.') for p in project_forbidden):
                violations.append(f'{rel}:{lineno}: imports {mod}')

    # 3. forge.runtime.{context, env, sandbox, agents, session}: zero reverse imports of upper domains
    runtime_forbidden = (*upper_prefixes, 'demiflow.forge.cli', *_STATIC_CHECK)
    for sub in ('context', 'env', 'sandbox', 'agents', 'session'):
        for pf in sorted((forge_dir / 'runtime' / sub).rglob('*.py')):
            rel = pf.relative_to(repo).as_posix()
            for lineno, mod in _imported_modules(pf, repo):
                if any(mod == p or mod.startswith(p + '.') for p in runtime_forbidden):
                    violations.append(f'{rel}:{lineno}: runtime.{sub} reverse-imports {mod}')

    # 4. forge.runs: zero imports of development, review, runtime.agents, runtime.session
    runs_forbidden = (
        'demiflow.forge.development',
        'demiflow.forge.development.cli',
        'demiflow.forge.development.state',
        'demiflow.forge.pipeline_check',
        'demiflow.forge.development.guard',
        'demiflow.forge.project_rules',
        'demiflow.forge.review',
        'demiflow.forge.review.evidence',
        'demiflow.forge.runtime.agents',
        'demiflow.forge.runtime.session',
        'demiflow.forge.cli',
    )
    for pf in sorted((forge_dir / 'runs').rglob('*.py')):
        rel = pf.relative_to(repo).as_posix()
        for lineno, mod in _imported_modules(pf, repo):
            if any(mod == p or mod.startswith(p + '.') for p in runs_forbidden):
                violations.append(f'{rel}:{lineno}: forge.runs imports {mod}')

    assert not violations, 'v1.13 unidirectional DAG violations:\n' + '\n'.join(violations)


def test_v113_third_party_agent_client_isolation():
    import re
    repo = Path(__file__).resolve().parents[1]
    agents_dir = repo / 'demiflow' / 'forge' / 'runtime' / 'agents'
    session_dir = repo / 'demiflow' / 'forge' / 'runtime' / 'session'

    import_violations: list[str] = []
    client_literal_violations: list[str] = []
    client_token_re = re.compile(r'(?<![a-z0-9])(codex|deepseek|claude_code|review_deepseek)(?![a-z0-9])', re.IGNORECASE)

    for root_pkg in (repo / 'demiflow' / 'forge', repo / 'demiflow' / 'workbench'):
        for pf in sorted(root_pkg.rglob('*.py')):
            if pf.is_relative_to(agents_dir):
                continue
            rel = pf.relative_to(repo).as_posix()
            if not pf.is_relative_to(session_dir):
                for lineno, mod in _imported_modules(pf, repo):
                    if mod == 'demiflow.forge.runtime.agents' or mod.startswith('demiflow.forge.runtime.agents.'):
                        import_violations.append(f'{rel}:{lineno}: imports {mod}')
            src = pf.read_text(encoding='utf-8')
            for idx, line in enumerate(src.splitlines(), start=1):
                m = client_token_re.search(line)
                if m:
                    client_literal_violations.append(f'{rel}:{idx}: mentions {m.group(1)!r}')

    assert not import_violations, (
        'Only demiflow/forge/runtime/session/ may import runtime.agents:\n' + '\n'.join(import_violations)
    )
    assert not client_literal_violations, (
        'Only demiflow/forge/runtime/agents/ may know concrete third-party Coding Agent clients:\n'
        + '\n'.join(client_literal_violations)
    )


def _run_time_imports(py_path: Path, repo: Path) -> list[tuple[int, str]]:
    """Imports executed at run time; those under `if TYPE_CHECKING:` are typing-only and excluded."""
    import ast
    tree = ast.parse(py_path.read_text(encoding='utf-8'), filename=str(py_path))
    typing_only = {
        sub.lineno
        for node in ast.walk(tree)
        if isinstance(node, ast.If) and isinstance(node.test, ast.Name) and node.test.id == 'TYPE_CHECKING'
        for child in node.body for sub in ast.walk(child) if isinstance(sub, (ast.Import, ast.ImportFrom))
    }
    return [(lineno, mod) for lineno, mod in _imported_modules(py_path, repo) if lineno not in typing_only]


def test_v113_only_runtime_session_assembles_agent_sessions():
    """runtime.session alone docks agents and the sandbox for agent sessions.

    runtime.sandbox is otherwise used only by runtime.env's confined launch and by the `demiflow forge`
    command entry (host control channel and inputs); the Workbench imports no runtime.session,
    runtime.agents or runtime.sandbox at run time and reaches sessions through forge.development.
    """
    repo = Path(__file__).resolve().parents[1]
    sandbox_users = ('demiflow.forge.runtime.sandbox', 'demiflow.forge.runtime.session',
                     'demiflow.forge.runtime.env', 'demiflow.forge.cli')
    session_layer = ('demiflow.forge.runtime.session', 'demiflow.forge.runtime.agents', 'demiflow.forge.runtime.sandbox')

    def within(name, prefix):
        return name == prefix or name.startswith(prefix + '.')

    violations: list[str] = []
    for pf in sorted((repo / 'demiflow').rglob('*.py')):
        rel = pf.relative_to(repo).as_posix()
        parts = pf.relative_to(repo).with_suffix('').parts
        owner = '.'.join(parts[:-1] if parts[-1] == '__init__' else parts)
        for lineno, mod in _run_time_imports(pf, repo):
            if within(mod, 'demiflow.forge.runtime.sandbox') and not any(within(owner, u) for u in sandbox_users):
                violations.append(f'{rel}:{lineno}: imports {mod}')
            if within(owner, 'demiflow.workbench') and any(within(mod, layer) for layer in session_layer):
                violations.append(f'{rel}:{lineno}: Workbench imports {mod}')
    assert not violations, 'Agent sessions are assembled only by runtime.session:\n' + '\n'.join(violations)


def test_v113_workbench_thin_shell_and_prewarm_ownership():
    import ast
    repo = Path(__file__).resolve().parents[1]
    conv_dir = repo / 'demiflow' / 'workbench' / 'conversations'
    rt_dir = repo / 'demiflow' / 'forge' / 'runtime'

    cjs_files = [p.relative_to(repo).as_posix() for p in conv_dir.rglob('*.cjs')]
    assert not cjs_files, f'Workbench conversations must not bundle .cjs Agent shims: {cjs_files}'

    spawn_violations: list[str] = []
    spawn_modules = {'subprocess', 'multiprocessing', 'pty'}
    spawn_attrs = {
        'Popen', 'fork', 'forkpty', 'execv', 'execve', 'execvp', 'execvpe', 'execl', 'execle', 'execlp', 'execlpe',
        'spawnv', 'spawnve', 'spawnvp', 'spawnvpe', 'spawnl', 'spawnle', 'spawnlp', 'spawnlpe',
        'posix_spawn', 'posix_spawnp', 'system', 'popen', 'create_subprocess_exec', 'create_subprocess_shell',
    }
    for pf in sorted(conv_dir.rglob('*.py')):
        rel = pf.relative_to(repo).as_posix()
        tree = ast.parse(pf.read_text(encoding='utf-8'), filename=str(pf))
        for node in ast.walk(tree):
            if isinstance(node, ast.Attribute) and node.attr in spawn_attrs:
                spawn_violations.append(f'{rel}:{node.lineno}: calls {node.attr}')
            elif isinstance(node, ast.Import) and any(a.name.split('.')[0] in spawn_modules for a in node.names):
                spawn_violations.append(f'{rel}:{node.lineno}: imports a process-spawning module')
            elif isinstance(node, ast.ImportFrom) and (node.module or '').split('.')[0] in spawn_modules:
                spawn_violations.append(f'{rel}:{node.lineno}: imports from {node.module}')
    assert not spawn_violations, 'Workbench conversations must delegate Agent spawning to forge:\n' + '\n'.join(spawn_violations)

    prewarm_violations: list[str] = []
    for pf in sorted(rt_dir.rglob('*.py')):
        rel = pf.relative_to(repo).as_posix()
        tree = ast.parse(pf.read_text(encoding='utf-8'), filename=str(pf))
        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                if any(k in node.name.lower() for k in ('prewarm', 'warmpool', 'warm_pool')):
                    prewarm_violations.append(f'{rel}:{node.lineno}: defines {node.name}')
            elif isinstance(node, ast.Name):
                if any(k in node.id.lower() for k in ('prewarm', 'warmpool', 'warm_pool')):
                    prewarm_violations.append(f'{rel}:{node.lineno}: references {node.id}')
            elif isinstance(node, ast.Attribute):
                if any(k in node.attr.lower() for k in ('prewarm', 'warmpool', 'warm_pool')):
                    prewarm_violations.append(f'{rel}:{node.lineno}: accesses .{node.attr}')
    assert not prewarm_violations, 'forge.runtime must not own Web prewarm pools:\n' + '\n'.join(prewarm_violations)


def test_v113_domain_decoupling_and_retired_residue():
    repo = Path(__file__).resolve().parents[1]
    retired_tokens = ('dataskill', 'data_tools', 'notebook_commands', 'notebook_guidance', 'mcp_bridge', 'notebook_op')

    forge_residue: list[str] = []
    for pf in sorted((repo / 'demiflow' / 'forge').rglob('*.py')):
        rel = pf.relative_to(repo).as_posix()
        src = pf.read_text(encoding='utf-8').lower()
        for tok in retired_tokens:
            # Forge names data_tools/ only to exempt that Workbench data-page directory and forbid Flow and
            # operator code from importing it (ASSET_DIRS and the DF-02 rule text); no other Forge code may.
            if tok in src and not (tok == 'data_tools' and rel in {'demiflow/forge/project.py',
                                                                    'demiflow/forge/project_rules.py'}):
                forge_residue.append(f'{rel}: contains retired token {tok!r}')
    assert not forge_residue, 'demiflow/forge must contain zero retired Notebook/MCP residue:\n' + '\n'.join(forge_residue)

    nb_forbidden = (
        'demiflow.forge.runtime',
        'demiflow.forge.development',
        'demiflow.forge.review',
        'demiflow.forge.runs',
        'demiflow.forge.project',
        'demiflow.forge.cli',
        'demiflow.forge.pipeline_check',
        'demiflow.forge.development.cli',
        'demiflow.forge.development.state',
        'demiflow.forge.development.guard',
        'demiflow.forge.review.evidence',
        'demiflow.forge.runtime.context',
        'demiflow.forge.runtime.context.sdk',
        'demiflow.forge.runtime.env.packages',
        'demiflow.forge.project_io',
        'demiflow.forge.runtime.sandbox',
    )
    nb_violations: list[str] = []
    for pf in sorted((repo / 'demiflow' / 'workbench' / 'notebooks').rglob('*.py')):
        rel = pf.relative_to(repo).as_posix()
        for lineno, mod in _imported_modules(pf, repo):
            if pf.name == 'kernel_launcher.py' and (mod == 'demiflow.forge' or mod.startswith('demiflow.forge.')):
                nb_violations.append(f'{rel}:{lineno}: kernel_launcher must not import {mod}')
            elif any(mod == p or mod.startswith(p + '.') for p in nb_forbidden):
                nb_violations.append(f'{rel}:{lineno}: imports {mod}')
    assert not nb_violations, 'workbench/notebooks must operate independently of forge runtime/domains:\n' + '\n'.join(nb_violations)

    query_targets = [
        repo / 'demiflow' / 'workbench' / 'catalog.py',
        *sorted((repo / 'demiflow' / 'workbench' / 'analysis').rglob('*.py')),
    ]
    exec_violations: list[str] = []
    for pf in query_targets:
        rel = pf.relative_to(repo).as_posix()
        for lineno, mod in _resolve_imported_modules(pf, repo):
            if mod == 'demiflow.execution' or mod.startswith('demiflow.execution.'):
                exec_violations.append(f'{rel}:{lineno}: imports {mod}')
    assert not exec_violations, 'workbench catalog & analysis must not import demiflow.execution:\n' + '\n'.join(exec_violations)


def test_v113_architecture_doc_links_exist():
    import re
    repo = Path(__file__).resolve().parents[1]
    doc = repo / 'docs' / 'demiflow-architecture.md'
    text = doc.read_text(encoding='utf-8')

    link_re = re.compile(r'\[[^\]]+\]\(([^)]+)\)')
    missing: list[str] = []
    for match in link_re.finditer(text):
        raw_target = match.group(1).strip()
        if not raw_target or raw_target.startswith(('#', 'http://', 'https://', 'mailto:')):
            continue
        rel_target = raw_target.split('#', 1)[0]
        if not rel_target:
            continue
        resolved = (doc.parent / rel_target).resolve()
        if not resolved.exists():
            missing.append(f'{raw_target} -> {resolved}')
    assert not missing, 'Broken links in docs/demiflow-architecture.md:\n' + '\n'.join(missing)


def test_operations_is_separate_from_development_and_execution():
    repo = Path(__file__).resolve().parents[1]
    forge = repo / 'demiflow/forge'
    violations = []
    for owner in ('development', 'review', 'runtime', 'workflows', 'runs', 'operations'):
        for path in (forge / owner).rglob('*.py'):
            for line, module in _imported_modules(path, repo):
                if owner in {'development', 'review', 'runtime'}:
                    denied = ('runs', 'workflows', 'operations', 'delegation')
                elif owner == 'operations':
                    denied = ('development', 'review')
                    if module.startswith(('demiflow.execution', 'demiflow.workbench')):
                        violations.append((path, line, module))
                else:
                    denied = ('development', 'review', 'runtime.session', 'runtime.agents', 'operations')
                    if owner == 'runs':
                        denied += ('workflows',)
                if any(module == 'demiflow.forge.' + d or module.startswith('demiflow.forge.' + d + '.')
                       for d in denied):
                    violations.append((path, line, module))
    for path in (repo / 'demiflow/workbench').rglob('*.py'):
        for line, module in _imported_modules(path, repo):
            if module.startswith('demiflow.forge.runs.manager._'):
                violations.append((path, line, module))
    assert not violations
    for _, module in _imported_modules(forge / 'delegation.py', repo):
        assert not module.startswith(('demiflow.forge.operations', 'demiflow.forge.runs', 'demiflow.forge.workflows',
                                      'demiflow.forge.runtime', 'demiflow.workbench', 'demiflow.execution'))
    assert not (forge / 'runs/plan.py').exists()
    assert not (repo / 'demiflow/workbench/runs/view.py').exists()
