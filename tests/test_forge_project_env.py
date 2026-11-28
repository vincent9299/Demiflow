"""Tests for Forge project-owned .env / .env.example specification and workbench launcher."""
from pathlib import Path

import pytest

from demiflow.forge.project import initialize_project, load_project
from demiflow.forge.project_io import (
    MAX_DOTENV_BYTES,
    declared_prompt_env_names,
    ensure_gitignore_env,
    load_project_env,
    parse_dotenv,
)
from demiflow.forge.project_rules import check_project_hygiene
from demiflow.forge.schema import ForgeError
from demiflow.forge.project_workspace import run_project_layout as _run_project_layout
from demiflow.forge.runs import manager as runs



def _make_prompt_project(root: Path, *, api_key_env: str = 'DEMO_LLM_API_KEY', base_url_env: str = '') -> Path:
    initialize_project(root)
    (root / 'flows').mkdir(exist_ok=True)
    (root / 'prompts').mkdir(exist_ok=True)
    (root / 'configs').mkdir(exist_ok=True)
    (root / 'flows/demo.py').write_text(
        'from demiflow import data\n'
        'def run():\n'
        '    return data.range(1).count()\n',
        encoding='utf-8',
    )
    model_lines = [
        '  name: demo-model',
        '  transport: openai_compatible',
        f'  api_key_env: {api_key_env}',
    ]
    if base_url_env:
        model_lines.append(f'  base_url_env: {base_url_env}')
    else:
        model_lines.append('  base_url: https://example.invalid/v1')
    (root / 'prompts/demo.yaml').write_text(
        'schema_version: demiflow_prompt_v1\n'
        'model:\n' + '\n'.join(model_lines) + '\n'
        'messages:\n'
        '  - role: user\n'
        '    content: hello\n',
        encoding='utf-8',
    )
    (root / 'configs/demo.json').write_text('{}\n', encoding='utf-8')
    from demiflow.forge.development.check import register_flow
    register_flow(root, 'flows/demo.py:run', params='configs/demo.json')
    return root


def test_parse_dotenv_standard_forms():
    text = (
        '# comment\n'
        'PLAIN=abc123\n'
        'export EXPORTED="quoted value # kept"\n'
        "SINGLE='single quoted'\n"
        'INLINE=val123 # trailing comment\n'
        'EMPTY=\n'
        'invalid-key=skip\n'
        'NO_EQUALS_LINE\n'
    )
    parsed = parse_dotenv(text)
    assert parsed == {
        'PLAIN': 'abc123',
        'EXPORTED': 'quoted value # kept',
        'SINGLE': 'single quoted',
        'INLINE': 'val123',
    }
    parsed_with_empty = parse_dotenv(text, allow_empty=True)
    assert parsed_with_empty['EMPTY'] == ''
    assert 'invalid-key' not in parsed_with_empty


def test_load_project_env_guards(tmp_path):
    assert load_project_env(tmp_path) == {}
    (tmp_path / '.env').write_text('API_KEY=secret_val\n', encoding='utf-8')
    assert load_project_env(tmp_path) == {'API_KEY': 'secret_val'}

    # Oversized file rejected
    big_dir = tmp_path / 'big'
    big_dir.mkdir()
    (big_dir / '.env').write_bytes(b'A=' + b'x' * (MAX_DOTENV_BYTES + 10))
    with pytest.raises(ForgeError):
        load_project_env(big_dir)

    # Symlink rejected
    link_dir = tmp_path / 'link'
    link_dir.mkdir()
    secret_target = tmp_path / 'outside.env'
    secret_target.write_text('API_KEY=leaked\n', encoding='utf-8')
    (link_dir / '.env').symlink_to(secret_target)
    with pytest.raises(ForgeError, match='regular file'):
        load_project_env(link_dir)


def test_initialize_project_gitignore_only_on_new_project(tmp_path):
    fresh = tmp_path / 'fresh'
    res = initialize_project(fresh)
    assert '.gitignore' in res['created_paths']
    gi = (fresh / '.gitignore').read_text(encoding='utf-8')
    assert '.env' in gi and '.env.local' in gi

    # existing=True must not touch business files when registering an existing project
    existing_dir = tmp_path / 'existing'
    existing_dir.mkdir()
    (existing_dir / 'README.md').write_text('hello\n', encoding='utf-8')
    initialize_project(existing_dir, existing=True)
    assert not (existing_dir / '.gitignore').exists()


def test_hygiene_checks_env_example_and_secrets(tmp_path):
    root = _make_prompt_project(tmp_path / 'proj', api_key_env='CONCEPT_EVAL_API_KEY', base_url_env='CONCEPT_EVAL_BASE_URL')
    _, control = load_project(root)
    assert declared_prompt_env_names(root) == {'CONCEPT_EVAL_API_KEY', 'CONCEPT_EVAL_BASE_URL'}

    # 1. Missing .env.example flagged under DF-02
    _, diags = check_project_hygiene(root, control, checked_sources={'flows/demo.py'}, parameter_digests={})
    assert any(d['rule'] == 'DF-02' and d['path'] == '.env.example' and 'CONCEPT_EVAL_API_KEY' in d['detail'] for d in diags)

    # 2. Incomplete .env.example flags missing key
    (root / '.env.example').write_text('CONCEPT_EVAL_API_KEY=\n', encoding='utf-8')
    _, diags = check_project_hygiene(root, control, checked_sources={'flows/demo.py'}, parameter_digests={})
    assert any(d['rule'] == 'DF-02' and d['path'] == '.env.example' and 'CONCEPT_EVAL_BASE_URL' in d['detail'] for d in diags)

    # 3. Real secret / non-placeholder value in .env.example rejected
    (root / '.env.example').write_text(
        'CONCEPT_EVAL_API_KEY=sk-proj-abcdefghijklmnopqrstuvwxyz1234\n'
        'CONCEPT_EVAL_BASE_URL=\n',
        encoding='utf-8',
    )
    _, diags = check_project_hygiene(root, control, checked_sources={'flows/demo.py'}, parameter_digests={})
    assert any(d['rule'] == 'DF-02' and d['path'] == '.env.example' and '不应填写实际密钥值' in d['detail'] for d in diags)

    # 4. Clean empty-value .env.example passes even when local .env does NOT exist
    (root / '.env.example').write_text(
        '# template\nCONCEPT_EVAL_API_KEY=\nCONCEPT_EVAL_BASE_URL=\n',
        encoding='utf-8',
    )
    assert not (root / '.env').exists()
    _, diags = check_project_hygiene(root, control, checked_sources={'flows/demo.py'}, parameter_digests={})
    assert not any(d['path'] == '.env.example' for d in diags)

    # 5. Hardcoded secret in configs/*.json rejected
    (root / 'configs/demo.json').write_text(
        '{"api_key": "sk-proj-abcdefghijklmnopqrstuvwxyz1234"}\n',
        encoding='utf-8',
    )
    _, diags = check_project_hygiene(root, control, checked_sources={'flows/demo.py'}, parameter_digests={})
    assert any(d['rule'] == 'DF-02' and d['path'] == 'configs/demo.json' and '硬编码明文密钥' in d['detail'] for d in diags)


def test_manage_project_layout_sync_env_example(tmp_path):
    root = _make_prompt_project(tmp_path / 'proj', api_key_env='CONCEPT_EVAL_API_KEY')
    _, control = load_project(root)
    # Remove .gitignore to confirm sync_env_example ensures it too
    (root / '.gitignore').unlink()
    # Pre-populate .env.example with an accidental value to verify sync clears values safely
    (root / '.env.example').write_text('LEGACY_EXTRA=should-be-cleared\n', encoding='utf-8')

    result = _run_project_layout(root, {'action': 'sync_env_example', 'variables': ['CUSTOM_ENDPOINT_URL']})
    assert result['status'] == 'synced'
    assert result['path'] == '.env.example'
    assert result['variables'] == ['CONCEPT_EVAL_API_KEY', 'CUSTOM_ENDPOINT_URL', 'LEGACY_EXTRA']
    assert result['gitignore_updated'] is True

    content = (root / '.env.example').read_text(encoding='utf-8')
    assert 'CONCEPT_EVAL_API_KEY=\n' in content
    assert 'CUSTOM_ENDPOINT_URL=\n' in content
    assert 'LEGACY_EXTRA=\n' in content
    assert 'should-be-cleared' not in content
    assert '.env' in (root / '.gitignore').read_text(encoding='utf-8')

    # Passes hygiene cleanly (no .env.example or secret diagnostics)
    _, diags = check_project_hygiene(root, control, checked_sources={'flows/demo.py'}, parameter_digests={})
    assert not any(d['path'] == '.env.example' or '硬编码明文密钥' in d['detail'] for d in diags)


def test_worker_environment_loads_project_dotenv_with_whitelist_and_precedence(tmp_path, monkeypatch):
    root = tmp_path / 'proj'
    run_target = root / '.forge/runs/r1234567890abcdef'
    run_target.mkdir(parents=True)
    (root / '.env').write_text(
        'CONCEPT_EVAL_API_KEY=from-project-dotenv\n'
        'UNDECLARED_SECRET=must-not-leak\n',
        encoding='utf-8',
    )
    monkeypatch.setenv('CONCEPT_EVAL_API_KEY', 'from-host-environ')
    monkeypatch.setenv('FALLBACK_HOST_KEY', 'host-only-value')

    # Explicit project_root: project .env overrides host os.environ; host fallback works; undeclared keys excluded
    env = runs.worker_environment(
        tmp_path / 'detached_target',
        credential_names=['CONCEPT_EVAL_API_KEY', 'FALLBACK_HOST_KEY'],
        project_root=root,
    )
    assert env['CONCEPT_EVAL_API_KEY'] == 'from-project-dotenv'
    assert env['FALLBACK_HOST_KEY'] == 'host-only-value'
    assert 'UNDECLARED_SECRET' not in env

    # Inferred project_root from <root>/.forge/runs/<run_id> when project_root omitted
    env_inferred = runs.worker_environment(run_target, credential_names=['CONCEPT_EVAL_API_KEY'])
    assert env_inferred['CONCEPT_EVAL_API_KEY'] == 'from-project-dotenv'
    assert 'UNDECLARED_SECRET' not in env_inferred

    # Missing credential error points user to project .env and .env.example
    with pytest.raises(ForgeError) as exc_info:
        runs.worker_environment(run_target, credential_names=['MISSING_CRED_KEY'])
    msg = str(exc_info.value)
    assert 'Declared credential is unavailable or exceeds budget: MISSING_CRED_KEY' in msg
    assert '.env' in msg and '.env.example' in msg


def test_ensure_gitignore_env_idempotent(tmp_path):
    assert ensure_gitignore_env(tmp_path) is True
    assert ensure_gitignore_env(tmp_path) is False
    gi = (tmp_path / '.gitignore').read_text(encoding='utf-8')
    assert gi.splitlines().count('.env') == 1
    assert gi.splitlines().count('.env.local') == 1


def test_runtime_env_exports_and_thin_compat_reexports():
    import ast
    from demiflow.forge import dependencies as compat_deps, project_env as compat_dotenv, project_io
    from demiflow.forge.runtime import env as runtime_env

    expected_exports = {
        'declaration', 'binding', 'inspect_dependencies', 'validate_package_source',
        'vendor', 'remove', 'verify', 'list_dependencies', 'install', 'install_dependencies',
        'redact_declaration_text', 'redact_dependency_urls', 'module_files',
        'ENVIRONMENT', 'FORMAT', 'PythonSources', 'SharedSourceImports', 'SharedSources',
        'python_runtime_dirs', 'bound_files', 'create_dependency_snapshot', 'current_environment',
        'deployment_modules', 'import_bootstrap', 'install_bound_imports', 'interpreter_identity',
        'launch_confined_python', 'package_parts', 'probe_environment', 'read_sealed',
        'read_source_bytes', 'sealed_root', 'validate_python_executable',
        'verify_interpreter',
    }
    missing = {name for name in expected_exports if not hasattr(runtime_env, name)}
    assert not missing, f'Missing exports in demiflow.forge.runtime.env: {sorted(missing)}'
    # Project-owned .env helpers and the source digest live in the project layer.
    project_owned = {
        'MAX_DOTENV_BYTES', 'declared_prompt_env_names', 'ensure_gitignore_env',
        'find_hardcoded_secret_line', 'is_placeholder_or_empty', 'load_project_env', 'parse_dotenv',
        'source_digest',
    }
    assert not {name for name in project_owned if not hasattr(project_io, name)}
    assert runtime_env.install_dependencies is runtime_env.install
    assert hasattr(compat_deps, '_scan_package')
    assert compat_deps.vendor is runtime_env.vendor
    assert compat_dotenv.parse_dotenv is project_io.parse_dotenv

    env_dir = Path(runtime_env.__file__).resolve().parent
    forbidden_prefixes = (
        'demiflow.forge.development',
        'demiflow.forge.review',
        'demiflow.forge.runs',
        'demiflow.forge.runtime.agents',
        'demiflow.forge.runtime.session',
        'demiflow.workbench',
    )
    for py_file in sorted(env_dir.glob('*.py')):
        tree = ast.parse(py_file.read_text(encoding='utf-8'), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert not alias.name.startswith(forbidden_prefixes), (py_file.name, alias.name)
            elif isinstance(node, ast.ImportFrom):
                if node.level:
                    base = ('demiflow', 'forge', 'runtime', 'env')[:5 - node.level]
                    resolved_mod = '.'.join((*base, *((node.module,) if node.module else ())))
                    for alias in node.names:
                        cand = f'{resolved_mod}.{alias.name}' if resolved_mod else alias.name
                        assert not resolved_mod.startswith(forbidden_prefixes), (py_file.name, resolved_mod)
                        assert not cand.startswith(forbidden_prefixes), (py_file.name, cand)
                elif node.module:
                    assert not node.module.startswith(forbidden_prefixes), (py_file.name, node.module)


def test_a_class_only_pyproject_declaration_verify_and_list_dependencies(tmp_path, monkeypatch):
    import sys
    from demiflow.forge.runtime import env as runtime_env
    from demiflow.forge.runtime.env import interpreter as env_interpreter

    root = tmp_path / 'a_only_proj'
    initialize_project(root)
    (root / 'pyproject.toml').write_text(
        '[project]\n'
        'name = "a-only-proj"\n'
        'version = "0.1.0"\n'
        'dependencies = ["definitely-missing-a-dep-t047>=9.9.0"]\n',
        encoding='utf-8',
    )

    decl = runtime_env.declaration(root)
    assert decl is not None
    assert decl['packages'] == {}
    assert decl['requirements'] == ['definitely-missing-a-dep-t047>=9.9.0']

    orig_probe = env_interpreter.probe_environment

    def forbid_implicit_host_python(*args, **kwargs):
        raise AssertionError('Must not fall back to host sys.executable when python=None')

    monkeypatch.setattr(env_interpreter, 'probe_environment', forbid_implicit_host_python)
    inspected = runtime_env.inspect_dependencies(root, check_environment=True)
    assert inspected['declared'] is True
    assert inspected['environment_skipped'] is True
    assert any('--python' in note for note in inspected['skipped_checks'])

    verified_no_py = runtime_env.verify(root)
    assert verified_no_py['status'] == 'passed'
    assert verified_no_py['dependencies']['environment_skipped'] is True
    assert verified_no_py['dependencies']['packages'] == {}
    assert verified_no_py['dependencies']['requirements'] == ['definitely-missing-a-dep-t047>=9.9.0']
    assert any('--python' in note for note in verified_no_py['skipped_checks'])

    listed_no_py = runtime_env.list_dependencies(root)
    assert listed_no_py['status'] == 'passed'
    assert listed_no_py['declared'] is True
    assert listed_no_py['dependencies']['environment_skipped'] is True
    assert listed_no_py['dependencies']['packages'] == {}
    assert listed_no_py['dependencies']['requirements'] == ['definitely-missing-a-dep-t047>=9.9.0']
    assert any('--python' in note for note in listed_no_py['skipped_checks'])

    monkeypatch.setattr(env_interpreter, 'probe_environment', orig_probe)
    verified_py = runtime_env.verify(root, python=sys.executable)
    assert verified_py['status'] == 'failed'
    assert verified_py['dependencies']['environment_skipped'] is False
    assert any(d['code'] == 'missing_requirement' and 'definitely-missing-a-dep-t047' in d['detail']
               for d in verified_py['diagnostics'])

    listed_py = runtime_env.list_dependencies(root, python=sys.executable)
    assert listed_py['dependencies']['environment_skipped'] is False
    assert any('definitely-missing-a-dep-t047' in item['detail']
               for item in listed_py['dependencies']['missing_requirements'])

    with pytest.raises(ForgeError):
        runtime_env.install_dependencies(root, None)


def test_pep420_namespace_subpackage_vendor_exempt_tmpdir_and_import_bootstrap(tmp_path, monkeypatch):
    import os
    import subprocess
    import sys
    from demiflow.forge.runtime.env import (
        authorize_external_path,
        import_bootstrap,
        inspect_dependencies,
        module_files,
        vendor,
        verify,
    )

    root = tmp_path / 'pep420_proj'
    initialize_project(root)
    fake_home = tmp_path / 'fake_home'
    (fake_home / '.hidden_agent_state' / 'secret_pkg').mkdir(parents=True)
    monkeypatch.setenv('HOME', str(fake_home))
    with pytest.raises(ForgeError, match='private or system directory'):
        authorize_external_path(root, fake_home / '.hidden_agent_state' / 'secret_pkg')
    (root / 'pyproject.toml').write_text(
        '[tool.demiflow.packages]\n'
        'ns_pkg = {source = "vendored", path = "packages/ns_pkg"}\n',
        encoding='utf-8',
    )

    # Place package inside simulated sandbox $TMPDIR beneath a host-denied state root
    host_state = tmp_path / 'demiflow-main-preview-state'
    sandbox_tmp = host_state / 's1' / 'provider' / 'tmp'
    pkg_src = sandbox_tmp / 'ns_pkg_src'
    (pkg_src / 'sub' / 'deep').mkdir(parents=True)
    (pkg_src / '__init__.py').write_text('ROOT_TAG = "top"\n', encoding='utf-8')
    # Subdirectories `sub/` and `sub/deep/` intentionally omit `__init__.py` (PEP 420)
    (pkg_src / 'sub' / 'ops.py').write_text(
        'from .. import ROOT_TAG\n'
        'from .deep import leaf\n'
        'def compute(val: int) -> str:\n'
        '    return f"{ROOT_TAG}:{leaf.BIAS + val}"\n',
        encoding='utf-8',
    )
    (pkg_src / 'sub' / 'deep' / 'leaf.py').write_text('BIAS = 40\n', encoding='utf-8')

    other_allowed = tmp_path / 'other_allowed'
    other_allowed.mkdir()

    vendored = vendor(
        root,
        'ns_pkg',
        pkg_src,
        allowed_roots=(other_allowed,),
        denied_paths=(host_state,),
        exempt_roots=(sandbox_tmp,),
    )
    assert vendored['status'] == 'vendored'
    assert vendored['file_count'] == 3
    assert (root / 'packages/ns_pkg/__init__.py').is_file()
    assert not (root / 'packages/ns_pkg/sub/__init__.py').exists()
    assert not (root / 'packages/ns_pkg/sub/deep/__init__.py').exists()
    assert verify(root)['status'] == 'passed'

    # Also test runtime import_bootstrap against an external copy so we verify external parent is never on sys.path
    ext_parent = tmp_path / 'external_container'
    ext_pkg = ext_parent / 'ns_pkg'
    (ext_pkg / 'sub' / 'deep').mkdir(parents=True)
    for rel in ('__init__.py', 'sub/ops.py', 'sub/deep/leaf.py'):
        (ext_pkg / rel).write_bytes((root / 'packages/ns_pkg' / rel).read_bytes())
    (ext_parent / 'unlisted_sibling.py').write_text('SECRET = 1\n', encoding='utf-8')

    inspected = inspect_dependencies(root)
    ext_pkg_entry = {**inspected['packages']['ns_pkg'], 'path': str(ext_pkg)}
    modules = module_files(root, {'ns_pkg': ext_pkg_entry})
    assert set(modules) == {'ns_pkg', 'ns_pkg.sub.ops', 'ns_pkg.sub.deep.leaf'}

    platform_root = Path(__file__).resolve().parents[1]
    boot_dir = import_bootstrap(tmp_path / 'bootstrap', modules, platform_root=platform_root)
    site_text = (boot_dir / 'sitecustomize.py').read_text(encoding='utf-8')
    assert 'forge/runtime/env/interpreter.py' in site_text

    env = dict(os.environ)
    env['PYTHONPATH'] = os.pathsep.join((str(boot_dir), str(platform_root)))
    check_code = (
        'import sys\n'
        'import ns_pkg.sub\n'
        'from ns_pkg.sub import ops\n'
        'from ns_pkg.sub.deep import leaf\n'
        'assert ops.compute(2) == "top:42"\n'
        'assert leaf.BIAS == 40\n'
        f'assert {str(ext_parent)!r} not in sys.path\n'
        f'assert {str(ext_parent.resolve())!r} not in sys.path\n'
        'try:\n'
        '    import unlisted_sibling\n'
        'except ModuleNotFoundError:\n'
        '    pass\n'
        'else:\n'
        '    raise AssertionError("External parent leaked onto sys.path")\n'
    )
    proc = subprocess.run(
        [sys.executable, '-B', '-c', check_code],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert proc.returncode == 0, (proc.stdout, proc.stderr)


def test_probe_environment_disables_tree_rss_limit_when_sandbox_active(monkeypatch):
    import sys
    from demiflow.forge import platform_worker
    from demiflow.forge.runtime.env import probe_environment

    observed_limits: list = []
    orig_capture = platform_worker.capture

    def spy_capture(*args, **kwargs):
        observed_limits.append(kwargs.get('tree_rss_limit'))
        return orig_capture(*args, **kwargs)

    monkeypatch.setattr(platform_worker, 'capture', spy_capture)

    monkeypatch.delenv('DEMIFLOW_FORGE_SANDBOX_ACTIVE', raising=False)
    probe_environment(sys.executable, {'requirements': [], 'packages': {}}, identity_only=True, confined=False)
    assert observed_limits[-1] == 512 * 1024**2

    monkeypatch.setenv('DEMIFLOW_FORGE_SANDBOX_ACTIVE', '1')
    probe_environment(sys.executable, {'requirements': [], 'packages': {}}, identity_only=True, confined=False)
    assert observed_limits[-1] is None
