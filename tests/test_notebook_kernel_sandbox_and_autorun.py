"""Tests for native Jupyter Kernel direct project-Python launch, zero Forge
sandbox coupling, explicit Python enforcement, and Notebook data helpers."""
from __future__ import annotations

import ast
import json
import os
from pathlib import Path
from queue import Empty
import subprocess
import sys
import time

import pytest

import demiflow

REPO_ROOT = Path(demiflow.__file__).resolve().parents[1]
NATIVE_JUPYTER_PYTHON = Path(
    os.environ.get(
        'DEMIFLOW_TEST_NOTEBOOK_PYTHON',
        '/yzp/zhaozy/yangzepeng/0905/_demiflow/envs/native-jupyter-20261119/bin/python',
    )
)


def _kernel_python() -> str:
    if NATIVE_JUPYTER_PYTHON.is_file() and os.access(NATIVE_JUPYTER_PYTHON, os.X_OK):
        return str(NATIVE_JUPYTER_PYTHON)
    return sys.executable


def test_notebooks_package_has_zero_forge_sandbox_coupling_and_retired_files_removed():
    nb_dir = REPO_ROOT / 'demiflow/workbench/notebooks'
    assert not (nb_dir / 'cell_commands.py').exists()
    # card_store is the native per-cell save service registered by server.py, not assistant residue.
    assert (nb_dir / 'card_store.py').is_file()
    assert "'demiflow.workbench.notebooks.card_store'" in (nb_dir / 'server.py').read_text(encoding='utf-8')
    assert (REPO_ROOT / 'demiflow/workbench/web/data-tools.js').is_file()
    # The retired Notebook card assistant UI is removed, not left mounted.
    assert not (REPO_ROOT / 'demiflow/workbench/web/notebook-assistant.js').exists()
    assert not (REPO_ROOT / 'demiflow/workbench/web/notebook-transcript.js').exists()

    launcher_source = (nb_dir / 'kernel_launcher.py').read_text(encoding='utf-8')
    launcher_tree = ast.parse(launcher_source)
    imported_modules: set[str] = set()
    for node in ast.walk(launcher_tree):
        if isinstance(node, ast.Import):
            imported_modules.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported_modules.add(node.module)

    assert not any(mod == 'ctypes' or mod.startswith('demiflow') for mod in imported_modules), imported_modules
    for forbidden_symbol in ('_apply_landlock', '_dependency_snapshot', 'SandboxSpec', 'sandbox-exec'):
        assert forbidden_symbol not in launcher_source

    service_source = (nb_dir / 'service.py').read_text(encoding='utf-8')
    for retired_ref in ('cell_commands', 'project_dependencies'):
        assert retired_ref not in service_source


def test_kernel_launcher_rejects_missing_invalid_or_no_ipykernel_without_host_fallback(tmp_path):
    launcher = REPO_ROOT / 'demiflow/workbench/notebooks/kernel_launcher.py'
    proj = tmp_path / 'proj'
    proj.mkdir()
    runtime_dir = tmp_path / 'runtime'
    runtime_dir.mkdir()
    tmp_dir = tmp_path / 'ktmp'
    conn = runtime_dir / 'conn.json'
    conn.write_text('{}', encoding='utf-8')

    non_exec = tmp_path / 'not_executable_python'
    non_exec.write_text('#!/bin/sh\nexit 0\n', encoding='utf-8')
    non_exec.chmod(0o644)

    bad_configs = [
        ('empty', '', '不继承平台 Python'),
        ('none', None, '不继承平台 Python'),
        ('blank', '   ', '不继承平台 Python'),
        ('relative', 'bin/python', '不可用'),
        ('directory', str(tmp_path), '不可用'),
        ('missing_file', str(tmp_path / 'does_not_exist_python'), '不可用'),
        ('non_executable', str(non_exec), '不可用'),
    ]
    for label, py_value, expected_msg in bad_configs:
        cfg = tmp_path / f'cfg-{label}.json'
        cfg.write_text(json.dumps({
            'python': py_value,
            'root': str(proj),
            'code_root': str(REPO_ROOT),
            'runtime_dir': str(runtime_dir),
            'tmp_dir': str(tmp_dir / label),
        }), encoding='utf-8')
        res = subprocess.run(
            [sys.executable, '-I', '-B', str(launcher), str(cfg), str(conn)],
            capture_output=True,
            text=True,
            timeout=15,
        )
        assert res.returncode != 0, f'Expected failure for {label}'
        assert expected_msg in res.stderr, (label, res.stderr)

    # Fake python missing ipykernel -> explicit error guiding user to install ipykernel.
    fake_py = tmp_path / 'no_ipy_python'
    fake_py.write_text('#!/bin/sh\nexit 1\n', encoding='utf-8')
    fake_py.chmod(0o755)
    cfg_missing = tmp_path / 'cfg-missing-ipy.json'
    cfg_missing.write_text(json.dumps({
        'python': str(fake_py),
        'root': str(proj),
        'code_root': str(REPO_ROOT),
        'runtime_dir': str(runtime_dir),
        'tmp_dir': str(tmp_dir / 'no_ipy'),
    }), encoding='utf-8')
    res2 = subprocess.run(
        [sys.executable, '-I', '-B', str(launcher), str(cfg_missing), str(conn)],
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert res2.returncode != 0
    assert 'ipykernel' in res2.stderr


def test_kernel_launcher_starts_native_ipykernel_directly_with_explicit_project_python(tmp_path):
    from jupyter_client import BlockingKernelClient
    from jupyter_client.connect import write_connection_file
    from demiflow.workbench.notebooks import kernel_launcher

    target_python = _kernel_python()
    probe = subprocess.run(
        [target_python, '-I', '-B', '-c', 'import ipykernel'],
        capture_output=True,
        timeout=15,
    )
    if probe.returncode != 0:
        pytest.skip('ipykernel is not installed in test Python environment')

    root = tmp_path / 'project'
    (root / 'notebooks').mkdir(parents=True)
    state = tmp_path / 'state'
    runtime = state / 'runtime'
    runtime.mkdir(parents=True)
    ktmp = state / 'tmp'
    config = state / 'kernel-config.json'
    config.write_text(json.dumps({
        'python': target_python,
        'root': str(root),
        'code_root': str(REPO_ROOT),
        'runtime_dir': str(runtime),
        'tmp_dir': str(ktmp),
    }), encoding='utf-8')

    connection = str(runtime / 'connection.json')
    write_connection_file(fname=connection)
    client = BlockingKernelClient(connection_file=connection)
    client.load_connection_file()
    env = {
        **os.environ,
        'DEMIFLOW_FORGE_SECRET_TEST': 'should_be_stripped',
        'JUPYTER_TOKEN': 'should_be_stripped',
        'WORKBENCH_HOST_API_KEY_TEST': 'should_be_stripped',
    }
    process = subprocess.Popen(
        [sys.executable, '-I', '-B', kernel_launcher.__file__, str(config), connection],
        cwd=tmp_path,
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        client.start_channels()
        req = client.kernel_info()
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline and process.poll() is None:
            try:
                reply = client.get_shell_msg(timeout=0.5)
            except Empty:
                continue
            if reply['parent_header'].get('msg_id') == req:
                break
        else:
            stderr_out = process.stderr.read().decode(errors='replace') if process.poll() is not None else ''
            raise AssertionError(f'Native project kernel did not answer kernel_info: {stderr_out}')

        check_code = (
            'import os, sys\n'
            'from pathlib import Path\n'
            f'assert Path(sys.executable).resolve() == Path({target_python!r}).resolve(), sys.executable\n'
            f'assert Path.cwd() == Path({str(root)!r}).resolve(), Path.cwd()\n'
            f'assert os.environ["DEMIFLOW_NOTEBOOK_ROOT"] == str(Path({str(root)!r}).resolve())\n'
            f'assert os.environ["HOME"] == str(Path({str(ktmp / "home")!r}))\n'
            'assert "DEMIFLOW_FORGE_SECRET_TEST" not in os.environ\n'
            'assert "JUPYTER_TOKEN" not in os.environ\n'
            'assert "WORKBENCH_HOST_API_KEY_TEST" not in os.environ\n'
            f'assert os.environ["PATH"].split(os.pathsep)[0] == str(Path({target_python!r}).parent)\n'
            'assert not any(m.startswith("demiflow.forge") for m in sys.modules), [m for m in sys.modules if m.startswith("demiflow.forge")]\n'
            'Path("notebooks/direct_write_probe.txt").write_text("native-ok", encoding="utf-8")\n'
        )
        msg_id = client.execute(check_code)
        while True:
            response = client.get_shell_msg(timeout=15)
            if response['parent_header'].get('msg_id') == msg_id:
                assert response['content']['status'] == 'ok', response['content']
                break
        assert (root / 'notebooks/direct_write_probe.txt').read_text(encoding='utf-8') == 'native-ok'
    finally:
        client.stop_channels()
        process.terminate()
        try:
            process.communicate(timeout=7)
        except subprocess.TimeoutExpired:
            process.kill()
            process.communicate(timeout=3)


def test_notebooks_service_writes_clean_kernel_config(tmp_path):
    from types import SimpleNamespace
    from demiflow.workbench.notebooks.service import Notebooks

    root = tmp_path / 'project'
    root.mkdir()
    py_path = _kernel_python()
    projects = {
        'w1': {'python': py_path},
        'w2': {'python': py_path, 'notebook_sandbox': {'mode': 'readonly', 'write_paths': ['data']}},
    }
    dummy_owner = SimpleNamespace(server=SimpleNamespace(inventory=lambda: {'projects': projects}))
    dummy_owner._registration = Notebooks._registration.__get__(dummy_owner, Notebooks)
    for key, mode in (('w1', 'off'), ('w2', 'readonly')):
        state = tmp_path / ('state-' + key)
        state.mkdir(mode=0o700)
        # No kernel started yet: nothing frozen for the launcher.
        Notebooks._write_kernel_config(dummy_owner, key, root, state, {})
        written = json.loads((state / 'kernel-config.json').read_text(encoding='utf-8'))
        assert set(written) == {'python', 'root', 'code_root', 'runtime_dir', 'tmp_dir', 'sandbox_mode'}
        assert written['python'] == py_path
        assert written['root'] == str(root)
        # The registered mode reaches the launcher, which refuses the retired read-only sandbox.
        assert written['sandbox_mode'] == mode


def test_kernel_launcher_refuses_retired_readonly_sandbox_instead_of_running_writable(tmp_path):
    launcher = REPO_ROOT / 'demiflow/workbench/notebooks/kernel_launcher.py'
    proj = tmp_path / 'proj'
    proj.mkdir()
    conn = tmp_path / 'conn.json'
    conn.write_text('{}', encoding='utf-8')
    for mode, expected in (('readonly', 'mode=off'), ('landlock', '不支持的 Notebook 沙箱模式')):
        cfg = tmp_path / f'cfg-{mode}.json'
        cfg.write_text(json.dumps({
            'python': sys.executable,
            'root': str(proj),
            'code_root': str(REPO_ROOT),
            'runtime_dir': str(tmp_path),
            'tmp_dir': str(tmp_path / ('ktmp-' + mode)),
            'sandbox_mode': mode,
        }), encoding='utf-8')
        res = subprocess.run(
            [sys.executable, '-I', '-B', str(launcher), str(cfg), str(conn)],
            capture_output=True, text=True, timeout=15,
        )
        assert res.returncode != 0, mode
        assert expected in res.stderr, (mode, res.stderr)
        # Refused before any kernel environment is prepared or started.
        assert not (tmp_path / ('ktmp-' + mode)).exists()


def test_kernel_launcher_refuses_dependency_error_or_invalid_package_paths(tmp_path):
    launcher = REPO_ROOT / 'demiflow/workbench/notebooks/kernel_launcher.py'
    proj = tmp_path / 'proj'
    proj.mkdir()
    conn = tmp_path / 'conn.json'
    conn.write_text('{}', encoding='utf-8')
    cases = (
        ('error', {'dependency_error': 'External dependency path is outside the host-authorized read scope'},
         'host-authorized read scope'),
        ('relative', {'package_paths': ['sources']}, '依赖快照目录无效'),
        ('missing', {'package_paths': [str(tmp_path / 'missing-snapshot')]}, '依赖快照目录无效'),
    )
    for label, frozen, expected in cases:
        cfg = tmp_path / f'cfg-{label}.json'
        cfg.write_text(json.dumps({
            'python': sys.executable,
            'root': str(proj),
            'code_root': str(REPO_ROOT),
            'runtime_dir': str(tmp_path),
            'tmp_dir': str(tmp_path / ('ktmp-' + label)),
            'sandbox_mode': 'off',
            **frozen,
        }), encoding='utf-8')
        res = subprocess.run(
            [sys.executable, '-I', '-B', str(launcher), str(cfg), str(conn)],
            capture_output=True, text=True, timeout=15,
        )
        assert res.returncode != 0, label
        assert expected in res.stderr, (label, res.stderr)
        # Refused before any kernel environment is prepared or started.
        assert not (tmp_path / ('ktmp-' + label)).exists()


def test_kernel_start_freezes_declared_packages_or_records_the_refusal(tmp_path):
    from types import SimpleNamespace
    from demiflow.workbench.notebooks.service import Notebooks

    root = tmp_path / 'project'
    root.mkdir()
    package = tmp_path / 'ext_lib'
    package.mkdir()
    (package / '__init__.py').write_text('VALUE = 1\n', encoding='utf-8')
    projects = {'w1': {'root': str(root), 'python': sys.executable}}
    host_scope = [str(tmp_path / 'elsewhere')]
    owner = SimpleNamespace(
        server=SimpleNamespace(inventory=lambda: {'projects': projects},
                               source_scope=lambda project, project_root: (host_scope, ())),
        temp=SimpleNamespace(name=str(tmp_path / 'notebook-service')),
    )
    owner._registration = Notebooks._registration.__get__(owner, Notebooks)
    state = tmp_path / 'state'

    # Nothing declared: the kernel gets no package directories.
    assert Notebooks._freeze_dependencies(owner, 'w1', root, state) == {'package_paths': []}
    # A declared package outside this host's read scope: kernels started from now on are refused
    # with the verification error (running kernels keep their frozen sources).
    (root / 'pyproject.toml').write_text(
        f'[tool.demiflow.packages]\next_lib = {{source = "local_ref", path = "{package}"}}\n', encoding='utf-8')
    refused = Notebooks._freeze_dependencies(owner, 'w1', root, state)
    assert set(refused) == {'dependency_error'}
    assert 'host-authorized read scope' in refused['dependency_error']
    assert not (state / 'dependency-kernels').exists()


def test_gateway_freezes_packages_only_for_requests_that_start_a_kernel(tmp_path):
    from email.message import Message
    import threading
    from types import SimpleNamespace
    from demiflow.workbench.notebooks.proxy import route

    class Forwarded(Exception):
        pass

    starts = []

    def get(project, *, initialize=True, kernel_start=False):
        starts.append(kernel_start)
        raise Forwarded

    service = SimpleNamespace(
        lock=threading.RLock(), get=get, credentials=lambda project, root: 'session',
        authorize=lambda project: (tmp_path, {'analysis_execute': True, 'analysis_write': True}),
    )
    origin = 'http://127.0.0.1:8000'
    for method, relative, kernel_start in (
        ('POST', 'api/sessions', True),
        ('PATCH', 'api/sessions/s1', True),
        ('POST', 'api/kernels', True),
        ('POST', 'api/kernels/k1/restart', True),
        ('POST', 'api/kernels/k1/interrupt', False),
        ('DELETE', 'api/kernels/k1', False),
        ('GET', 'api/kernels', False),
        ('PUT', 'api/contents/analysis.ipynb', False),
    ):
        headers = Message()
        headers['Origin'] = origin
        headers['Cookie'] = 'demiflow_notebook=session'
        handler = SimpleNamespace(path='/jupyter/w1/' + relative, command=method, headers=headers,
                                  server=SimpleNamespace(notebooks=service), _request_origin=lambda: origin)
        with pytest.raises(Forwarded):
            route(handler)
        assert starts.pop() is kernel_start, (method, relative)


def test_registry_keeps_legacy_readonly_readable_but_only_switches_to_unrestricted(tmp_path):
    from demiflow.forge.schema import ForgeError
    from demiflow.workbench.projects import registry

    assert registry.validate_notebook_sandbox({}) == {'mode': 'off', 'write_paths': []}
    proj = tmp_path / 'proj'
    reg_path = tmp_path / 'console.json'
    wid = registry.create(reg_path, proj, name='LegacyReadonly')['workspace_id']
    value = json.loads(reg_path.read_text(encoding='utf-8'))
    value['projects'][wid]['notebook_sandbox'] = {'mode': 'readonly', 'write_paths': ['data']}
    reg_path.write_text(json.dumps(value), encoding='utf-8')
    listed = registry.projects(registry.load_registry(reg_path))
    assert listed['projects'][0]['notebook_sandbox'] == {'mode': 'readonly', 'write_paths': ['data']}
    with pytest.raises(ForgeError, match='只读沙箱已下线'):
        registry.set_notebook_sandbox(reg_path, wid, expected=listed['digest'], mode='readonly')
    switched = registry.set_notebook_sandbox(reg_path, wid, expected=listed['digest'], mode='off')
    assert switched['notebook_sandbox'] == {'mode': 'off', 'write_paths': []}
    assert 'notebook_sandbox' not in registry.load_registry(reg_path)['projects'][wid]


def test_worker_business_preview_rejects_missing_explicit_project_python(tmp_path):
    from demiflow.forge.project import initialize_project
    from demiflow.forge.runtime.env.packages import declaration
    from demiflow.forge.schema import ForgeError
    from demiflow.workbench.projects import registry
    from demiflow.workbench.worker import operation

    proj = tmp_path / 'proj'
    reg_path = tmp_path / 'console.json'
    created = registry.create(reg_path, proj, name='NoPyDemo')
    wid = created['workspace_id']
    assert declaration(proj) is None  # forge init's pyproject.toml holds pytest settings only, no dependencies

    # 1. Without authority/python -> refuses instead of silently falling back to sys.executable
    with pytest.raises(ForgeError) as exc_info:
        operation('plan_preview', proj, entry='flows/main.py:run', params=None)
    assert exc_info.value.code == 'operation_rejected'
    with pytest.raises(ForgeError) as exc_info:
        operation('native_submission_inspect', proj, entry='flows/main.py:run', parameters={})
    assert exc_info.value.code == 'operation_rejected'

    # 2. With web registry authority where project has no registered python -> refuses
    web_bootstrap = {
        'format': 'demiflow_forge_run_authority_v1',
        'kind': 'web',
        'root': str(proj.resolve()),
        'workspace_id': wid,
        'registry': str(reg_path.resolve()),
        'action': 'read',
        'ceiling': True,
        'single_grant': False,
    }
    with pytest.raises(ForgeError) as exc_info2:
        operation('plan_preview', proj, _authority=web_bootstrap, entry='flows/main.py:run', params=None)
    assert exc_info2.value.code == 'operation_rejected'


def test_data_sample_limit_guard_and_count_describe():
    from demiflow.workbench.notebooks import data as nb_data

    with pytest.raises(ValueError, match='count\\(\\)'):
        nb_data.sample('runs/demo/table.lance', version=1, limit=1_000_000)

    with pytest.raises(ValueError, match='100'):
        nb_data.project_sample('runs/demo/table.lance', version=1, limit=101)


def test_validate_python_accepts_venv_directory_and_resolves_interpreter(tmp_path):
    from demiflow.forge.schema import ForgeError
    from demiflow.workbench.projects import registry

    env_dir = tmp_path / 'myenv'
    (env_dir / 'bin').mkdir(parents=True)
    py_bin = env_dir / 'bin' / 'python'
    py_bin.write_text('#!/bin/sh\nexit 0\n', encoding='utf-8')
    py_bin.chmod(0o755)

    assert registry.validate_python(str(env_dir)) == str(py_bin)
    assert registry.validate_python(str(env_dir) + '/') == str(py_bin)
    assert registry.validate_python(str(py_bin)) == str(py_bin)

    empty_dir = tmp_path / 'empty_env'
    empty_dir.mkdir()
    with pytest.raises(ForgeError, match='bin/python'):
        registry.validate_python(str(empty_dir))
