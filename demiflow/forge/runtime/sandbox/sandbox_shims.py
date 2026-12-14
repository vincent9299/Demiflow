"""Controller-owned read-only CLI and business-Python shims for Forge sandboxes.

Two strictly separated channels are exposed in a read-only directory on PATH:
1. ``demiflow``: allows ONLY ``demiflow forge ...`` subcommands so the agent uses
   the exact same Forge CLI as terminal/IDE workflows without exposing the host
   Python environment to business code. In restricted mode, ``forge dep vendor``
   and ``forge dep remove`` dispatch through the authenticated one-turn host
   control channel, keeping ``packages/`` and ``.forge/`` OS read-only.
2. ``python`` / ``python3`` / ``pytest``: created ONLY when the project explicitly
   configures its own business Python interpreter. Never falls back to the host
   Python. Installs a pure read-only ``demiflow`` SDK fallback loader, qualified
   project-package resolution, live ``pyproject.toml`` single-package B-class
   loading via ``demiflow.forge.runtime``, declared ``shared-sources.json``
   imports, sandbox-safe pytest defaults, and a pytest plugin (declared as a
   pytest11 entry point of the site directory) that reports each finished pytest
   session's own selection and results over the turn's control channel
   (``forge/tests``), however the session was started.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import secrets
import shlex
import shutil
import sys
import tempfile

from demiflow.forge.io import no_symlinks
from demiflow.forge.runtime.sandbox.policy import development_write_scope
from demiflow.forge.platform_environment import read_bounded
from demiflow.forge.schema import ForgeError


def read_runtime_config(root):
    """Read the calling sandbox's bindings for this project."""
    setting = os.environ.get('DEMIFLOW_FORGE_RUNTIME_CONFIG')
    if not setting:
        return {}
    root = Path(root).resolve()
    path = Path(setting)
    if not path.is_absolute() or '..' in path.parts or path.is_relative_to(root):
        raise ForgeError('Invalid Forge runtime configuration path', code='operation_rejected')
    try:
        config = json.loads(read_bounded(no_symlinks(path), 65536))
    except (OSError, ValueError) as exc:
        raise ForgeError('Cannot read the Forge runtime configuration', code='operation_rejected') from exc
    if not isinstance(config, dict) or config.get('root') != str(root):
        raise ForgeError('Forge runtime configuration belongs to another project. Use the current project root, '
                         'or run `demiflow forge projects --root .` to inspect other registered projects.',
                         code='operation_rejected')
    read_policy = config.get('read_policy')
    if read_policy is not None and read_policy not in {'inherit_os', 'scoped'}:
        raise ForgeError('Invalid Forge runtime read policy', code='operation_rejected')
    if read_policy != 'inherit_os' and config.get('execution_mode') != 'trusted_local' and config.get('allowed_read_roots') is None:
        config['allowed_read_roots'] = []
    for paths in (config.get('allowed_read_roots', []), config.get('denied_paths', [])):
        if paths is None:
            continue
        if not isinstance(paths, list) or any(
            not isinstance(item, str) or not Path(item).is_absolute() or '..' in Path(item).parts for item in paths
        ):
            raise ForgeError('Invalid Forge runtime read scope', code='operation_rejected')
    return config


_FORGE_SHIM_ENTRY = """\
import json
import os
from pathlib import Path
import sys

sdk_root = sys.argv[1]
runtime_cfg = sys.argv[2]
mode = sys.argv[3]
dep_binding_path = sys.argv[4]
readonly_flag = sys.argv[5] == '1'
args = sys.argv[6:]

if not args or args[0] != 'forge':
    sys.stderr.write('开发沙箱仅放行 `demiflow forge ...` 子命令。\\n')
    raise SystemExit(2)
if readonly_flag and (len(args) < 2 or args[1] not in {'context', 'input'}):
    sys.stderr.write('只读沙箱仅放行只读 `demiflow forge context` 与 `demiflow forge input` 子命令。\\n')
    raise SystemExit(2)
if mode == 'restricted' and len(args) >= 2 and args[1] in {'develop', 'session'}:
    sys.stderr.write('受限开发沙箱内禁止嵌套启动新的 `demiflow forge session/develop` 会话。\\n')
    raise SystemExit(2)
if mode == 'restricted' and len(args) >= 2 and args[1] == 'init':
    sys.stderr.write(
        '受限开发沙箱内 `.forge/` 与 `workspace.json` 由宿主受控维护，请勿直接运行 `demiflow forge init`；'
        '创建标准目录或登记入口请使用 `demiflow forge layout ...` 或 `demiflow forge add flow/workflow --register`。\\n'
    )
    raise SystemExit(2)

os.environ['DEMIFLOW_FORGE_RUNTIME_CONFIG'] = runtime_cfg
os.environ['DEMIFLOW_FORGE_CONTROL_BINDING'] = dep_binding_path
sys.path.insert(0, sdk_root)

if mode == 'restricted' and len(args) >= 3 and args[1] == 'dep' and args[2] == 'install':
    sys.stderr.write(
        '受限开发沙箱保持离线；安装 A 类环境依赖须由受信项目所有者在终端显式执行 '
        '`demiflow forge dep install --root <PROJECT> --python <PYTHON>`。\\n'
    )
    raise SystemExit(2)

import click
from demiflow.forge.cli import register

@click.group(name='demiflow')
def _cli():
    pass

register(_cli)
_cli.main(args=args, prog_name='demiflow')
"""

_SITECUSTOMIZE = """\
import importlib.abc
import importlib.machinery
import importlib.util
import json
import os
from pathlib import Path
import sys


def _install():
    binding_path = Path(__file__).resolve().parent.parent / 'py_binding.json'
    if not binding_path.is_file():
        return
    try:
        cfg = json.loads(binding_path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return

    sdk_root = cfg.get('sdk_root')
    project_root = Path(cfg['project_root']) if cfg.get('project_root') else None
    shared_raw = cfg.get('shared_sources') or {}
    allowed_read_roots = cfg.get('allowed_read_roots')
    denied_paths = cfg.get('denied_paths') or ()

    # 1. Pure read-only demiflow SDK fallback (never adds workbench site-packages).
    if sdk_root:
        sdk_pkg = Path(sdk_root) / 'demiflow'
        need_sdk = False
        try:
            spec = importlib.util.find_spec('demiflow')
            if spec is None or not spec.origin or Path(spec.origin).resolve() != (sdk_pkg / '__init__.py').resolve():
                need_sdk = True
            else:
                with open(spec.origin, 'rb'):
                    pass
        except (OSError, ImportError, ValueError):
            need_sdk = True
        if need_sdk and (sdk_pkg / '__init__.py').is_file():
            class _DemiflowSdkFinder(importlib.abc.MetaPathFinder):
                def find_spec(self, fullname, path=None, target=None):
                    if fullname != 'demiflow' and not fullname.startswith('demiflow.'):
                        return None
                    parts = fullname.split('.')[1:]
                    base = sdk_pkg.joinpath(*parts) if parts else sdk_pkg
                    init = base / '__init__.py'
                    if init.is_file():
                        return importlib.util.spec_from_file_location(
                            fullname, str(init),
                            submodule_search_locations=[str(base)],
                        )
                    py = base.with_suffix('.py')
                    if py.is_file():
                        return importlib.util.spec_from_file_location(fullname, str(py))
                    return None
            sys.meta_path.insert(0, _DemiflowSdkFinder())

    # 2. Generic qualified project package resolution (e.g. parent.project.module)
    #    without ever listing blocked ancestor directories.
    if project_root is not None and project_root.is_dir():
        root_str = str(project_root)
        if root_str not in sys.path:
            sys.path.insert(0, root_str)
        root_parts = project_root.parts

        class _ProjectPackageFinder(importlib.abc.MetaPathFinder):
            def __init__(self):
                self._prefix = None

            def _detect_prefix(self, parts):
                if self._prefix is not None:
                    return self._prefix
                max_d = min(4, len(root_parts) - 1, len(parts))
                for depth in range(max_d, 0, -1):
                    cand = root_parts[-depth:]
                    if parts[:depth] == cand and all(p.isidentifier() for p in cand):
                        rem = parts[depth:]
                        if not rem:
                            self._prefix = cand
                            return cand
                        target = project_root.joinpath(*rem)
                        if target.is_dir() or target.with_suffix('.py').is_file():
                            self._prefix = cand
                            return cand
                return None

            def find_spec(self, fullname, path=None, target=None):
                parts = tuple(fullname.split('.'))
                if not parts or parts[0] in sys.stdlib_module_names or parts[0].startswith('_'):
                    return None
                prefix = self._prefix
                if prefix is None:
                    max_d = min(4, len(root_parts) - 1)
                    for depth in range(max_d, 1, -1):
                        cand = root_parts[-depth:]
                        if len(parts) < depth and cand[:len(parts)] == parts and all(p.isidentifier() for p in cand):
                            spec = importlib.machinery.ModuleSpec(fullname, None, is_package=True)
                            spec.submodule_search_locations = []
                            return spec
                    prefix = self._detect_prefix(parts)
                if prefix is None:
                    return None
                if len(parts) < len(prefix) and prefix[:len(parts)] == parts:
                    spec = importlib.machinery.ModuleSpec(fullname, None, is_package=True)
                    spec.submodule_search_locations = []
                    return spec
                if parts[:len(prefix)] != prefix:
                    return None
                rem = parts[len(prefix):]
                base = project_root.joinpath(*rem) if rem else project_root
                init = base / '__init__.py'
                if init.is_file():
                    return importlib.util.spec_from_file_location(
                        fullname, str(init), submodule_search_locations=[str(base)]
                    )
                if base.is_dir():
                    spec = importlib.machinery.ModuleSpec(fullname, None, is_package=True)
                    spec.submodule_search_locations = [str(base)]
                    return spec
                py = base.with_suffix('.py')
                if py.is_file():
                    return importlib.util.spec_from_file_location(fullname, str(py))
                return None

        sys.meta_path.append(_ProjectPackageFinder())

    # 3. LIVE pyproject.toml single-package B-class dependency loader via forge.runtime.
    #    Reads current pyproject.toml at startup so editing local_ref (v1 -> v2) or
    #    vendoring/removing packages takes effect on the very next python/pytest call.
    if project_root is not None and sdk_root and (project_root / 'pyproject.toml').is_file():
        try:
            from demiflow.forge.runtime.env import install_live_project_imports
            install_live_project_imports(
                project_root,
                allowed_roots=allowed_read_roots,
                denied_paths=denied_paths,
                shared_sources=shared_raw,
            )
        except BaseException as exc:
            os.write(2, ('Unable to load project Python dependencies: ' + str(exc) + '. Fix the declaration in '
                         'pyproject.toml ([project].dependencies, [tool.demiflow.packages]) or ask for its external '
                         'path to be authorized, then run the command again; `demiflow forge dep verify --root .` '
                         'shows the details.\\n').encode('utf-8', errors='replace'))
            os._exit(78)

    # 4. Declared read-only shared Python sources (from shared-sources.json).
    if shared_raw:
        shared_paths = {name: Path(p) for name, p in shared_raw.items()}
        namespaces = set()
        for name in shared_paths:
            parent = name.rpartition('.')[0]
            while parent:
                namespaces.add(parent)
                parent = parent.rpartition('.')[0]

        class _DeclaredSharedFinder(importlib.abc.MetaPathFinder):
            def find_spec(self, fullname, path=None, target=None):
                src = shared_paths.get(fullname)
                if src is not None:
                    return importlib.util.spec_from_file_location(
                        fullname, str(src),
                        submodule_search_locations=[] if src.name == '__init__.py' else None,
                    )
                if fullname in namespaces:
                    spec = importlib.machinery.ModuleSpec(fullname, None, is_package=True)
                    spec.submodule_search_locations = []
                    return spec
                return None

        sys.meta_path.append(_DeclaredSharedFinder())

    # 5. Sandbox-safe pytest defaults and a private local resource root.
    os.environ.setdefault('PYTEST_ADDOPTS', '-s -p no:cacheprovider')
    _priv_home = os.environ.get('TMPDIR') or os.environ.get('HOME')
    if _priv_home:
        os.environ.setdefault('DEMIFLOW_RESOURCE_ROOT', str(Path(_priv_home) / 'resources'))

    # 6. Keep pytest config discovery inside project_root so Landlock-blocked
    #    ancestor pytest.ini/pyproject.toml files never crash collection. Run from
    #    inside the project, the rootdir and the conftest boundary are the project
    #    too: pytest otherwise starts collecting at an ancestor (the directory of
    #    an ancestor config, or one holding setup.py) the sandbox cannot list.
    _argv = getattr(sys, 'orig_argv', None) or sys.argv
    if project_root is not None and any('pytest' in str(a) for a in _argv[:4]):
        try:
            if Path.cwd().resolve().is_relative_to(project_root):
                import shlex as _shlex
                _opts = os.environ.get('PYTEST_ADDOPTS', '')
                _given = ' '.join([_opts, *map(str, _argv)])
                _bounds = ['--' + _name + '=' + _shlex.quote(str(project_root))
                           for _name in ('rootdir', 'confcutdir') if '--' + _name not in _given]
                if _bounds:
                    os.environ['PYTEST_ADDOPTS'] = ' '.join([_opts, *_bounds]).strip()
        except OSError:
            pass
        try:
            from _pytest.config import findpaths as _fp
            _orig_load = _fp.load_config_dict_from_file

            def _bounded_load(filepath):
                try:
                    if not Path(filepath).resolve().is_relative_to(project_root):
                        return None
                except OSError:
                    return None
                try:
                    return _orig_load(filepath)
                except PermissionError:
                    return None

            _fp.load_config_dict_from_file = _bounded_load
        except Exception:
            pass


_install()
"""

_PYTEST_PLUGIN = """\
'''Forge test-run record: this pytest session's own selection and results, sent to the development host.

pytest loads this plugin through the pytest11 entry point the sandbox's business-Python site directory declares,
so every pytest session there reports, however it was started (`pytest`, `python -m pytest`, `pytest.main`). It
reads pytest's own results, never the command line text or the terminal output, and sends one bounded record over
the turn's control channel. Skipped and expected-to-fail tests travel with the reason pytest recorded for them.
Without an active turn binding it does nothing, and it never changes a run's outcome.
'''
import json
import os
from pathlib import Path
import socket

import pytest

_BINDING = Path(__file__).resolve().parent.parent / 'py_binding.json'
_NAME = 'demiflow-forge-test-run-recorder'
_FAILING = 20
_SKIPPED = 20
_TEXT = 300


def _settings():
    try:
        cfg = json.loads(_BINDING.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return None, None
    if not isinstance(cfg, dict):
        return None, None
    return cfg.get('project_root'), cfg.get('control_binding')


def pytest_configure(config):
    if hasattr(config, 'workerinput') or config.pluginmanager.has_plugin(_NAME):
        return  # a worker process reports nothing: its controlling session reports the run
    root, binding = _settings()
    if not root or not binding:
        return
    try:
        rootpath = Path(str(getattr(config, 'rootpath', None) or config.rootdir)).resolve()
        if rootpath != Path(root).resolve():
            return  # a pytest run on another directory, such as a test's own sample project
    except (OSError, ValueError, AttributeError):
        return
    config.pluginmanager.register(_Recorder(config, rootpath, binding), _NAME)


class _Recorder:
    def __init__(self, config, root, binding):
        self.config = config
        self.root = root
        self.binding = binding
        self.selected = None
        self.deselected = 0
        self.collect_errors = 0
        self.outcomes = dict(passed=0, failed=0, errors=0, skipped=0, xfailed=0, xpassed=0)
        self.failing = []
        self.skipped = []
        self.reported = set()
        self.answer = None

    def _failed(self, nodeid):
        if len(self.failing) < _FAILING:
            self.failing.append(str(nodeid)[:_TEXT])

    def _skipped(self, report):
        if len(self.skipped) >= _SKIPPED:
            return
        if hasattr(report, 'wasxfail'):
            kind, reason = 'xfail', str(report.wasxfail or '')
        else:
            longrepr = report.longrepr
            kind = 'skip'
            reason = str(longrepr[2] if isinstance(longrepr, tuple) and len(longrepr) == 3 else longrepr or '')
            if reason.startswith('Skipped: '):
                reason = reason[len('Skipped: '):]
        reason = ' '.join(reason.split())[:_TEXT]
        self.skipped.append(dict(nodeid=str(report.nodeid)[:_TEXT], kind=kind, reason=reason))

    def pytest_deselected(self, items):
        self.deselected += len(items)

    def pytest_collectreport(self, report):
        if report.failed:
            self.collect_errors += 1
            self._failed(report.nodeid or '(collection)')
        elif report.skipped:
            self.outcomes['skipped'] += 1  # a whole module skipped while collecting; pytest counts it as one skip
            self._skipped(report)

    def pytest_collection_finish(self, session):
        self.selected = len(session.items)

    def pytest_runtest_logreport(self, report):
        self.reported.add(report.nodeid)
        if report.when == 'call':
            if hasattr(report, 'wasxfail'):
                self.outcomes['xfailed' if report.skipped else 'xpassed'] += 1
                if report.skipped:
                    self._skipped(report)
            elif report.passed:
                self.outcomes['passed'] += 1
            elif report.failed:
                self.outcomes['failed'] += 1
                self._failed(report.nodeid)
            else:
                self.outcomes['skipped'] += 1
                self._skipped(report)
        elif report.failed:
            self.outcomes['errors'] += 1
            self._failed(report.nodeid)
        elif report.when == 'setup' and report.skipped:
            self.outcomes['xfailed' if hasattr(report, 'wasxfail') else 'skipped'] += 1
            self._skipped(report)

    @pytest.hookimpl(tryfirst=True)
    def pytest_sessionfinish(self, session, exitstatus):
        try:
            self.answer = self._send(self._record(session, exitstatus))
        except Exception:
            self.answer = None

    def pytest_terminal_summary(self, terminalreporter):
        notice = (self.answer or {}).get('notice')
        if isinstance(notice, str) and notice:
            try:
                for line in notice.splitlines()[:4]:
                    terminalreporter.write_line(line[:400])
            except Exception:
                pass

    def _record(self, session, exitstatus):
        config, option = self.config, self.config.option
        invocation = Path(str(getattr(getattr(config, 'invocation_params', None), 'dir', None) or os.getcwd()))
        roots, node_ids, outside = [], False, False
        for raw in list(config.args)[:64]:
            path_text, separator, _ = str(raw).partition('::')
            node_ids = node_ids or bool(separator)
            path = Path(path_text)
            if not path.is_absolute():
                path = invocation / path
            try:
                relative = path.resolve().relative_to(self.root).as_posix()
            except (OSError, ValueError):
                outside = True
                continue
            roots.append('' if relative == '.' else relative)
        selected = self.selected or 0
        if config.pluginmanager.hasplugin('dsession'):
            selected = max(selected, len(self.reported))  # with workers the controlling session collects nothing

        def ini(name, limit):
            try:
                return [str(value)[:_TEXT] for value in (config.getini(name) or [])][:limit]
            except (ValueError, KeyError):
                return []

        return dict(
            format='demiflow_forge_test_run_v1',
            pytest=str(getattr(pytest, '__version__', ''))[:32],
            roots=roots[:32],
            outside_roots=outside,
            node_ids=node_ids,
            keyword=str(getattr(option, 'keyword', '') or '')[:_TEXT],
            markexpr=str(getattr(option, 'markexpr', '') or '')[:_TEXT],
            deselected=self.deselected,
            collect_only=bool(getattr(option, 'collectonly', False)),
            testpaths=ini('testpaths', 16),
            python_files=ini('python_files', 16),
            norecursedirs=ini('norecursedirs', 32),
            selected=selected,
            ran=len(self.reported),
            outcomes=dict(self.outcomes),
            collect_errors=self.collect_errors,
            failing=list(self.failing),
            skipped_tests=list(self.skipped),
            exitstatus=int(exitstatus),
            stopped=bool(getattr(session, 'shouldstop', False) or getattr(session, 'shouldfail', False)),
        )

    def _send(self, record):
        try:
            token, turn_id, epoch = json.loads(Path(self.binding).read_text(encoding='utf-8'))
        except (OSError, ValueError, TypeError):
            return None
        endpoint = os.environ.get('DEMIFLOW_CONTROL_ENDPOINT', '')
        if not (token and turn_id and epoch and endpoint):
            return None
        if endpoint.startswith('127.0.0.1:'):
            port = endpoint.split(':', 1)[1]
            if not port.isdigit() or not 1 <= int(port) <= 65535:
                return None
            connection = socket.create_connection(('127.0.0.1', int(port)), timeout=20)
        elif endpoint.startswith('/'):
            connection = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            connection.settimeout(20)
            connection.connect(endpoint)
        else:
            return None
        request = dict(token=token, turn_id=turn_id, epoch=epoch, method='forge/tests', params=record)
        payload = json.dumps(request, ensure_ascii=False, separators=(',', ':')).encode('utf-8')
        if len(payload) > 65535:
            return None
        with connection:
            connection.sendall(payload + b'\\n')
            with connection.makefile('rb') as stream:
                raw = stream.readline(65537)
        response = json.loads(raw.decode('utf-8'))
        if not isinstance(response, dict):
            return None
        if 'error' in response:
            detail = str((response.get('error') or {}).get('message', ''))[:200]
            return dict(notice='[Forge] 本次测试结果未能记录：' + detail)
        result = response.get('result')
        return result if isinstance(result, dict) else None
"""


def _declared_shared_modules(configured) -> dict[str, Path]:
    if not configured:
        return {}
    resolved = {}
    for name, raw_path in configured.items():
        if not isinstance(name, str) or not isinstance(raw_path, str):
            continue
        candidate = Path(raw_path)
        if candidate.is_absolute() and candidate.is_file():
            resolved[name] = candidate.resolve()
    return resolved


class SandboxShims:
    """Lifecycle wrapper for controller-generated read-only Forge sandbox shims.

    The caller supplies already established facts: `project_python` is the validated explicit
    project interpreter and `shared_sources` the host deployment's shared Python source map.
    """

    def __init__(
        self,
        project,
        *,
        execution_mode: str,
        project_python: str | None = None,
        shared_sources: dict | None = None,
        input_access: bool = False,
        allowed_read_roots=None,
        denied_paths=(),
        readonly: bool = False,
    ):
        self.root = Path(project['root']).resolve()
        self.execution_mode = execution_mode
        self.readonly = bool(readonly or project.get('readonly') or project.get('role') == 'readonly')
        self.project_python = project_python if (isinstance(project_python, str) and project_python.strip()) else None
        self.allowed_read_roots = (
            tuple(str(Path(p).resolve()) for p in allowed_read_roots if p)
            if allowed_read_roots is not None else None
        )
        self.denied_paths = tuple(str(Path(p).resolve()) for p in (denied_paths or ()) if p)
        self.directory = Path(tempfile.mkdtemp(prefix='demiflow-dev-shims-'))
        os.chmod(self.directory, 0o700)
        self.bin = self.directory / 'bin'
        self.bin.mkdir(mode=0o700)
        self._dep_binding_path = self.directory / 'dep_control.json'
        self.clear_control_binding()
        sdk_root = str(Path(__file__).resolve().parents[4])

        shared = _declared_shared_modules(shared_sources) if (self.project_python and not self.readonly) else {}
        self.shared_read_paths = tuple(sorted(set(shared.values()), key=str))
        shared_roots = sorted({name.split('.')[0] for name in shared})

        # 1. Always write Forge runtime configuration + restricted `demiflow` CLI shim.
        runtime_cfg_path = self.directory / 'forge_runtime.json'
        write_policy, write_paths = development_write_scope(
            self.root,
            writes=project.get('writes') or (),
            kind=project.get('kind', 'pipeline'),
            phase=project.get('phase', 'implementation'),
            readonly=self.readonly,
        )
        project_root_write = write_policy == 'project_root'
        runtime_cfg = {
            'root': str(self.root),
            'execution_mode': execution_mode,
            'readonly': self.readonly,
            'read_policy': 'scoped' if (self.readonly or self.allowed_read_roots is not None) else 'inherit_os',
            'write_policy': 'project_root' if project_root_write else 'scoped',
            'python': None if self.readonly else self.project_python,
            'allowed_read_roots': list(self.allowed_read_roots) if self.allowed_read_roots is not None else None,
            'denied_paths': list(self.denied_paths),
            'writes': [] if project_root_write else [path.relative_to(self.root).as_posix() for path in write_paths],
            'shared_sources': shared_roots,
            'input_access': bool(input_access),
            'dev_network': False if self.readonly else bool(project.get('dev_network', False)),
        }
        runtime_cfg_path.write_text(json.dumps(runtime_cfg, ensure_ascii=False, indent=2), encoding='utf-8')
        os.chmod(runtime_cfg_path, 0o600)

        if project.get('bridge_method'):
            # Run only the standalone turn client, even when the SDK is inaccessible to the sandbox.
            entry = self.directory / 'control_client.py'
            shutil.copyfile(Path(__file__).with_name('control_client.py'), entry)
            argv = [entry, self._dep_binding_path, project['bridge_method']]
        else:
            entry = self.directory / 'forge_shim_entry.py'
            entry.write_text(_FORGE_SHIM_ENTRY, encoding='utf-8')
            argv = [entry, sdk_root, runtime_cfg_path, execution_mode, self._dep_binding_path,
                    '1' if self.readonly else '0']
        os.chmod(entry, 0o600)
        demiflow_bin = self.bin / 'demiflow'
        command = shlex.join([sys.executable, '-IB', *map(str, argv)])
        demiflow_bin.write_text(f'#!/bin/sh\nexec {command} "$@"\n', encoding='utf-8')
        os.chmod(demiflow_bin, 0o700)

        # Git finds a repository above the project, but the sandbox can read only the project: say so. Review and
        # readonly sandboxes keep exposing only the restricted `demiflow` command.
        development = not self.readonly and project.get('kind') != 'review'
        real_git = shutil.which('git', path=os.pathsep.join(
            p for p in os.environ.get('PATH', os.defpath).split(os.pathsep) if p and Path(p) != self.bin)) if development else None
        if real_git:
            git_bin = self.bin / 'git'
            git_bin.write_text(
                '#!/bin/sh\n'
                f'top=$({shlex.quote(real_git)} rev-parse --show-toplevel 2>/dev/null)\n'
                f'case {shlex.quote(str(self.root))}/ in\n'
                '  "$top"/?*) [ -n "$top" ] && echo "git: this project lies inside the repository $top; the session '
                'sandbox can read only the project, so output for paths outside it is incomplete. Limit git to the '
                'project with a pathspec, e.g. git status --short -- . or git diff -- ." >&2 ;;\n'
                'esac\n'
                f'exec {shlex.quote(real_git)} "$@"\n',
                encoding='utf-8',
            )
            os.chmod(git_bin, 0o700)

        # 2. Only expose business python / pytest shims when explicitly configured in developer mode.
        if self.project_python and not self.readonly:
            site_dir = self.directory / 'site'
            site_dir.mkdir(mode=0o700)
            binding_path = self.directory / 'py_binding.json'
            binding = {
                'sdk_root': sdk_root,
                'project_root': str(self.root),
                'allowed_read_roots': list(self.allowed_read_roots) if self.allowed_read_roots is not None else None,
                'denied_paths': list(self.denied_paths),
                'shared_sources': {name: str(path) for name, path in sorted(shared.items())},
                'control_binding': str(self._dep_binding_path),
            }
            binding_path.write_text(json.dumps(binding, ensure_ascii=False), encoding='utf-8')
            os.chmod(binding_path, 0o600)

            sitecustomize = site_dir / 'sitecustomize.py'
            sitecustomize.write_text(_SITECUSTOMIZE, encoding='utf-8')
            os.chmod(sitecustomize, 0o600)
            test_run_plugin = site_dir / '_demiflow_test_run.py'
            test_run_plugin.write_text(_PYTEST_PLUGIN, encoding='utf-8')
            os.chmod(test_run_plugin, 0o600)
            # pytest loads plugins from the pytest11 entry points of the distributions on sys.path: declaring one
            # here reaches exactly the processes that import this site directory, and no other interpreter.
            entry = site_dir / 'demiflow_forge_test_run-1.dist-info'
            entry.mkdir(mode=0o700)
            for name, text in (
                ('METADATA', 'Metadata-Version: 2.1\nName: demiflow-forge-test-run\nVersion: 1\n'
                             'Summary: Forge development sandbox: reports each pytest session result to the host\n'),
                ('entry_points.txt', '[pytest11]\ndemiflow-forge-test-run = _demiflow_test_run\n'),
            ):
                (entry / name).write_text(text, encoding='utf-8')
                os.chmod(entry / name, 0o600)

            py_script = (
                '#!/bin/sh\n'
                f'export PYTHONPATH={shlex.quote(str(site_dir))}"${{PYTHONPATH:+:$PYTHONPATH}}"\n'
                'if [ -z "${PYTEST_ADDOPTS:-}" ]; then\n'
                '  export PYTEST_ADDOPTS="-s -p no:cacheprovider"\n'
                'fi\n'
                'if [ -z "${DEMIFLOW_RESOURCE_ROOT:-}" ] && [ -n "${TMPDIR:-}" ]; then\n'
                '  export DEMIFLOW_RESOURCE_ROOT="${TMPDIR%/}/resources"\n'
                'fi\n'
                f'exec {shlex.quote(self.project_python)} "$@"\n'
            )
            for name in ('python', 'python3'):
                target = self.bin / name
                target.write_text(py_script, encoding='utf-8')
                os.chmod(target, 0o700)

            pytest_bin = self.bin / 'pytest'
            pytest_bin.write_text(
                '#!/bin/sh\n'
                f'exec {shlex.quote(str(self.bin / "python"))} -m pytest "$@"\n',
                encoding='utf-8',
            )
            os.chmod(pytest_bin, 0o700)

    def set_control_binding(self, token: str, turn_id: str, epoch: str) -> None:
        payload = json.dumps([token, turn_id, epoch])
        tmp = self.directory / ('.dep-control-' + secrets.token_hex(6) + '.json')
        tmp.write_text(payload, encoding='utf-8')
        os.chmod(tmp, 0o600)
        os.replace(tmp, self._dep_binding_path)

    def clear_control_binding(self) -> None:
        payload = json.dumps(['', '', ''])
        tmp = self.directory / ('.dep-control-' + secrets.token_hex(6) + '.json')
        tmp.write_text(payload, encoding='utf-8')
        os.chmod(tmp, 0o600)
        os.replace(tmp, self._dep_binding_path)

    @property
    def read_paths(self) -> tuple[Path, ...]:
        return self.shared_read_paths

    @property
    def runtime_paths(self) -> tuple[Path, ...]:
        return (self.directory,)

    def close(self) -> None:
        shutil.rmtree(self.directory, ignore_errors=True)
