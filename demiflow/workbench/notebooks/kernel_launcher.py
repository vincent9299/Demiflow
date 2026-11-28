"""Project-scoped native Jupyter Kernel launcher.

Jupyter Server runs on the workbench Python; each Kernel runs directly on the
project's explicitly registered Python executable without inheriting or falling
back to the host interpreter, and with zero Forge sandbox or runtime coupling.
The project's declared source packages arrive as plain directories, frozen by the
Workbench project registration for this kernel start; the launcher only puts them
first on the Kernel's import path.
The Kernel receives only an allowlisted part of the host environment, so
Workbench credentials and configuration never reach Notebook code.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys

# Host variables a Kernel inherits; everything else stays with the Workbench.
INHERITED_ENVIRONMENT = ('PATH', 'LANG', 'LC_ALL', 'TZ')
RETIRED_READONLY = (
    '此项目仍登记为 Notebook 只读沙箱（readonly），但内核只读隔离已下线；为避免静默以可写方式运行，内核拒绝启动。'
    '请显式将该项目的 Notebook 沙箱设置切换为 off（不受限内核，POST /api/project-notebook-sandbox，mode=off）后重试。'
)


def _fail(message: str) -> None:
    sys.stderr.write(f'[DemiFlow Notebook Kernel] {message}\n')
    sys.stderr.flush()
    raise SystemExit(1)


def _validate_project_python(target_python: object) -> tuple[str, Path]:
    if not isinstance(target_python, str) or not target_python.strip():
        _fail(
            '当前项目尚未配置业务 Python 环境（Notebook 内核不继承平台 Python）。'
            '请在「项目设置」中指定该项目的独立 Python 解释器（需安装 ipykernel）。'
        )
    cleaned = target_python.strip()
    py_path = Path(cleaned)
    if (
        not py_path.is_absolute()
        or '..' in py_path.parts
        or not py_path.is_file()
        or not os.access(py_path, os.X_OK)
    ):
        _fail(f'项目配置的 Python 解释器不可用: {target_python}。请在「项目设置」中重新配置。')
    return cleaned, py_path


def _check_ipykernel(python_path: str, *, env: dict[str, str]) -> None:
    try:
        probe = subprocess.run(
            [python_path, '-I', '-B', '-c', 'from importlib.util import find_spec; assert find_spec("ipykernel")'],
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
            timeout=15,
        )
    except OSError as exc:
        _fail(f'无法启动项目 Python 解释器 ({python_path}): {exc}')
    except subprocess.TimeoutExpired:
        _fail(f'检查项目 Python 的 ipykernel 超时: {python_path}')
    if probe.returncode != 0:
        _fail(
            f'项目配置的 Python 环境 ({python_path}) 缺少 ipykernel，无法启动 Notebook 内核。'
            f'请在该环境中安装 ipykernel（例如：{python_path} -m pip install ipykernel），'
            '或在「项目设置」中更换项目 Python 环境。'
        )


def _controlled_env(*, py_path: Path, root: str, import_paths: list[str], tmp_dir: Path) -> dict[str, str]:
    home_dir = tmp_dir / 'home'
    mpl_dir = tmp_dir / 'matplotlib'
    ipy_dir = tmp_dir / 'ipython'
    for directory in (tmp_dir, home_dir, mpl_dir, ipy_dir):
        directory.mkdir(parents=True, mode=0o700, exist_ok=True)

    env = {key: os.environ[key] for key in INHERITED_ENVIRONMENT if key in os.environ}
    env['PYTHONPATH'] = os.pathsep.join(import_paths)
    env['DEMIFLOW_NOTEBOOK_ROOT'] = root
    env['HOME'] = str(home_dir)
    env['TMPDIR'] = str(tmp_dir)
    env['TEMP'] = str(tmp_dir)
    env['TMP'] = str(tmp_dir)
    env['DEMIFLOW_FORGE_DOMAIN'] = str(tmp_dir / 'forge')
    env['DEMIFLOW_LOCATION_CACHE'] = str(tmp_dir / 'locations')
    env['DEMIFLOW_RESOURCE_ROOT'] = str(tmp_dir / 'resources')
    env['MPLCONFIGDIR'] = str(mpl_dir)
    env['IPYTHONDIR'] = str(ipy_dir)
    env['PYTHONDONTWRITEBYTECODE'] = '1'
    env['PATH'] = os.pathsep.join((str(py_path.parent), env.get('PATH', os.defpath)))
    return env


def main() -> None:
    if len(sys.argv) < 3:
        _fail('Missing kernel config or connection file')
    config_path = Path(sys.argv[1])
    connection_file = sys.argv[2]
    try:
        config = json.loads(config_path.read_text(encoding='utf-8'))
    except (OSError, ValueError) as exc:
        _fail(f'无法读取内核配置文件: {exc}')

    sandbox_mode = config.get('sandbox_mode', 'off')
    if sandbox_mode == 'readonly':
        _fail(RETIRED_READONLY)
    if sandbox_mode != 'off':
        _fail(f'不支持的 Notebook 沙箱模式: {sandbox_mode}')
    if config.get('dependency_error'):
        _fail(f'项目依赖核验失败：{config["dependency_error"]}')
    target_python, py_path = _validate_project_python(config.get('python'))
    try:
        root = str(Path(config['root']).resolve(strict=True))
        code_root = str(Path(config['code_root']).resolve(strict=True))
    except (KeyError, OSError, TypeError) as exc:
        _fail(f'项目工作目录或代码目录无效: {exc}')
    package_paths = config.get('package_paths', [])
    if type(package_paths) is not list or not all(
            type(path) is str and Path(path).is_absolute() and Path(path).is_dir() for path in package_paths):
        _fail(f'Notebook 依赖快照目录无效: {package_paths}')

    tmp_dir = Path(config['tmp_dir'])
    env = _controlled_env(py_path=py_path, root=root, import_paths=[*package_paths, code_root], tmp_dir=tmp_dir)

    os.chdir(root)
    _check_ipykernel(target_python, env=env)
    command = [target_python, '-m', 'ipykernel_launcher', '-f', connection_file]
    os.execve(target_python, command, env)


if __name__ == '__main__':
    main()
