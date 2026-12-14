"""Forge's test helpers for project tests (development guide DF-08).

A Flow's ``run()`` never receives its parameter file as written: the platform binds it first, so table and output
URIs arrive as absolute paths with pinned versions and write modes. ``bind`` returns exactly those arguments, so that
a test calls ``run()`` the way a run and the Workbench's "解析执行计划" do. Project tests (``tests/``) may import
this module; Flows and operators depend on the public SDK only.
"""
from __future__ import annotations

import copy
from pathlib import Path

__all__ = ['bind']


def _project_root(start):
    for candidate in (start, *start.parents):
        if (candidate / 'workspace.json').is_file():
            return candidate
    raise ValueError('找不到项目根目录：当前目录及其上级都没有 workspace.json，请传入 root。')


def _redirect(value, targets, root, outputs):
    if type(value) is dict:
        uri = value.get('uri')
        if isinstance(uri, str) and uri in targets:
            path = Path(uri)
            relative = path.relative_to(root) if path.is_relative_to(root) else Path('external') / path.name
            target = outputs / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            redirected = dict(value, uri=str(target))
            if 'mode' in redirected:
                redirected['mode'] = 'create' if redirected['mode'] == 'overwrite' else redirected['mode']
                redirected['expected_version'] = None
            return redirected
        return {key: _redirect(item, targets, root, outputs) for key, item in value.items()}
    if type(value) is list:
        return [_redirect(item, targets, root, outputs) for item in value]
    return value


def bind(entry, params=None, *, root=None, outputs=None):
    """Return the keyword arguments the platform passes to a registered Flow entry's ``run()``.

    The parameter file is bound exactly as for a run (development guide DF-08): input tables become
    ``{"uri": <absolute path>, "version": <int>}`` pinned to their current version, output tables become
    ``{"uri": <absolute path>, "mode": ..., "expected_version": ...}``, registered locations become absolute paths,
    and other values pass through unchanged. Call the Flow with the result instead of the parameter file's text::

        from demiflow.forge.testing import bind
        from flows.answer import run

        def test_answer(tmp_path):
            run(**bind('flows/answer.py:run', 'configs/answer.json', outputs=tmp_path))

    ``entry`` is a Flow entry such as ``'flows/answer.py:run'``; with explicit ``params`` it need not be registered
    yet. ``params`` is a parameter file path relative to the project root or a parameter document as a ``dict``;
    when omitted, the entry's only registered parameter file is used. ``root`` defaults to the nearest directory at or above the current directory that
    contains ``workspace.json``. Input tables must exist, since their versions are pinned. With ``outputs`` (for
    example pytest's ``tmp_path``) every output table is redirected below that directory at its path relative to the
    project root, as a new table: ``overwrite`` becomes ``create`` and ``expected_version`` becomes ``None``; the shape
    ``run()`` receives does not change. Without ``outputs`` the outputs point into the project's ``data/``.
    Raises ``ValueError`` when the entry is malformed or missing, ``params`` is omitted for an entry without exactly
    one registered parameter file, or the parameters do not bind.
    """
    from demiflow.forge import project_workspace as ws
    from demiflow.forge.project import validate_parameter_path
    from demiflow.forge.project_io import read_control
    from demiflow.forge.runtime.env.inspection import inspect_project
    from demiflow.forge.schema import ForgeError

    start = Path(root) if root is not None else _project_root(Path.cwd().absolute())
    root, control, _ = ws.load_workspace(start)
    registered = (control.get('entries') or {}).get(entry)
    if params is None:
        if registered is None:
            raise ForgeError(f'入口 {entry} 未在 workspace.json 登记，没有可用的默认参数文件；'
                             '请用 params 传入参数文件路径或参数文档（dict）', code='not_found')
        if len(registered) > 1:
            raise ForgeError(f'入口 {entry} 登记了多个参数文件，请用 params 指定其一：' + '、'.join(sorted(registered)),
                             code='invalid_request')
        params = registered[0] if registered else None
    if isinstance(params, (str, Path)):
        document = read_control(validate_parameter_path(root, str(params)))
    elif params is None or type(params) is dict:
        document = params
    else:
        raise ForgeError('params 须为参数文件路径或参数文档（dict）', code='invalid_request')
    # Binding pins input tables by reading their metadata, which the platform does only in its bounded inspector.
    import os
    if os.environ.get('DEMIFLOW_FORGE_SANDBOX_ACTIVE') or os.environ.get('DEMIFLOW_FORGE_CONTROL_BINDING'):
        from demiflow.forge.runtime.env.inspection import sandbox_result as result
    else:
        from demiflow.forge.runs.manager import result_table as result
    value = inspect_project('bind_arguments', root, entry=entry, parameters=document, run_result=result)
    arguments = copy.deepcopy(value['arguments'])
    if outputs is not None:
        arguments = _redirect(arguments, set(value['outputs']), Path(root), Path(outputs).absolute())
    return arguments
