"""Resolve a Flow entry's execution plan the way the platform does, without creating a run.

The parameter file is bound exactly as for a run (``forge.project_bindings``: tables and outputs become absolute,
pinned references), the entry is imported under the read-only source guard and ``run()`` executes once so that the
engine records the plan (``capture_pipeline``); no data is read or written. This is the step the Workbench's
"解析执行计划" and a run's preparation take. ``demiflow forge check`` and the managed loop's turn-end checks run it so
that an author sees, while developing, the error a run would raise (development guide DF-08).
"""
from __future__ import annotations

import importlib
import inspect
from pathlib import Path

from demiflow.forge.schema import ForgeError, diagnostic

MAX_PLAN_PAIRS = 16
_LEGACY_FORMATS = {'demiflow_forge_flow_parameters_v1', 'demiflow_forge_flow_parameters_v2'}


class _Discard:
    def write(self, text):
        return len(text)

    def flush(self):
        pass


def _arguments(root, control, document, table_resolver):
    """The arguments ``run()`` receives, bound as the Workbench plan preview and a run bind them."""
    from demiflow.forge.project_bindings import resolve_arguments

    if not document:
        return {}
    if type(document) is not dict:
        raise ForgeError('Plan parameters must be a JSON object', code='invalid_request')
    if document.get('format') in _LEGACY_FORMATS:
        arguments, _, _, _ = resolve_arguments(root, control, document, table_resolver=table_resolver)
    elif 'format' in document:
        raise ForgeError('Unsupported plan parameter document', code='invalid_request')
    elif set(document) <= {'arguments', 'run_directory'} and type(document.get('arguments')) is dict:
        arguments = document['arguments']
    else:
        arguments, _, _, _ = resolve_arguments(root, control, document, table_resolver=table_resolver)
    return arguments


def capture_plan(root, *, entry, parameters, table_resolver, source_modules=None, dependencies=None):
    """In the inspector process: bind, import under the read-only guard and execute ``run()`` once to record the plan."""
    from contextlib import redirect_stdout

    from demiflow.execution.host.inspection import capture_pipeline
    from demiflow.forge import project_workspace as ws
    from demiflow.forge.pipeline_policy import limits_with
    from demiflow.forge.runtime.env import PythonSources, SharedSources

    root, control, _ = ws.load_workspace(root)
    if entry not in (control.get('entries') or {}):
        raise ForgeError('Entry is not declared by this project', code='not_found')
    target, symbol = ws.validate_entry(root, entry)
    shared = SharedSources(root, {} if source_modules is None else source_modules, dependencies=dependencies)
    sources = PythonSources(root, shared_imports=shared.importer)
    # Bind before importing project code: the table resolver initializes Lance outside the read-only guard.
    arguments = _arguments(root, control, parameters, table_resolver)
    module = sources.entry_module(target)
    sources.install_readonly()
    try:
        with redirect_stdout(_Discard()):
            function = getattr(importlib.import_module(module), symbol)
            if not inspect.isfunction(function) or Path(inspect.getfile(function)) != target:
                raise ForgeError('Entry resolved outside its declared source', code='conflict')

            def construct():
                signature = inspect.signature(function)
                try:
                    signature.bind(**arguments)
                except TypeError as exc:
                    missing = [name for name, p in signature.parameters.items()
                               if p.default is inspect.Parameter.empty and name not in arguments
                               and p.kind not in {p.VAR_POSITIONAL, p.VAR_KEYWORD}]
                    detail = ('参数文件缺少入口参数：' + '、'.join(missing[:16]) if missing
                              else '参数文件的入参与入口参数不匹配：' + str(exc)[:256])
                    raise ForgeError(detail, code='invalid_request') from exc
                return function(**arguments)

            budgets = control.get('budgets') or {}
            result = capture_pipeline(construct, {}, limits=limits_with(policy=budgets), explicit_limits=budgets.keys())
        sources.verify()
    except ModuleNotFoundError as exc:
        raise sources.missing_import(exc) from exc
    except PermissionError as exc:
        raise ForgeError('解析阶段需要写文件、联网或启动进程，已停止。请把这些操作放到 Dataset 执行阶段。',
                         code='operation_rejected') from exc
    return dict(status='passed', entry=entry, kind=result.kind, dag_id=result.compiled.graph.dag_id)


def check_plan(root, entry, params, *, python=None, read_roots=None):
    """Resolve the plan of one registered entry with one of its parameter files, as a run would."""
    from demiflow.forge import project_workspace as ws
    from demiflow.forge.runs.admission import inputs as admit_inputs
    from demiflow.forge.runs.authority import LocalAuthority
    from demiflow.forge.runs.inspector import operation
    from demiflow.forge.runtime.env import deployment_modules

    root = Path(root).absolute()
    where = params or entry
    outcome = dict(entry=entry, params=params)
    try:
        authority = LocalAuthority(str(root), python=str(python) if python else None,
                                   read_roots=tuple(str(p) for p in read_roots) if read_roots else None)
        dependencies = authority.resolve_dependencies(root, verify_files=True, require_environment=True)
    except (ValueError, OSError) as exc:
        return dict(outcome, status='incomplete',
                    diagnostics=[diagnostic('DF-08', where, f'未能解析执行计划（{entry}）：{exc}', status='incomplete')])
    try:
        root, workspace, _ = ws.load_workspace(root)
        _, parameter_path = admit_inputs(root, workspace, entry, params, None)
        parameters = ws.read_control(parameter_path) if parameter_path else {}
        operation('plan_check', root, entry=entry, parameters=parameters,
                  _source_modules=deployment_modules(root), _dependencies=dependencies)
    except (ValueError, OSError, RuntimeError) as exc:
        return dict(outcome, status='failed',
                    diagnostics=[diagnostic('DF-08', where, f'解析执行计划失败（{entry}）：{exc}', status='failed')])
    return dict(outcome, status='passed', diagnostics=[])


def registered_pairs(root, *, entries=None):
    """(entry, parameter file) pairs registered in workspace.json, optionally only for the given entries."""
    from demiflow.forge import project_workspace as ws

    _, control, _ = ws.load_workspace(root)
    pairs = []
    for entry, params in sorted((control.get('entries') or {}).items()):
        if entries is not None and entry not in entries:
            continue
        for path in (sorted(params) if params else [None]):
            pairs.append((entry, path))
    return pairs


def check_plans(root, pairs, *, python=None, read_roots=None):
    """Plan check over several pairs, bounded by MAX_PLAN_PAIRS; the summary says how many were covered."""
    pairs = list(pairs)
    results = [check_plan(root, entry, params, python=python, read_roots=read_roots)
               for entry, params in pairs[:MAX_PLAN_PAIRS]]
    statuses = {item['status'] for item in results}
    status = ('failed' if 'failed' in statuses else 'incomplete' if 'incomplete' in statuses
              else 'passed' if results else 'skipped')
    diagnostics = [d for item in results for d in item['diagnostics']]
    if len(pairs) > MAX_PLAN_PAIRS:
        diagnostics.append(diagnostic('DF-08', 'workspace.json',
                                      f'只解析了前 {MAX_PLAN_PAIRS} 个入口与参数组合（共 {len(pairs)} 个），其余未覆盖。',
                                      status='incomplete'))
        if status == 'passed':
            status = 'incomplete'
    return dict(status=status, covered=len(results), total=len(pairs), diagnostics=diagnostics,
                pairs=[dict(entry=r['entry'], params=r['params'], status=r['status']) for r in results])


__all__ = ['MAX_PLAN_PAIRS', 'capture_plan', 'check_plan', 'check_plans', 'registered_pairs']
