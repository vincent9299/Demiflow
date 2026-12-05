"""Resolve a Flow entry's execution plan the way the platform does, without creating a run.

The parameter file is bound exactly as for a run (``forge.project_bindings``: tables and outputs become absolute,
pinned references), the entry is imported under the read-only source guard and ``run()`` executes once so that the
engine records the plan (``capture_pipeline``); no data is read or written.

``guarded_plan`` is that step. The Workbench's "解析执行计划" builds its views inside it, and ``demiflow forge check``
and the managed loop's turn-end checks run it through ``check_plan`` in the Forge inspector, so all three bind the
same arguments and report the same errors: an author sees, while developing, the error a run would raise (development
guide DF-08). Run preparation compiles its submission contract separately (``native_submission.inspect_submission``).
"""
from __future__ import annotations

from contextlib import contextmanager
import hashlib
import importlib
import inspect
from pathlib import Path

from demiflow.forge.schema import ForgeError, diagnostic

MAX_PLAN_PAIRS = 16
READONLY_REJECTION = '解析阶段需要写文件、联网或启动进程，已停止。请把这些操作放到 Dataset 执行阶段。'
_LEGACY_FORMATS = {'demiflow_forge_flow_parameters_v1', 'demiflow_forge_flow_parameters_v2'}


class _Discard:
    def write(self, text):
        return len(text)

    def flush(self):
        pass


def bind_document(root, control, document, table_resolver, *, targets=None):
    """The arguments ``run()`` receives for a parameter document, bound as a run binds them; ``None`` means none.

    ``targets``, when given, receives the bound output targets (absolute URI -> mode and expected version).
    """
    from demiflow.forge.project_bindings import resolve_arguments

    if document is None:
        return {}
    if type(document) is not dict:
        raise ForgeError('Plan parameters must be a JSON object', code='invalid_request')
    if document.get('format') in _LEGACY_FORMATS:
        # Preserve the same declared resource binding as native run preparation.
        arguments, _, bound, _ = resolve_arguments(root, control, document, table_resolver=table_resolver)
    elif 'format' in document:
        raise ForgeError('Unsupported plan parameter document', code='invalid_request')
    elif set(document) <= {'arguments', 'run_directory'} and type(document.get('arguments')) is dict:
        arguments, bound = document['arguments'], {}
    else:
        arguments, _, bound, _ = resolve_arguments(root, control, document, table_resolver=table_resolver)
    if targets is not None:
        targets.update(bound)
    count = 0

    def visit(value, depth=0):
        nonlocal count
        count += 1
        if count > 4096 or depth > 16:
            raise ForgeError('Plan parameters exceed structural budget', code='resource_limit')
        if type(value) is dict:
            for child in value.values():
                visit(child, depth + 1)
        elif type(value) is list:
            for child in value:
                visit(child, depth + 1)

    visit(arguments)
    return arguments


def _describe_missing(missing, exc):
    if not missing:
        return '参数文件的入参与入口参数不匹配：' + str(exc)[:256]
    return '参数文件缺少入口参数：' + '、'.join(missing[:16])


class GuardedPlan:
    """An entry imported under the read-only guard, ready to execute ``run()`` once to record its plan."""

    def __init__(self, *, function, arguments, engine_capture, limits, explicit_limits, describe_missing,
                 sources, shared, target, entry_sha256):
        self._function, self._arguments, self._describe_missing = function, arguments, describe_missing
        self._engine_capture, self._limits, self._explicit_limits = engine_capture, limits, explicit_limits
        self.sources, self.shared, self.target, self.entry_sha256 = sources, shared, target, entry_sha256

    def capture(self, *, on_compiled=None):
        """Execute ``run()`` once inside the engine's capture and return the captured action."""
        function, arguments = self._function, self._arguments

        def construct():
            signature = inspect.signature(function)
            try:
                signature.bind(**arguments)
            except TypeError as exc:
                missing = [name for name, p in signature.parameters.items()
                           if p.default is inspect.Parameter.empty and name not in arguments
                           and p.kind not in {p.VAR_POSITIONAL, p.VAR_KEYWORD}]
                raise ForgeError(self._describe_missing(missing, exc), code='invalid_request') from exc
            return function(**arguments)

        return self._engine_capture(construct, {}, on_compiled=on_compiled, limits=self._limits,
                                    explicit_limits=self._explicit_limits)


@contextmanager
def guarded_plan(root, control, entry, *, bind, source_modules=None, dependencies=None, describe_missing=None):
    """Prepare the platform's plan-resolution step for one declared entry and yield a ``GuardedPlan``.

    ``bind()`` returns the arguments ``run()`` receives. It runs before any project import: table resolution
    initializes Lance outside the read-only guard, and no row scan or output creation happens there. The entry is
    then imported under the guard. Inside the block stdout is discarded, ``plan.capture()`` executes ``run()`` once,
    and callers may build views of the captured plan. Leaving the block verifies that no project source changed.
    Write, network and process attempts surface as ``READONLY_REJECTION``; missing imports name the module.
    ``describe_missing(missing, exc)`` words a parameter mismatch for the caller's audience.
    """
    from contextlib import redirect_stdout

    from demiflow.execution.host.inspection import capture_pipeline
    from demiflow.forge import project_workspace as ws
    from demiflow.forge.pipeline_policy import limits_with
    from demiflow.forge.runtime.env import PythonSources, SharedSources

    budgets = control.get('budgets') or {}
    target, symbol = ws.validate_entry(root, entry)
    shared = SharedSources(root, {} if source_modules is None else source_modules, dependencies=dependencies)
    sources = PythonSources(root, shared_imports=shared.importer)
    entry_sha256 = hashlib.sha256(sources.read(target)).hexdigest()
    arguments = bind()
    module = sources.entry_module(target)
    sources.install_readonly()  # fail closed, before ANY project import/construction
    try:
        with redirect_stdout(_Discard()):
            function = getattr(importlib.import_module(module), symbol)
            if not inspect.isfunction(function) or Path(inspect.getfile(function)) != target:
                raise ForgeError('Entry resolved outside its declared source', code='conflict')
            yield GuardedPlan(
                function=function, arguments=arguments, engine_capture=capture_pipeline,
                limits=limits_with(policy=budgets), explicit_limits=budgets.keys(),
                describe_missing=describe_missing or _describe_missing,
                sources=sources, shared=shared, target=target, entry_sha256=entry_sha256)
        sources.verify()
    except ModuleNotFoundError as exc:
        raise sources.missing_import(exc) from exc
    except PermissionError as exc:
        raise ForgeError(READONLY_REJECTION, code='operation_rejected') from exc


def bind_arguments(root, *, entry, parameters, table_resolver):
    """In the inspector process: ``run()``'s arguments for one declared entry and parameter document (``None``: none).

    Binding pins input tables by reading their metadata, which the platform only does in a bounded worker. The result
    also lists the bound output URIs.
    """
    from demiflow.forge import project_workspace as ws

    from demiflow.forge.project import validate_entry

    root, control, _ = ws.load_workspace(root)
    if entry not in (control.get('entries') or {}):
        source, _ = validate_entry(root, entry)  # an entry being written binds before its registration
        if not source.is_file():
            raise ForgeError(f'Entry module does not exist: {entry}', code='not_found')
    targets = {}
    arguments = bind_document(root, control, parameters, table_resolver, targets=targets)
    return dict(arguments=arguments, outputs=sorted(targets))


def capture_plan(root, *, entry, parameters, table_resolver, source_modules=None, dependencies=None):
    """In the inspector process: resolve one declared entry's plan for one parameter document (``None``: none)."""
    from demiflow.forge import project_workspace as ws

    root, control, _ = ws.load_workspace(root)
    if entry not in (control.get('entries') or {}):
        raise ForgeError('Entry is not declared by this project', code='not_found')
    with guarded_plan(
        root, control, entry,
        bind=lambda: bind_document(root, control, parameters, table_resolver),
        source_modules=source_modules, dependencies=dependencies,
    ) as plan:
        result = plan.capture()
    return dict(status='passed', entry=entry, kind=result.kind, dag_id=result.compiled.graph.dag_id)


PLAN_WORKERS = 3
_UNRESOLVED = object()


def _plan_dependencies(root, python, read_roots):
    from demiflow.forge.runs.authority import LocalAuthority
    authority = LocalAuthority(str(root), python=str(python) if python else None,
                               read_roots=tuple(str(p) for p in read_roots) if read_roots else None)
    return authority.resolve_dependencies(root, verify_files=True, require_environment=True)


def check_plan(root, entry, params, *, python=None, read_roots=None, dependencies=_UNRESOLVED, source_modules=None):
    """Resolve the plan of one registered entry with one of its parameter files, as a run would.

    ``dependencies`` and ``source_modules``, when a caller already resolved them for this project, are reused.
    """
    from demiflow.forge import project_workspace as ws
    from demiflow.forge.runs.admission import inputs as admit_inputs
    from demiflow.forge.runs.inspector import operation
    from demiflow.forge.runtime.env import deployment_modules

    root = Path(root).absolute()
    where = params or entry
    outcome = dict(entry=entry, params=params)
    try:
        if dependencies is _UNRESOLVED:
            dependencies = _plan_dependencies(root, python, read_roots)
    except (ValueError, OSError) as exc:
        return dict(outcome, status='incomplete',
                    diagnostics=[diagnostic('DF-08', where, f'未能解析执行计划（{entry}）：{exc}', status='incomplete')])
    try:
        root, workspace, _ = ws.load_workspace(root)
        _, parameter_path = admit_inputs(root, workspace, entry, params, None)
        parameters = ws.read_control(parameter_path) if parameter_path else None
        operation('plan_check', root, entry=entry, parameters=parameters,
                  _source_modules=deployment_modules(root) if source_modules is None else source_modules,
                  _dependencies=dependencies)
    except (ValueError, OSError, RuntimeError) as exc:
        return dict(outcome, status='failed',
                    diagnostics=[diagnostic('DF-08', where, f'解析执行计划失败（{entry}）：{exc}')])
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
    """Plan check over several pairs, bounded by MAX_PLAN_PAIRS; the summary says how many were covered.

    The project's dependencies and modules are resolved once for all pairs. Each pair resolves its plan in its own
    inspection process, so up to PLAN_WORKERS of them run at the same time; results keep the pairs' order.
    """
    import contextvars
    from concurrent.futures import ThreadPoolExecutor
    from demiflow.forge.runs import inspector
    from demiflow.forge.runtime.env import deployment_modules

    pairs = list(pairs)
    selected = pairs[:MAX_PLAN_PAIRS]
    shared = {}
    if len(selected) > 1:
        try:
            shared = dict(dependencies=_plan_dependencies(Path(root).absolute(), python, read_roots),
                          source_modules=deployment_modules(Path(root).absolute()))
        except (ValueError, OSError):
            shared = {}  # each pair reports the failure with its own entry

    def one(pair):
        return check_plan(root, *pair, python=python, read_roots=read_roots, **shared)

    if len(selected) > 1 and inspector._HOST_OPERATION is None:
        contexts = [contextvars.copy_context() for _ in selected]
        with ThreadPoolExecutor(max_workers=min(PLAN_WORKERS, len(selected))) as pool:
            results = list(pool.map(lambda item: item[0].run(one, item[1]), zip(contexts, selected)))
    else:
        results = [one(pair) for pair in selected]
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


__all__ = [
    'GuardedPlan', 'MAX_PLAN_PAIRS', 'PLAN_WORKERS', 'READONLY_REJECTION', 'bind_arguments', 'bind_document', 'capture_plan', 'check_plan',
    'check_plans', 'guarded_plan', 'registered_pairs',
]
