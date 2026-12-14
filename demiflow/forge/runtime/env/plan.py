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

from demiflow.forge.schema import ForgeError
from demiflow.forge.project_bindings import bind_document

READONLY_REJECTION = '解析阶段需要写文件、联网或启动进程，已停止。请把这些操作放到 Dataset 执行阶段。'


class _Discard:
    def write(self, text):
        return len(text)

    def flush(self):
        pass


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
