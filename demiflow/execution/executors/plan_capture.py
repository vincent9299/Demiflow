"""Intercept the first Dataset action without starting execution.

The Pipeline entry owner runs trusted construction code inside capture_scope.
This scope owns interception state and unwinds at the first action boundary;
it never fabricates an action result or claims to know later branches.
"""
from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from demiflow.execution.contracts.dataflow import Bounds, CompiledDataflow, RuntimePolicy

_CURRENT = ContextVar('demiflow_plan_capture', default=None)


def current_capture():
    return _CURRENT.get()


class _Captured(BaseException):
    """Unwind construction before data, workers, journals or sinks start."""


class CompileContext:
    fence = None
    attempt = 0
    ref = None

    def __init__(self, limits=None, explicit_limits=None):
        from demiflow.planning.dataflow_policy import execution_limits, declared_limit_keys
        self._limits = execution_limits(limits)
        self.explicit_limits = declared_limit_keys(limits, explicit_limits)

    @property
    def limits(self):
        from demiflow.execution.pipeline.run_context import active_limits
        return active_limits(self, self._limits)

    def check_stop(self):
        return None


@dataclass(frozen=True)
class CapturedAction:
    compiled: CompiledDataflow
    kind: str
    provider: str
    policy: RuntimePolicy
    bounds: Bounds
    entry_completed: bool = False
    submission: dict | None = None


class _Capture:
    def __init__(self, on_compiled=None, *, action_id='preview', limits=None, explicit_limits=None, submission=False):
        self.result = None
        self.context = CompileContext(limits, explicit_limits)
        self.on_compiled = on_compiled
        self.action_id = action_id
        self.submission = submission

    def intercept(self, request, *, execution, provider):
        from demiflow.planning.dataflow_compile import lower_action
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        if self.result is not None:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'construction caught the planning boundary; later actions cannot be guessed')
        policy, bounds, inputs = _compile_environment(request, execution, provider=provider)
        compiled = lower_action(request, bounds=bounds, inputs=inputs, on_compiled=self.on_compiled)
        contract = None
        if self.submission:
            from demiflow.execution.pipeline.managed_native import submission_contract
            contract = submission_contract(request, compiled, bounds=bounds, provider=policy.provider)
        self.result = CapturedAction(compiled, request.kind, policy.provider, policy, bounds, submission=contract)
        raise _Captured()


def _compile_environment(request, execution, *, provider):
    """Resolve the original declared limits without a Run, host or admission."""
    from demiflow.execution.action_driver.services import select_worker_mode
    from demiflow.execution.compiler_support.dataflow_compile_inputs import (
        CompileDefaults, CompileInputs, ReportBindings,
    )
    from demiflow.execution.contracts.dataflow import EXECUTION_LIMITS, execution_ceilings
    from demiflow.execution.pipeline.checked import current
    from demiflow.execution.scheduler.native_limits import resolve_action_limits

    limits, explicit = dict(execution.limits), set(execution.explicit_limits)
    options = {}
    for field, option in (('workers', 'max_active_workers'), ('memory_bytes', 'memory_bytes'),
                          ('default_partitions', 'default_partitions')):
        value = getattr(execution, field)
        if value is not None:
            options[option] = value
    mode = select_worker_mode(request.source, request.plan, execution,
                              provider=provider, limits=limits)
    if mode is not None:
        options['worker_mode'] = mode
    policy, bounds = resolve_action_limits(options=options, limits=limits, explicit=explicit,
        ceilings=execution_ceilings(request.arguments.get(EXECUTION_LIMITS)),
        declared=dict(execution.native_resources) if execution.native_resources is not None else None,
        native_inherited=execution.native_resources_inherited, provider=provider)
    report = current()
    inputs = CompileInputs(defaults=CompileDefaults(batch_rows=execution.batch_rows,
        block_size=execution.block_size, partitions=execution.partitions),
        report=ReportBindings(report) if report is not None else None,
        explicit_limits=execution.explicit_limits,
        aggregate_batch_rows=min(execution.limits['batch_rows'],
                                 execution.batch_rows or execution.limits['batch_rows'],
                                 execution.block_size or execution.limits['batch_rows']))
    return policy, bounds, inputs


@contextmanager
def capture_scope(on_compiled=None, *, limits=None, explicit_limits=None, submission=False):
    """Bind one compile-only interception; the caller owns trusted entry execution."""
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.pipeline.run_context import current_run
    from demiflow.execution.pipeline.checked import current as current_checked
    if current_capture() is not None or current_run() is not None or current_checked() is not None:
        raise DataflowError('INVALID_CONTRACT', 'plan capture cannot nest inside execution or another capture')
    capture = _Capture(on_compiled, action_id='action-1' if submission else 'preview',
                       limits=limits, explicit_limits=explicit_limits, submission=submission)
    token = _CURRENT.set(capture)
    try:
        yield capture
    finally:
        _CURRENT.reset(token)
