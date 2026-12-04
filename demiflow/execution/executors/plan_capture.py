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
    from demiflow.execution.pipeline.execution_config import ExecutionConfig

_CURRENT = ContextVar('demiflow_plan_capture', default=None)


def current_capture():
    return _CURRENT.get()


class _Captured(BaseException):
    """Unwind construction before data, workers, journals or sinks start."""


class CompileContext:
    """Passive limits and the original frozen configuration for one preview.

    Native inheritance records caller-supplied provenance only; this context
    has no RunRef, fence, deployment authority or action admission.
    """

    fence = None
    attempt = 0
    ref = None

    def __init__(self, limits=None, explicit_limits=None, *,
                 execution: ExecutionConfig | None = None,
                 inherited_native_resources: tuple[tuple[str, int | float], ...] | None = None):
        from demiflow.execution.pipeline.execution_config import ExecutionConfig
        from demiflow.planning.dataflow_policy import (
            execution_limits, declared_limit_keys, parse_native_resources, PREFLIGHT_BOUNDS,
        )
        if execution is not None and type(execution) is not ExecutionConfig:
            raise TypeError('capture execution must be an ExecutionConfig')
        self._limits = execution_limits(limits)
        self.explicit_limits = declared_limit_keys(limits, explicit_limits)
        if execution is not None:
            execution.validate_run_ceiling(self._limits, PREFLIGHT_BOUNDS)
        if inherited_native_resources is not None:
            inherited = parse_native_resources(inherited_native_resources)
            if execution is None or execution.native_resources != inherited:
                raise ValueError('Inherited native resources must match the capture configuration')
        self._execution = execution
        # This input comes from the caller's trusted host path. Equality checks
        # preserve that provenance; they do not authenticate or grant a host.
        self._native_resources_inherited = inherited_native_resources is not None

    @property
    def execution(self):
        """The original immutable configuration, without a runtime authority."""
        return self._execution

    @property
    def native_resources_inherited(self):
        """Whether the caller supplied matching trusted native limit provenance."""
        return self._native_resources_inherited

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
    def __init__(self, on_compiled=None, *, action_id='preview', limits=None, explicit_limits=None,
                 submission=False, execution=None, inherited_native_resources=None):
        self.result = None
        self.context = CompileContext(limits, explicit_limits, execution=execution,
                                      inherited_native_resources=inherited_native_resources)
        self.on_compiled = on_compiled
        self.action_id = action_id
        self.submission = submission

    def intercept(self, request, *, execution, provider, node_groups=None):
        from demiflow.planning.dataflow_compile import lower_action
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        if self.result is not None:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'construction caught the planning boundary; later actions cannot be guessed')
        policy, bounds, inputs = _compile_environment(request, execution, provider=provider,
            node_groups=self.context.execution.node_groups if self.context.execution is not None else node_groups)
        compiled = lower_action(request, bounds=bounds, inputs=inputs, on_compiled=self.on_compiled)
        contract = None
        if self.submission:
            from demiflow.execution.pipeline.managed_native import submission_contract
            contract = submission_contract(request, compiled, bounds=bounds, provider=policy.provider)
        self.result = CapturedAction(compiled, request.kind, policy.provider, policy, bounds, submission=contract)
        raise _Captured()


def _compile_environment(request, execution, *, provider, node_groups=None):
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
        node_groups={} if node_groups is None else node_groups,
        aggregate_batch_rows=min(execution.limits['batch_rows'],
                                 execution.batch_rows or execution.limits['batch_rows'],
                                 execution.block_size or execution.limits['batch_rows']))
    return policy, bounds, inputs


@contextmanager
def capture_scope(on_compiled=None, *, limits=None, explicit_limits=None, submission=False,
                  execution: ExecutionConfig | None = None,
                  inherited_native_resources: tuple[tuple[str, int | float], ...] | None = None):
    """Bind a first-action preview with the caller's frozen execution declaration.

    Limits remain ceilings. Optional inherited native values come only from the
    trusted host path and must match ``execution``; they grant no runtime rights.
    Validation precedes entry construction, and exit restores the prior capture.
    """
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.pipeline.run_context import current_run
    from demiflow.execution.pipeline.checked import current as current_checked
    if current_capture() is not None or current_run() is not None or current_checked() is not None:
        raise DataflowError('INVALID_CONTRACT', 'plan capture cannot nest inside execution or another capture')
    capture = _Capture(on_compiled, action_id='action-1' if submission else 'preview',
                       limits=limits, explicit_limits=explicit_limits, submission=submission,
                       execution=execution, inherited_native_resources=inherited_native_resources)
    token = _CURRENT.set(capture)
    try:
        yield capture
    finally:
        _CURRENT.reset(token)
