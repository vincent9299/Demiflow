"""Explicit compile defaults and report context for one action."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Callable, Mapping
from types import MappingProxyType

from demiflow.execution.contracts.execution_shares import (
    ExecutionLimits, freeze_control_bindings, freeze_control_replay,
)

if TYPE_CHECKING:
    from demiflow.data.plan import LogicalPlan
    from demiflow.data.sources import SourcePlan


@dataclass(frozen=True, kw_only=True)
class CompileAction:
    """A passive action declaration, with no run, host or execution authority.

    Preview, submission inspection and explain use the original compiler with
    explicit CompileInputs. Runtime requests retain their authenticated type.
    Terminal programs and sinks belong to graph operators, never this carrier.
    """
    kind: str
    source: SourcePlan
    plan: LogicalPlan
    arguments: Mapping
    action_id: str
    sink: None = field(default=None, init=False, repr=False)
    programs: tuple = field(default=(), init=False, repr=False)

    def __post_init__(self):
        from demiflow.data.plan import LogicalPlan
        from demiflow.data.sources import SourcePlan
        from demiflow.execution.contracts.dataflow import (
            _ACTION_KINDS, _enum, _ident, _json_map, thaw_json, validate_take, validate_take_all,
        )
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        if not isinstance(self.source, SourcePlan) or type(self.plan) is not LogicalPlan:
            raise DataflowError('INVALID_CONTRACT', 'CompileAction requires a SourcePlan and LogicalPlan')
        _enum(self.kind, 'CompileAction.kind', _ACTION_KINDS)
        _ident(self.action_id, 'CompileAction.action_id')
        object.__setattr__(self, 'arguments', _json_map(thaw_json(self.arguments), 'CompileAction.arguments'))
        try:
            if self.kind == 'take':
                validate_take(self.arguments.get('limit', 20), self.arguments.get('format', 'rows'))
            elif self.kind == 'take_all':
                validate_take_all(self.arguments.get('max_rows'), self.arguments.get('max_bytes'))
        except ValueError as exc:
            raise DataflowError('INVALID_CONTRACT', str(exc)) from exc


@dataclass(frozen=True)
class CompileDefaults:
    """Defaults a plan takes from the executor that requested it. ``None`` means "not provided".

    ``batch_rows``  the local kernel's batch size. It is the default batch size of
                    ``map_batches`` and the task batch size of task-scoped kernels
                    (8192 when absent).
    ``block_size``  the executor's block size. It is the default batch size of
                    ``map_batches`` only when ``batch_rows`` is absent or zero.
    ``partitions``  the local kernel's partition count. It is the block count of a
                    ``random_shuffle`` that declares none.
    """
    batch_rows: int | None = None
    block_size: int | None = None
    partitions: int | None = None

    @property
    def map_batch_size(self):
        return self.batch_rows or self.block_size

    @property
    def task_batch_rows(self):
        return self.batch_rows or 8192


class ReportBindings:
    """The four questions the compiler asks a report context. Read-only and lazy.

    A report key is ``(action_id, report_node_id, report_occurrence)``. Bindings
    are held by object identity: a source or an operation the compiler creates
    itself (a zero-row take, the key-only side of exclude_keys) has none.
    """
    __slots__ = ('_context',)

    def __init__(self, context):
        self._context = context

    def source(self, source):
        """The report key bound to this source object, or ``None``."""
        return self._context.source_bindings.get(id(source))

    def operation(self, operation):
        """The report key bound to this operation object, or ``None``."""
        return self._context.operation_bindings.get(id(operation))

    def observed(self, key) -> bool:
        """Whether the report has an observation under this key."""
        return key in self._context.observations

    def reused(self, key) -> bool:
        """Whether the observation under this key says the result was reused."""
        return self._context.observations.get(tuple(key), {}).get("state") == "reused"


def _source_schema_reader():
    from demiflow.execution.sources.materialized_input import literal_schema
    return literal_schema


def _source_fixed_dataset_reader():
    from demiflow.execution.sources.snapshots import declared_fixed_dataset_source
    return declared_fixed_dataset_source


@dataclass(frozen=True)
class CompileInputs:
    defaults: CompileDefaults = CompileDefaults()
    report: ReportBindings | None = None
    source_schema: Callable = field(default_factory=_source_schema_reader)
    # Execution limits the caller declared rather than took by default. A
    # declared row/batch/state ceiling keeps a relational kernel's full window.
    explicit_limits: frozenset[str] = frozenset()
    control_declarations: Mapping[str, str] = field(default_factory=dict)
    control_replay: tuple[tuple[int, str, ExecutionLimits], ...] | None = None
    node_groups: Mapping[str, int] = field(default_factory=dict)
    source_fixed_dataset: Callable = field(default_factory=_source_fixed_dataset_reader)
    # Frozen original limit for AggregateOp; passive capture has no request.execution.
    aggregate_batch_rows: int | None = None

    def __post_init__(self):
        if (self.aggregate_batch_rows is not None and
                (type(self.aggregate_batch_rows) is not int or not 0 < self.aggregate_batch_rows < 2**63)):
            from demiflow.execution.contracts.dataflow_errors import DataflowError
            raise DataflowError('INVALID_CONTRACT', 'aggregate_batch_rows requires a positive original limit')
        object.__setattr__(self, 'control_declarations', freeze_control_bindings(self.control_declarations))
        object.__setattr__(self, 'control_replay', freeze_control_replay(self.control_replay))
        if not isinstance(self.node_groups, Mapping) or len(self.node_groups) > 65536:
            from demiflow.execution.contracts.dataflow_errors import DataflowError
            raise DataflowError('INVALID_CONTRACT', 'node groups require a bounded mapping')
        groups = {}
        for name, limit in self.node_groups.items():
            ExecutionLimits(limit, group=name)
            groups[name] = limit
        object.__setattr__(self, 'node_groups', MappingProxyType(groups))


def compile_inputs(request, *, control_declarations=None, control_replay=None, node_groups=None) -> CompileInputs:
    """Combine frozen execution defaults with the driver's control declarations.

    Control mappings are copied and frozen. The caller supplies the run table
    and any original topology replay; this helper does not allocate or commit IDs.
    """
    from demiflow.execution.pipeline.checked import current
    context = current()
    execution = request.execution
    from demiflow.planning.dataflow_policy import DEFAULT_LIMITS
    limits = execution.limits if execution.limits is not None else DEFAULT_LIMITS
    aggregate_rows = min(limits['batch_rows'], execution.batch_rows or limits['batch_rows'],
                         execution.block_size or limits['batch_rows'])
    return CompileInputs(
        defaults=CompileDefaults(batch_rows=execution.batch_rows,
                                 block_size=execution.block_size,
                                 partitions=execution.partitions),
        report=ReportBindings(context) if context is not None else None,
        explicit_limits=execution.explicit_limits,
        control_declarations={} if control_declarations is None else control_declarations,
        control_replay=control_replay,
        node_groups={} if node_groups is None else node_groups,
        aggregate_batch_rows=aggregate_rows,
    )
