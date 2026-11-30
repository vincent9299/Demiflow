"""Explicit compile defaults and report context for one action."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Callable, Mapping

from demiflow.execution.contracts.execution_shares import (
    ExecutionLimits, freeze_control_bindings, freeze_control_replay,
)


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

    def __post_init__(self):
        object.__setattr__(self, 'control_declarations', freeze_control_bindings(self.control_declarations))
        object.__setattr__(self, 'control_replay', freeze_control_replay(self.control_replay))


def compile_inputs(request) -> CompileInputs:
    """Resolve the compiler's report binding using the request's frozen inputs."""
    from demiflow.execution.pipeline.checked import current
    context = current()
    execution = request.execution
    return CompileInputs(
        defaults=CompileDefaults(batch_rows=execution.batch_rows,
                                 block_size=execution.block_size,
                                 partitions=execution.partitions),
        report=ReportBindings(context) if context is not None else None,
        explicit_limits=execution.explicit_limits,
    )
