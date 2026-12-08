"""In-process SDK requests and host port; no execution owner is imported here.

These requests carry the original declarations, not a persisted plan format.
Only the selected executor interprets them and owns an action's lifetime.
"""
from __future__ import annotations

from ..execution.contracts.dataflow import TAKE_FORMATS, validate_take, validate_take_all

from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any, Callable, Iterable, Literal, Protocol, TYPE_CHECKING, Iterator, TypeAlias, overload

if TYPE_CHECKING:
    from .aggregate import AggregateFnV2
    from .datasink import Datasink
    from .native_options import NativeOptions
    from .plan import LogicalPlan
    from .sources import SourcePlan
    from ..lance.model import LanceWriteSpec, LanceWriteReceipt
    from ..execution.contracts.dataflow import MaterializedHandle, RunResult
    from demiflow.execution.journal.stream import StreamStats
    from .stats import ExecutionMetadata


@dataclass(frozen=True)
class InputSpec:
    kind: Literal['public_items', 'items', 'arrow', 'numpy', 'pandas']
    value: Any
    override_num_blocks: int | None = None


@dataclass(frozen=True)
class _DatasetAction:
    source: SourcePlan
    plan: LogicalPlan


@dataclass(frozen=True)
class Materialize(_DatasetAction):
    pass


@dataclass(frozen=True)
class Take(_DatasetAction):
    """Consume up to limit rows in the requested format; rows is the default."""
    limit: int
    format: str = "rows"

    def __post_init__(self):
        validate_take(self.limit, self.format)


@dataclass(frozen=True)
class TakeAll(_DatasetAction):
    max_rows: int
    max_bytes: int

    def __post_init__(self):
        validate_take_all(self.max_rows, self.max_bytes)


@dataclass(frozen=True)
class IterRows(_DatasetAction):
    pass


@dataclass(frozen=True)
class IterBatches(_DatasetAction):
    prefetch_batches: int
    batch_size: int | None
    batch_format: str | None
    normalized_format: str
    drop_last: bool

    def __post_init__(self):
        if type(self.prefetch_batches) is not int or self.prefetch_batches < 0:
            raise ValueError('iter_batches prefetch_batches must be a nonnegative integer')
        if self.batch_size is not None and (type(self.batch_size) is not int or self.batch_size <= 0):
            raise ValueError('iter_batches batch_size must be a positive integer or None')
        if type(self.drop_last) is not bool:
            raise TypeError('iter_batches drop_last must be a bool')


@dataclass(frozen=True)
class Run(_DatasetAction):
    """Consume the declared Dataset once, returning its confirmed RunResult.

    Progress/drain callbacks and cancellation remain driver-local. Batch sizing
    belongs to ExecutionConfig. Execution and run selection are driver-local
    declarations interpreted by the existing execution owner, not wire fields.
    """
    on_progress: Callable[..., Any] | None
    on_drain: Callable[..., Any] | None
    log_every: int
    cancellation: Any
    stall_timeout: float | None
    stop_file: Any
    execution: Any = None
    directory: Any = None
    resume: Any = None

    def __post_init__(self):
        import math
        if type(self.log_every) is not int or self.log_every < 0:
            raise ValueError("log_every must be a nonnegative integer")
        if self.stall_timeout is not None:
            try:
                valid = (type(self.stall_timeout) in (int, float)
                         and math.isfinite(self.stall_timeout) and self.stall_timeout > 0)
            except OverflowError:
                valid = False
            if not valid:
                raise ValueError("stall_timeout must be finite and positive")
        for hook in (self.on_progress, self.on_drain):
            if hook is not None and not callable(hook):
                raise TypeError("run callbacks must be callable")


ActionSpec = Materialize | Take | TakeAll | IterRows | IterBatches | Run


# Native schema, batch and aggregate values retain their backend-defined types.
# The overloads retain precise returns for actions with a common value contract.
ActionResult: TypeAlias = "list[object] | Iterator[object] | MaterializedHandle | RunResult | object"


class ExecutionPort(Protocol):
    """Only the host capabilities actually consumed by SDK assembly."""
    @property
    def declaration_scope(self) -> object:
        """Passive composition identity owned by the original host/run binding."""
        ...
    @overload
    def execute(self, request: Run) -> RunResult: ...
    @overload
    def execute(self, request: TakeAll) -> list[object]: ...
    @overload
    def execute(self, request: Materialize) -> MaterializedHandle: ...
    @overload
    def execute(self, request: IterRows | IterBatches) -> Iterator[object]: ...
    @overload
    def execute(self, request: Take) -> Any: ...
    def execute(self, request: ActionSpec) -> ActionResult: ...
    def prepare_input(self, request: InputSpec) -> MaterializedHandle: ...
    def schema(self, source: SourcePlan, plan: LogicalPlan) -> Any | None: ...
    def stats(self, source: SourcePlan, plan: LogicalPlan) -> str: ...
    def execution_metadata(self, source: SourcePlan, plan: LogicalPlan) -> ExecutionMetadata | None: ...
    def close(self) -> None: ...


class PlanView(Protocol):
    """In-process rebinding view; persistent plans still hold the original Dataset."""
    _source: SourcePlan
    _plan: LogicalPlan

    def _replace_plan(self, source: SourcePlan, plan: LogicalPlan) -> PlanView: ...


# One context slot shared by SDK assembly and Pipeline drivers. No default host
# is constructed here: selection remains the existing public assembly's job.
_current_executor: ContextVar[ExecutionPort | None] = ContextVar('demiflow_dataset_executor', default=None)


@contextmanager
def _use_executor(executor: ExecutionPort):
    token = _current_executor.set(executor)
    try:
        yield
    finally:
        _current_executor.reset(token)


def same_declaration_scope(left, right) -> bool:
    """Compare original port identities without selecting or starting a host."""
    if left is right:
        return True
    scope = getattr(left, 'declaration_scope', None)
    return scope is not None and scope == getattr(right, 'declaration_scope', None)


def normalize_batch_format(value: str | None) -> str:
    """The SDK and its action adapter use the same original format check."""
    formats = {'default', 'numpy', 'pandas', 'pyarrow'}
    normalized = 'default' if value is None else str(value)
    if normalized not in formats:
        raise ValueError(f'batch_format must be one of {sorted(formats)}')
    return normalized
