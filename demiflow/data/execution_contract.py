"""In-process SDK requests and host port; no execution owner is imported here.

These requests carry the original declarations, not a persisted plan format.
Only the selected executor interprets them and owns an action's lifetime.
"""
from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any, Callable, Iterable, Literal, Mapping, Protocol, TYPE_CHECKING, Iterator, TypeAlias, overload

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
class Count(_DatasetAction):
    pass


@dataclass(frozen=True)
class Materialize(_DatasetAction):
    pass


@dataclass(frozen=True)
class Take(_DatasetAction):
    limit: int
    format: str

    def __post_init__(self):
        validate_take(self.limit, self.format)


@dataclass(frozen=True)
class TakeAll(_DatasetAction):
    max_rows: int
    max_bytes: int

    def __post_init__(self):
        validate_take_all(self.max_rows, self.max_bytes)


TAKE_FORMATS = ("rows", "default", "numpy", "pandas", "pyarrow")


def validate_take(limit, format):
    if type(limit) is not int or limit < 0:
        raise ValueError("Dataset.take n must be a non-negative integer")
    if type(format) is not str or format not in TAKE_FORMATS:
        raise ValueError("Dataset.take format must be rows, default, numpy, pandas or pyarrow")


def validate_take_all(max_rows, max_bytes):
    if type(max_rows) is not int or max_rows < 0:
        raise ValueError("Dataset.take_all max_rows must be a non-negative integer")
    if type(max_bytes) is not int or max_bytes <= 0:
        raise ValueError("Dataset.take_all max_bytes must be a positive integer")


@dataclass(frozen=True)
class RequireColumns(_DatasetAction):
    columns: list[str]
    exact: bool


@dataclass(frozen=True)
class Aggregate(_DatasetAction):
    aggregates: tuple[AggregateFnV2, ...]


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


@dataclass(frozen=True)
class Schema(_DatasetAction):
    fetch_if_missing: bool


@dataclass(frozen=True)
class Columns(_DatasetAction):
    fetch_if_missing: bool


@dataclass(frozen=True)
class SizeBytes(_DatasetAction):
    pass


@dataclass(frozen=True)
class WriteDatasink(_DatasetAction):
    sink: Datasink
    native_options: NativeOptions | None


@dataclass(frozen=True)
class WriteLance(_DatasetAction):
    spec: LanceWriteSpec
    native_options: NativeOptions | None


@dataclass(frozen=True)
class WriteFile(_DatasetAction):
    format: Literal['parquet', 'json', 'csv']
    path: str
    options: Mapping[str, Any]
    native_options: NativeOptions | None


@dataclass(frozen=True)
class RunStream(_DatasetAction):
    on_progress: Callable[..., Any] | None
    on_drain: Callable[..., Any] | None
    log_every: int
    cancellation: Any
    stall_timeout: float | None
    stop_file: Any
    source_batch_size: int | None


@dataclass(frozen=True)
class Run(_DatasetAction):
    """Consume the declared Dataset once, returning its confirmed RunResult.

    Progress/drain callbacks and cancellation remain driver-local. Batch sizing
    belongs to ExecutionConfig and is not an override on this request.
    """
    on_progress: Callable[..., Any] | None
    on_drain: Callable[..., Any] | None
    log_every: int
    cancellation: Any
    stall_timeout: float | None
    stop_file: Any

    def __post_init__(self):
        import math
        if type(self.log_every) is not int or self.log_every < 0:
            raise ValueError("log_every must be a nonnegative integer")
        if self.stall_timeout is not None and (
                type(self.stall_timeout) not in (int, float)
                or not math.isfinite(self.stall_timeout) or self.stall_timeout <= 0):
            raise ValueError("stall_timeout must be finite and positive")
        for hook in (self.on_progress, self.on_drain):
            if hook is not None and not callable(hook):
                raise TypeError("run callbacks must be callable")


ActionSpec = (
    Count | Materialize | Take | TakeAll | RequireColumns |
    Aggregate | IterRows | IterBatches | Schema | Columns |
    SizeBytes | WriteDatasink | WriteLance | WriteFile | RunStream | Run
)


# Native schema, batch and aggregate values retain their backend-defined types.
# The overloads retain precise returns for actions with a common value contract.
ActionResult: TypeAlias = "int | list[object] | list[dict[str, Any]] | Iterator[object] | MaterializedHandle | LanceWriteReceipt | StreamStats | RunResult | object | None"


class ExecutionPort(Protocol):
    """Only the host capabilities actually consumed by SDK assembly."""
    @overload
    def execute(self, request: Run) -> RunResult: ...
    @overload
    def execute(self, request: Count | SizeBytes) -> int: ...
    @overload
    def execute(self, request: TakeAll) -> list[object]: ...
    @overload
    def execute(self, request: RequireColumns | WriteDatasink | WriteFile) -> None: ...
    @overload
    def execute(self, request: Columns) -> list[str] | None: ...
    @overload
    def execute(self, request: Materialize) -> MaterializedHandle: ...
    @overload
    def execute(self, request: IterRows | IterBatches) -> Iterator[object]: ...
    @overload
    def execute(self, request: WriteLance) -> LanceWriteReceipt: ...
    @overload
    def execute(self, request: RunStream) -> StreamStats: ...
    @overload
    def execute(self, request: Take | Schema | Aggregate) -> Any: ...
    def execute(self, request: ActionSpec) -> ActionResult: ...
    def prepare_input(self, request: InputSpec) -> MaterializedHandle: ...
    def schema(self, source: SourcePlan, plan: LogicalPlan, *, fetch_if_missing: bool = True) -> Any: ...
    def columns(self, source: SourcePlan, plan: LogicalPlan, *, fetch_if_missing: bool) -> list[str] | None: ...
    def stats(self, source: SourcePlan, plan: LogicalPlan) -> str: ...
    def execution_metadata(self, source: SourcePlan, plan: LogicalPlan) -> ExecutionMetadata | None: ...
    def operator_llm_usage(self) -> dict[str, int]: ...
    def close(self) -> None: ...



class PlanView(Protocol):
    """In-process rebinding view; persistent plans still hold the original Dataset."""
    _source: SourcePlan
    _plan: LogicalPlan

    def replace_plan(self, source: SourcePlan, plan: LogicalPlan) -> PlanView: ...


@dataclass(frozen=True)
class CheckpointReadBinding:
    source: SourcePlan
    plan: LogicalPlan
    reference: Mapping[str, str | int] | None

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


def normalize_batch_format(value: str | None) -> str:
    """The SDK and its action adapter use the same original format check."""
    formats = {'default', 'numpy', 'pandas', 'pyarrow'}
    normalized = 'default' if value is None else str(value)
    if normalized not in formats:
        raise ValueError(f'batch_format must be one of {sorted(formats)}')
    return normalized
