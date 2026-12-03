"""Backend-neutral logical plan for demiflow datasets.

The plan is immutable and contains no execution logic. Backends compile the
same source + plan into their native execution model.
"""

from __future__ import annotations

import functools
from demiflow.execution.contracts.dataflow_errors import DataflowError

import inspect
import copy
import math
import uuid
from dataclasses import dataclass, field
from typing import Any, Callable, Mapping, Optional, Sequence, Tuple
from .native_options import NativeOptions


@dataclass(frozen=True)
class CallableSpec:
    """A function, callable instance, or callable class plus construction args."""

    target: Callable[..., Any]
    constructor_args: Tuple[Any, ...] = ()
    constructor_kwargs: Mapping[str, Any] = field(default_factory=dict)
    call_args: Tuple[Any, ...] = ()
    call_kwargs: Mapping[str, Any] = field(default_factory=dict)
    runtime_contract: Mapping[str, Any] | None = None

    @classmethod
    def create(
        cls,
        target: Callable[..., Any],
        *,
        fn_args: Optional[Sequence[Any]] = None,
        fn_kwargs: Optional[Mapping[str, Any]] = None,
        fn_constructor_args: Optional[Sequence[Any]] = None,
        fn_constructor_kwargs: Optional[Mapping[str, Any]] = None,
    ) -> "CallableSpec":
        if not callable(target):
            raise TypeError("Dataset transform requires a callable")
        if not inspect.isclass(target) and (fn_constructor_args or fn_constructor_kwargs):
            raise TypeError("fn_constructor_args/kwargs require a callable class")
        return cls(
            target=target,
            constructor_args=tuple(fn_constructor_args or ()),
            constructor_kwargs=dict(fn_constructor_kwargs or {}),
            call_args=tuple(fn_args or ()),
            call_kwargs=dict(fn_kwargs or {}),
        )

    @property
    def name(self) -> str:
        return getattr(self.target, "__name__", self.target.__class__.__name__)

    @property
    def is_class(self) -> bool:
        return inspect.isclass(self.target)

    def instantiate(self) -> Callable[..., Any]:
        if self.is_class:
            return self.target(*self.constructor_args, **dict(self.constructor_kwargs))
        if not inspect.isfunction(self.target) and not inspect.ismethod(self.target):
            return copy.deepcopy(self.target)
        return self.target


class LogicalOp:
    """Marker base for typed logical operations."""


def _validate_execution_limits(replica, node, group):
    """Validate SDK declaration scalars before legacy stream coercions.

    The logical declaration layer uses the neutral value contract only; it
    neither creates nor obtains a live execution authority.
    """
    from demiflow.execution.contracts.execution_shares import ExecutionLimits
    return ExecutionLimits(replica, node, group)


def _initialize_execution_control(operation):
    """Validate one passive declaration and retain its construction-only token."""
    options = getattr(operation, 'stream_options', None) or operation
    limits = _validate_execution_limits(getattr(options, 'concurrency', 1),
                             getattr(options, 'node_concurrency', None),
                             getattr(options, 'concurrency_group', None))
    if limits.node is not None or limits.group is not None:
        if operation._execution_token is None:
            object.__setattr__(operation, '_execution_token', uuid.uuid4().hex)
    elif operation._execution_token is not None:
        raise ValueError('an execution token requires a shared execution limit')


@dataclass(frozen=True)
class MapStreamOptions:
    """Explicit local streaming policy; absence preserves ordinary lazy map."""

    concurrency: int = 1
    queue_depth: int | None = None
    execution: str = "inline"
    catch: Tuple[type[Exception], ...] = ()
    label: str | None = None
    callable_scope: str = "stage"
    row_result: str | None = None
    hard_timeout: float | None = None
    node_concurrency: int | None = None
    concurrency_group: str | None = None
    request_policy: str | None = None

    def __post_init__(self):
        from .batch_options import validate_request_policy
        validate_request_policy(self.request_policy)
        _validate_execution_limits(self.concurrency, self.node_concurrency, self.concurrency_group)
        for name in ("concurrency", "queue_depth"):
            value = getattr(self, name)
            if name == "queue_depth" and value is None:
                continue
            if type(value) is not int or value < 1:
                raise ValueError(f"map {name} must be a positive integer")
        if self.execution not in ("inline", "thread"):
            raise ValueError("map execution must be 'inline' or 'thread'")
        if self.callable_scope not in ("stage", "worker"):
            raise ValueError("map callable_scope must be 'stage' or 'worker'")
        if self.label is not None and (not isinstance(self.label, str) or not self.label.strip()):
            raise ValueError("map label must be a non-empty string")
        if not isinstance(self.catch, tuple) or any(
            not isinstance(exc, type) or not issubclass(exc, Exception) for exc in self.catch
        ):
            raise TypeError("map catch must be a tuple of Exception classes; cancellation is never caught")
        if self.row_result not in (None, 'mapping'):
            raise ValueError('map must declare mapping row results')
        if self.hard_timeout is not None and (type(self.hard_timeout) not in (int, float)
                or not math.isfinite(self.hard_timeout) or self.hard_timeout <= 0):
            raise ValueError('map hard_timeout must be finite and positive')
        if self.hard_timeout is not None and self.execution == 'thread':
            raise ValueError('map hard_timeout requires an asynchronous inline callable')

    def validate_callable(self, spec):
        if self.callable_scope == "worker" and not spec.is_class:
            raise TypeError("map callable_scope='worker' requires a callable class and fn_constructor_args/kwargs")
        asynchronous = is_async_callable(spec.target)
        async_generator = _is_async_generator_callable(spec.target)
        if (asynchronous or async_generator) and (self.execution == 'thread' or self.row_result is None):
            raise TypeError('map thread and legacy synchronous execution require a synchronous callable')
        if self.hard_timeout is not None and (self.execution == 'thread' or not asynchronous):
            raise ValueError('map hard_timeout requires an asynchronous inline callable')


def is_async_callable(target) -> bool:
    """Inspect a declaration without invoking an instance descriptor."""
    owner = target if inspect.isclass(target) else type(target)
    call = inspect.getattr_static(owner, '__call__', None)
    if type(call) in (staticmethod, classmethod):
        call = call.__func__
    return inspect.iscoroutinefunction(target) or inspect.iscoroutinefunction(call)


def _is_async_generator_callable(target) -> bool:
    """An async generator cannot be driven by the synchronous thread adapter."""
    owner = target if inspect.isclass(target) else type(target)
    call = inspect.getattr_static(owner, '__call__', None)
    if type(call) in (staticmethod, classmethod):
        call = call.__func__
    return inspect.isasyncgenfunction(target) or inspect.isasyncgenfunction(call)


@dataclass(frozen=True)
class MapOp(LogicalOp):
    callable: CallableSpec
    native_options: NativeOptions | None = None
    stream_options: MapStreamOptions | None = None
    cache: Mapping[str, Any] | None = field(default=None, kw_only=True)
    _execution_token: str | None = field(default=None, repr=False, compare=False, kw_only=True)

    def __post_init__(self):
        _initialize_execution_control(self)


@dataclass(frozen=True)
class FlatMapOp(LogicalOp):
    callable: CallableSpec
    native_options: NativeOptions | None = None
    concurrency: int = field(default=1, kw_only=True)
    node_concurrency: int | None = field(default=None, kw_only=True)
    concurrency_group: str | None = field(default=None, kw_only=True)
    request_policy: str | None = field(default=None, kw_only=True)
    _execution_token: str | None = field(default=None, repr=False, compare=False, kw_only=True)

    def __post_init__(self):
        from .batch_options import validate_request_policy
        validate_request_policy(self.request_policy)
        _initialize_execution_control(self)


@dataclass(frozen=True)
class MapBatchesOp(LogicalOp):
    callable: CallableSpec
    batch_size: Optional[int] = None
    batch_format: str = "default"
    zero_copy_batch: bool = False
    native_options: NativeOptions | None = None
    concurrency: int = field(default=1, kw_only=True)
    node_concurrency: int | None = field(default=None, kw_only=True)
    concurrency_group: str | None = field(default=None, kw_only=True)
    _execution_token: str | None = field(default=None, repr=False, compare=False, kw_only=True)

    batch_semantics: str = field(default='batch_dependent', kw_only=True)
    flush_interval: float | None = field(default=None, kw_only=True)
    queue_depth: int | None = field(default=None, kw_only=True)
    catch: tuple[type[Exception], ...] = field(default=(), kw_only=True)
    label: str | None = field(default=None, kw_only=True)
    hard_timeout: float | None = field(default=None, kw_only=True)
    request_policy: str | None = field(default=None, kw_only=True)

    def __post_init__(self):
        from .batch_options import batch_options
        batch_options(vars(self))
        _initialize_execution_control(self)


@dataclass(frozen=True)
class BoundMapOp(LogicalOp):
    callable: CallableSpec
    inputs: Mapping[str, str]
    output: Optional[str] = None
    outputs: Optional[Mapping[str, str]] = None
    native_options: NativeOptions | None = None
    stream_options: MapStreamOptions | None = None
    cache: Mapping[str, Any] | None = field(default=None, kw_only=True)
    _execution_token: str | None = field(default=None, repr=False, compare=False, kw_only=True)

    def __post_init__(self):
        _initialize_execution_control(self)


@dataclass(frozen=True)
class FilterOp(LogicalOp):
    callable: CallableSpec
    native_options: NativeOptions | None = None
    concurrency: int = field(default=1, kw_only=True)
    node_concurrency: int | None = field(default=None, kw_only=True)
    concurrency_group: str | None = field(default=None, kw_only=True)
    request_policy: str | None = field(default=None, kw_only=True)
    _execution_token: str | None = field(default=None, repr=False, compare=False, kw_only=True)

    def __post_init__(self):
        from .batch_options import validate_request_policy
        validate_request_policy(self.request_policy)
        _initialize_execution_control(self)


class StreamStage:
    """Optional defaults for ordinary callable actors; no runtime inheritance is required.

    Dataset.map reads passive policy fields, with explicit arguments taking
    precedence. The actor owns its callback and lifecycle; the shared kernel
    owns admission, state and cleanup. Descriptor-based policies are rejected.
    """

    label: str | None = None
    concurrency: int = 1
    queue_depth: int | None = None
    catch: tuple = ()          # 认缺异常白名单：命中只计数不断链
    hard_timeout: float | None = None
                               # 单行算子调用硬超时（秒，None=不启用，
                               # 活性层 2026-09-14）：超时该行计 miss

    async def __call__(self, row):
        raise NotImplementedError


@dataclass(frozen=True)
class DeduplicateOp(MapOp):
    """Online keyed uniqueness, retaining durable first-arrival ownership."""
    on: Tuple[str, ...] = ()
    key: str = ''
    output: str = 'deduplication'


@dataclass(frozen=True)
class AgentMapOp(MapOp):
    """One ordinary map with a declared row-local operator environment."""
    environment: Any = None


@dataclass(frozen=True)
class EmbeddingMapOp(MapBatchesOp):
    """Native embeddings using the ordinary fixed-batch declaration and lifecycle."""
    model_contract: Mapping[str, Any] = field(default_factory=dict)
    inputs: Mapping[str, str] = field(default_factory=dict)
    output: str = 'embedding'


@dataclass(frozen=True)
class StreamGroupBatchesOp(MapBatchesOp):
    on: Tuple[str, ...] = ()
    output: str = 'items'
    chunk_bytes: int = 32 * 1024**2
    max_groups: int = 64
    buffer_bytes: int = 64 * 1024**2


@dataclass(frozen=True)
class LimitOp(LogicalOp):
    limit: int


@dataclass(frozen=True)
class SelectColumnsOp(LogicalOp):
    columns: Tuple[str, ...]


@dataclass(frozen=True)
class DropColumnsOp(LogicalOp):
    columns: Tuple[str, ...]


@dataclass(frozen=True)
class RenameColumnsOp(LogicalOp):
    names: Tuple[str, ...] | Mapping[str, str]


@dataclass(frozen=True)
class RandomSampleOp(LogicalOp):
    fraction: float
    seed: Optional[int] = None


@dataclass(frozen=True)
class SortOp(LogicalOp):
    keys: Tuple[str, ...]
    descending: bool | Tuple[bool, ...] = False
    boundaries: Optional[Tuple[int | float, ...]] = None


@dataclass(frozen=True)
class RepartitionOp(LogicalOp):
    num_blocks: Optional[int] = None
    target_num_rows_per_block: Optional[int] = None
    shuffle: bool = False
    keys: Optional[Tuple[str, ...]] = None
    sort: bool = False


@dataclass(frozen=True)
class RandomShuffleOp(LogicalOp):
    seed: Optional[int] = None
    num_blocks: Optional[int] = None


@dataclass(frozen=True)
class RandomizeBlockOrderOp(LogicalOp):
    seed: Optional[int] = None


@dataclass(frozen=True, eq=False)
class FitDeclaration:
    """Construction references stay in the SDK until the action captures them."""
    inputs: tuple
    recipe: Any
    executor: Any
    retrain_id: str | None
    parent: Any


@dataclass(frozen=True, eq=False)
class PredictOp(LogicalOp):
    fit: FitDeclaration
    steps: tuple[int, ...]
    inputs: Mapping[str, str]
    parameters: Mapping[str, Any]
    cache: Mapping[str, Any] | None = field(default=None, kw_only=True)
    native_options: NativeOptions | None = field(default=None, kw_only=True)
    concurrency: int = field(default=1, kw_only=True)
    node_concurrency: int | None = field(default=None, kw_only=True)
    concurrency_group: str | None = field(default=None, kw_only=True)
    _execution_token: str | None = field(default=None, repr=False, compare=False, kw_only=True)

    batch_semantics: str = field(default='batch_dependent', kw_only=True)
    flush_interval: float | None = field(default=None, kw_only=True)
    queue_depth: int | None = field(default=None, kw_only=True)
    catch: tuple[type[Exception], ...] = field(default=(), kw_only=True)
    label: str | None = field(default=None, kw_only=True)
    hard_timeout: float | None = field(default=None, kw_only=True)
    request_policy: str | None = field(default=None, kw_only=True)

    def __post_init__(self):
        from .batch_options import batch_options
        batch_options(vars(self))
        _initialize_execution_control(self)


@dataclass(frozen=True)
class WriteOp(LogicalOp):
    target: object
    mode: str
    on: tuple[str, ...] = ()
    when_not_matched: str = 'error'
    native_options: NativeOptions | None = None
    request_policy: str | None = None
    when: object | None = None
    output_ref: str | None = None

    def __post_init__(self):
        from .batch_options import validate_request_policy
        from .native_options import validate_stream_native_options

        if type(self.mode) is not str or self.mode not in {'create', 'append', 'overwrite', 'merge'}:
            raise ValueError('unsupported Dataset.write mode')
        if (type(self.on) is not tuple or any(type(name) is not str or not name for name in self.on)
                or len(set(self.on)) != len(self.on)):
            raise ValueError('Dataset.write on requires distinct nonempty column names')
        if (type(self.when_not_matched) is not str
                or self.when_not_matched not in {'error', 'ignore', 'insert'}):
            raise ValueError('Dataset.write when_not_matched must be error, ignore or insert')
        if self.mode == 'merge':
            if not self.on:
                raise ValueError('Dataset.write merge requires explicit matching columns: on')
        elif self.on or self.when_not_matched != 'error':
            raise ValueError('Dataset.write matching options require mode=merge')
        validate_request_policy(self.request_policy)
        validate_stream_native_options(self.native_options)
        if self.when is not None and not callable(self.when):
            raise TypeError('Dataset.write when must be a callable predicate')
        if self.output_ref is not None and (type(self.output_ref) is not str or not self.output_ref):
            raise ValueError('Dataset.write output_ref must be a nonempty field name')


@dataclass(frozen=True)
class AggregateOp(LogicalOp):
    aggregates: tuple

    def __post_init__(self):
        from .aggregate import AggregateFnV2

        if not self.aggregates:
            raise ValueError("Dataset.aggregate requires at least one aggregation")
        if any(not isinstance(aggregate, AggregateFnV2) for aggregate in self.aggregates):
            raise TypeError("Dataset.aggregate accepts demiflow AggregateFnV2 instances")
        names = self.names
        if any(type(name) is not str or not name for name in names) or len(names) != len(set(names)):
            raise ValueError("Dataset.aggregate names must be non-empty and unique")

    @property
    def names(self):
        return tuple(a.name for a in self.aggregates)


@dataclass(frozen=True)
class LogicalPlan:
    operations: Tuple[LogicalOp, ...] = ()

    def append(self, operation: LogicalOp) -> "LogicalPlan":
        return LogicalPlan(self.operations + (operation,))

    @property
    def is_empty(self) -> bool:
        return not self.operations


def normalize_bound_inputs(inputs: Mapping[str, str] | Sequence[str]) -> Mapping[str, str]:
    if isinstance(inputs, Mapping):
        normalized = dict(inputs)
    elif isinstance(inputs, Sequence) and not isinstance(inputs, (str, bytes, bytearray)):
        if any(type(name) is not str or not name for name in inputs):
            raise TypeError('Dataset.map input fields must be nonempty strings')
        if len(set(inputs)) != len(inputs):
            raise ValueError('Dataset.map input fields must be unique')
        normalized = {name: name for name in inputs}
    else:
        raise TypeError("Dataset.map inputs must be a mapping or sequence of field names")
    if not normalized or any(type(k) is not str or type(v) is not str or not k or not v
                             for k, v in normalized.items()):
        raise TypeError("Dataset.map field-bound inputs must be non-empty")
    return normalized


def normalize_outputs(outputs: Optional[Mapping[str, str]]) -> Optional[Mapping[str, str]]:
    if outputs is None:
        return None
    if not isinstance(outputs, Mapping):
        raise TypeError('Dataset.map outputs must be a mapping')
    normalized = dict(outputs)
    if not normalized or any(type(k) is not str or type(v) is not str or not k or not v
                             for k, v in normalized.items()):
        raise TypeError("Dataset.map outputs must be a non-empty mapping")
    if len(set(normalized.values())) != len(normalized):
        raise ValueError('Dataset.map output fields must be unique')
    return normalized


def validate_bound_signature(spec: CallableSpec, inputs: Mapping[str, str]) -> None:
    from .callable_contract import signature_parameters, validate_field_binding

    is_class = inspect.isclass(spec.target)
    target = spec.target.__call__ if is_class else spec.target
    parameters = signature_parameters(inspect.signature(target), drop_self=is_class)
    validate_field_binding(parameters, inputs, spec.call_kwargs, label=spec.name)


class BoundCallable:
    """Runtime lowering for a BoundMapOp; backends only execute row callables."""

    def __init__(self, operation: BoundMapOp) -> None:
        self._operation = operation
        self._fn = operation.callable.instantiate()
        from .runtime_contract import validator
        self._validation = validator(self._fn, operation.callable.runtime_contract)

    def __call__(self, row: Mapping[str, Any]):
        if not isinstance(row, Mapping):
            raise TypeError(f"{self._operation.callable.name}: field-bound map expects a mapping row")
        kwargs = {}
        for parameter, field_name in self._operation.inputs.items():
            if field_name not in row:
                raise KeyError(
                    f"{self._operation.callable.name}: missing row field {field_name!r} "
                    f"for parameter {parameter!r}"
                )
            kwargs[parameter] = row[field_name]
        if set(kwargs).intersection(self._operation.callable.call_kwargs):
            raise TypeError('Map parameter is bound more than once')
        kwargs.update(self._operation.callable.call_kwargs)
        args = self._operation.callable.call_args
        if self._validation is not None:
            self._validation.inputs(args, kwargs)
        result = self._fn(*args, **kwargs)
        if inspect.isawaitable(result):
            async def project_completed():
                return self._project(row, await result)
            return project_completed()
        return self._project(row, result)

    def _project(self, row, result):
        if self._validation is not None:
            result = self._validation.output(result)
        if self._operation.output is not None:
            return {**row, self._operation.output: result}
        if self._operation.outputs is not None:
            if not isinstance(result, Mapping):
                raise TypeError(
                    f"{self._operation.callable.name}: outputs mapping requires fn to return a mapping"
                )
            updates = {}
            for result_key, row_field in self._operation.outputs.items():
                if result_key not in result:
                    raise KeyError(
                        f"{self._operation.callable.name}: missing result key {result_key!r}"
                    )
                updates[row_field] = result[result_key]
            return {**row, **updates}
        if not isinstance(result, Mapping):
            raise TypeError(f'{self._operation.callable.name}: field-bound map must return a mapping row')
        return dict(result)


class StandardCallable:
    """Runtime wrapper that instantiates callable classes inside an executor."""

    def __init__(self, spec: CallableSpec) -> None:
        self._spec = spec
        self._fn = spec.instantiate()
        from .runtime_contract import validator
        self._validation = validator(self._fn, spec.runtime_contract)

    def __call__(self, row: Any) -> Any:
        args, kwargs = (row, *self._spec.call_args), dict(self._spec.call_kwargs)
        if self._validation is not None:
            self._validation.inputs(args, kwargs)
        result = self._fn(*args, **kwargs)
        if self._validation is not None:
            if inspect.isawaitable(result):
                async def checked_result():
                    value = await result
                    return self._validation.output(value)
                return checked_result()
            result = self._validation.output(result)
        return result


def is_stream_operation(operation) -> bool:
    """One dispatch predicate shared by streaming actions and checkpoint bridges."""
    return isinstance(operation, MapBatchesOp) or (
        isinstance(operation, (MapOp, BoundMapOp)) and operation.stream_options is not None
    )


def reject_streaming_map_options(plan, backend):
    """Known v3 providers/composites share the same streaming map kernels.

    Keep the compatibility guard for unknown engines. Public declarations no
    longer reject a supported map solely because a relational input or Ray Core
    hosts it; the unified compiler still validates the actual composition.
    """
    if backend in {'local', 'local relational', 'ray', 'ray_core'}:
        return
    if any(isinstance(op, (MapOp, BoundMapOp)) and op.stream_options is not None
           for op in plan.operations):
        from ..errors import UnsupportedExecutionOptionError
        raise UnsupportedExecutionOptionError(
            f"Dataset.map streaming options have no declared provider contract for {backend}"
        )


@dataclass(frozen=True)
class VectorSearchOp(MapOp):
    """One query vector per row, with a candidate list added to that row."""
    query: str = ''
    output: str = ''
    search_spec: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class SearchWebOp(MapOp):
    """Native web search node; request/result fields are recorded in the plan."""
    requests: str = ''
    output: str = ''
    request_policy: str | None = None


def actor_owner(target):
    # Passive exact wrappers only. A factory or function is a declaration, not
    # an already constructed actor, even when reused at several occurrences.
    seen = set()
    while id(target) not in seen:
        seen.add(id(target))
        if type(target) is functools.partial:
            target = target.func
        elif inspect.ismethodwrapper(target) and target.__name__ == '__call__' and type(target.__self__) is functools.partial:
            target = target.__self__
        elif inspect.ismethod(target):
            target = target.__self__
        else:
            return None if inspect.isroutine(target) or inspect.isclass(target) else target
    raise DataflowError('INVALID_CONTRACT', 'Cyclic shared actor wrapper')
