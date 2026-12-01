"""Immutable lazy source plans."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable, Mapping, Optional, Tuple

from .datasource import Datasource
from ..lance.model import LanceQuerySpec
from .native_options import NativeOptions


def _validate_request_policy(value):
    if value is not None:
        from demiflow.execution.contracts.recovery_contract import identifier, RecoveryContractError
        try:
            identifier(value)
        except RecoveryContractError:
            raise ValueError('request_policy must name a bounded run request policy') from None


class SourcePlan:
    pass


@dataclass(frozen=True)
class PlanInput:
    source: SourcePlan
    plan: Any
    executor: Any = None


@dataclass(frozen=True)
class UnionSource(SourcePlan):
    """Original input plans/owners and their declared concatenation order.

    ``ordered=False`` permits interleaving. ``ordered=True`` emits one complete
    input before the next. No nested Dataset action or live reader is stored.
    """
    inputs: tuple[PlanInput, ...]
    ordered: bool = field(default=False, kw_only=True)


@dataclass(frozen=True)
class KeyedSource(SourcePlan):
    kind: str
    left: PlanInput
    on: tuple[str, ...]
    right: PlanInput | None = None
    right_on: tuple[str, ...] = ()
    how: str = "inner"
    suffix: str = "_right"
    reducer: Any = None
    initial: Any = None
    chunk_bytes: int = 32 * 1024 * 1024
    max_rows: int = 32
    output: str = "items"
    reducer_contract: dict | None = None
    reducer_kwargs: dict | None = None


@dataclass(frozen=True)
class ItemsSource(SourcePlan):
    items: Tuple[Any, ...]


@dataclass(frozen=True)
class RangeSource(SourcePlan):
    count: int
    native_options: NativeOptions | None = None


@dataclass(frozen=True)
class FileSource(SourcePlan):
    """File locations and connector options with a separate named request policy."""
    format: str
    paths: Tuple[str, ...]
    options: Mapping[str, Any] = field(default_factory=dict)
    native_options: NativeOptions | None = None

    request_policy: str | None = field(default=None, kw_only=True)

    def __post_init__(self):
        _validate_request_policy(self.request_policy)


@dataclass(frozen=True)
class SqlSource(SourcePlan):
    """SQL text and connection factory; request policy never enters DB options."""
    sql: str
    connection_factory: Callable[[], Any]
    options: Mapping[str, Any] = field(default_factory=dict)
    native_options: NativeOptions | None = None

    request_policy: str | None = field(default=None, kw_only=True)

    def __post_init__(self):
        _validate_request_policy(self.request_policy)


@dataclass(frozen=True)
class DatasourceSource(SourcePlan):
    """Opaque reader declaration; business capability flags grant no request control."""
    datasource: Datasource
    native_options: NativeOptions | None = None

    request_policy: str | None = field(default=None, kw_only=True)

    def __post_init__(self):
        _validate_request_policy(self.request_policy)


@dataclass(frozen=True)
class LanceSource(SourcePlan):
    """Fixed or lazily pinned Lance query and independent named request policy."""
    query: LanceQuerySpec
    native_options: NativeOptions | None = None

    request_policy: str | None = field(default=None, kw_only=True)

    def __post_init__(self):
        _validate_request_policy(self.request_policy)


@dataclass(frozen=True)
class MaterializedSource(SourcePlan):
    handle: Any
    row_count: int | None = None


@dataclass(frozen=True)
class IterableSource(SourcePlan):
    """惰性迭代器源：factory 每次调用产出一个新迭代器（2026-09-08 新增）。

    factory 是零参可调用（如生成器函数），终结动作执行时才调用——源不持
    迭代器本体，同一 Dataset 的多次动作各自拿到全新消费（与惰性路径
    「动作触发即重算」语义一致）。仅本地执行路径支持（行留在进程内）；
    需要跨节点分布时换分布式数据源，不要序列化本源。
    """

    factory: Callable[[], Iterable[Any]]


def frozen_options(options: Mapping[str, Any]) -> Mapping[str, Any]:
    return dict(options)
