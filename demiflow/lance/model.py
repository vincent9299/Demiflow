"""Pure immutable values for Demiflow's built-in Lance I/O."""
from __future__ import annotations

import hashlib
import json
import math
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal, Mapping, Sequence, TypeAlias

from demiflow._compat.error_transport import validate_error

from ..errors import InvalidLanceRequest
from .storage import normalize_lance_uri, normalize_storage_options

if TYPE_CHECKING:
    import pyarrow as pa

Metric: TypeAlias = Literal["l2", "cosine", "dot"]
WriteStatus: TypeAlias = Literal["committed", "indeterminate"]
StorageOptions: TypeAlias = tuple[tuple[str, str], ...]
_MAX_FILTER_BYTES = 64 * 1024
_MAX_FRAGMENT_TOKEN_BYTES = 1024 * 1024


@dataclass(frozen=True)
class LanceScanSpec:
    """不可变的表扫描声明：uri/version 指定表版本，columns 或 projection 选择字段，filter/limit 与分批参数约束读取；构造不打开表。"""
    uri: str
    version: int | None = None
    columns: tuple[str, ...] = ()
    filter: str | None = None
    limit: int | None = None
    storage_options: StorageOptions = ()
    batch_size: int | None = None
    batch_readahead: int | None = None
    fragment_readahead: int | None = None
    projection: tuple[tuple[str, str], ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "uri", normalize_lance_uri(self.uri))
        object.__setattr__(self, "version", _optional_positive_int(self.version, "version"))
        object.__setattr__(self, "columns", normalize_columns(self.columns))
        projection = self.projection
        if isinstance(projection, Mapping):
            projection = tuple(projection.items())
        if projection is None:
            projection = ()
        try:
            projection = tuple(projection)
            if any(not isinstance(item, (tuple, list)) for item in projection):
                raise TypeError('projection entries must be pairs')
            projection = tuple(tuple(item) for item in projection)
        except TypeError as exc:
            raise InvalidLanceRequest("projection must map output names to SQL expressions") from exc
        if any(len(item) != 2 or any(not isinstance(v, str) or not v.strip() for v in item)
               for item in projection):
            raise InvalidLanceRequest("projection requires nonempty names and SQL expressions")
        if len({item[0] for item in projection}) != len(projection):
            raise InvalidLanceRequest("projection output names must be unique")
        if projection and self.columns:
            raise InvalidLanceRequest("columns and projection are mutually exclusive")
        object.__setattr__(self, "projection", projection)
        object.__setattr__(self, "filter", normalize_filter(self.filter))
        object.__setattr__(self, "limit", _optional_positive_int(self.limit, "limit"))
        object.__setattr__(self, "storage_options", normalize_storage_options(self.storage_options))
        for name in ('batch_size', 'batch_readahead', 'fragment_readahead'):
            object.__setattr__(self, name, _optional_positive_int(getattr(self, name), name))

    def to_dict(self) -> dict[str, Any]:
        """返回包含版本、投影、过滤和显式分批参数的扫描声明字典；不读取数据或解析当前版本。"""
        return {
            "kind": "scan", "uri": self.uri, "version": self.version,
            "columns": list(self.columns), "filter": self.filter,
            "limit": self.limit, "storage_options": dict(self.storage_options),
            **({"projection": dict(self.projection)} if self.projection else {}),
            **{name: getattr(self, name) for name in
               ('batch_size', 'batch_readahead', 'fragment_readahead') if getattr(self, name) is not None},
        }

    @property
    def content_hash(self) -> str:
        return _json_hash(self.to_dict())


@dataclass(frozen=True)
class LanceVectorSource:
    """Cold vector-search connector; queries and top-k belong to the map node.

    Columns select candidate fields; None retains the table's full projection.
    The engine records uri/version in the sealed search_spec, while a lazy head
    pin is retained by the original kernel state. No table is opened here.
    """
    uri: str
    vector_column: str
    columns: tuple[str, ...] | None = None
    version: int | None = None
    storage_options: StorageOptions = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, 'uri', normalize_lance_uri(self.uri))
        object.__setattr__(self, 'vector_column', _normalized_text(self.vector_column, 'vector_column'))
        object.__setattr__(self, 'version', _optional_positive_int(self.version, 'version'))
        if self.columns is not None:
            columns = normalize_columns(self.columns)
            if not columns or '_distance' in columns:
                raise InvalidLanceRequest('Vector source requires nonempty columns without reserved _distance')
            object.__setattr__(self, 'columns', columns)
        object.__setattr__(self, 'storage_options', normalize_storage_options(self.storage_options))


@dataclass(frozen=True)
class LanceVectorSearchSpec:
    """不可变向量查询声明：vector_column、vector、top_k 指定搜索，version/columns/filter/metric 固定读取条件；构造仅校验参数。"""
    uri: str
    vector: tuple[float, ...]
    vector_column: str
    top_k: int
    version: int | None = None
    columns: tuple[str, ...] = ()
    filter: str | None = None
    metric: Metric | None = None
    storage_options: StorageOptions = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "uri", normalize_lance_uri(self.uri))
        object.__setattr__(self, "vector", normalize_vector(self.vector))
        object.__setattr__(self, "vector_column", _normalized_text(self.vector_column, "vector_column"))
        object.__setattr__(self, "top_k", _positive_int(self.top_k, "top_k"))
        object.__setattr__(self, "version", _optional_positive_int(self.version, "version"))
        object.__setattr__(self, "columns", normalize_columns(self.columns))
        object.__setattr__(self, "filter", normalize_filter(self.filter))
        if self.metric not in {None, "l2", "cosine", "dot"}:
            raise InvalidLanceRequest(f"unsupported Lance metric: {self.metric!r}")
        object.__setattr__(self, "storage_options", normalize_storage_options(self.storage_options))

    def to_dict(self) -> dict[str, Any]:
        """返回向量查询的全部规范化参数字典，保留指定版本、度量和存储选项。"""
        return {
            "kind": "vector_search", "uri": self.uri,
            "vector": list(self.vector), "vector_column": self.vector_column,
            "top_k": self.top_k, "version": self.version,
            "columns": list(self.columns), "filter": self.filter,
            "metric": self.metric, "storage_options": dict(self.storage_options),
        }

    @property
    def content_hash(self) -> str:
        return _json_hash(self.to_dict())


LanceQuerySpec: TypeAlias = LanceScanSpec | LanceVectorSearchSpec


@dataclass(frozen=True)
class LanceWriteSpec:
    """不可变写目标声明：uri、mode、expected_version 约束发布，schema 支持空输入，merge 的 on/update_columns/when_not_matched 定义匹配行为；构造不写表。"""
    uri: str
    expected_version: int | None = None
    storage_options: StorageOptions = ()
    mode: Literal["create", "append", "overwrite", "merge"] = "append"
    schema: "pa.Schema | None" = None
    on: tuple[str, ...] = ()
    update_columns: tuple[str, ...] | None = None
    when_not_matched: str | None = None
    commit_scope: Literal["whole", "batch"] = "whole"

    def __post_init__(self) -> None:
        if self.commit_scope not in {"whole", "batch"} or (self.mode == "merge" and self.commit_scope != "whole"):
            raise InvalidLanceRequest("Lance merge requires whole scope; other writes declare whole or batch")
        if self.mode not in ("create", "append", "overwrite", "merge"):
            raise InvalidLanceRequest("Lance write mode must be create, append, overwrite or merge")
        if self.mode == "create" and self.expected_version is not None:
            raise InvalidLanceRequest("Create requires an absent table, not expected_version")
        object.__setattr__(self, "on", normalize_columns((self.on,) if isinstance(self.on, str) else self.on))
        if self.update_columns is not None:
            object.__setattr__(self, "update_columns", normalize_columns(self.update_columns))
        if self.mode == "merge":
            if not self.on:
                raise InvalidLanceRequest("Lance merge requires explicit matching columns: on")
            if set(self.on) & set(self.update_columns or ()):
                raise InvalidLanceRequest("Merge keys cannot be update columns")
            object.__setattr__(self, "when_not_matched", "error" if self.when_not_matched is None else self.when_not_matched)
            if self.when_not_matched not in {"error", "ignore", "insert"}:
                raise InvalidLanceRequest("when_not_matched must be error, ignore or insert")
        elif self.on or self.update_columns is not None or self.when_not_matched is not None:
            raise InvalidLanceRequest("Matching keys and update columns require mode=merge")
        if self.schema is not None:
            from .storage import schema_hash
            schema_hash(self.schema)  # 显式 schema 也用于空输入，不依赖业务字段。
        object.__setattr__(self, "uri", normalize_lance_uri(self.uri))
        object.__setattr__(
            self, "expected_version",
            _optional_positive_int(self.expected_version, "expected_version"),
        )
        object.__setattr__(self, "storage_options", normalize_storage_options(self.storage_options))

    def to_dict(self) -> dict[str, Any]:
        """返回规范化写目标与版本条件；显式 Arrow schema 投影为 schema_hash，merge 参数保留，不执行发布。"""
        result = {
            "kind": self.mode, "uri": self.uri,
            "expected_version": self.expected_version,
            "storage_options": dict(self.storage_options),
        }
        if self.commit_scope != "whole":
            result["commit_scope"] = self.commit_scope
        if self.schema is not None:
            from .storage import schema_hash
            result["schema_hash"] = schema_hash(self.schema)
        if self.mode == "merge":
            result.update(on=list(self.on), update_columns=list(self.update_columns) if self.update_columns is not None else None,
                          when_not_matched=self.when_not_matched)
        return result

    @property
    def content_hash(self) -> str:
        return _json_hash(self.to_dict())


@dataclass(frozen=True)
class LanceInspection:
    """一次真实表检查的固定结果，含 requested_version、resolved_version、Arrow schema、向量字段和 inspection_hash；不授予写权限。"""
    uri: str
    requested_version: int | None
    resolved_version: int
    schema: "pa.Schema"
    vector_fields: Mapping[str, Mapping[str, Any]]
    inspection_hash: str

    def to_dict(self) -> dict[str, Any]:
        """返回可序列化检查结果，schema 转为字段名称、类型与可空性；保留实际版本和检查摘要。"""
        return {
            "uri": self.uri, "requested_version": self.requested_version,
            "resolved_version": self.resolved_version,
            "schema": [
                {"name": field.name, "type": str(field.type), "nullable": field.nullable}
                for field in self.schema
            ],
            "vector_fields": {
                name: dict(value) for name, value in self.vector_fields.items()
            },
            "inspection_hash": self.inspection_hash,
        }


@dataclass(frozen=True)
class LanceWriteReceipt:
    """原生写入回执：request_hash 绑定请求，版本和行数描述结果；committed 须有完整成功事实，indeterminate 保留错误且不宣称写入行数。"""
    request_hash: str
    uri: str
    expected_version: int | None
    committed_version: int | None
    input_rows: int
    written_rows: int | None
    schema_hash: str
    status: WriteStatus
    error: Mapping[str, Any] | None = None
    merge_stats: Mapping[str, int] | None = None
    input_schema_hash: str | None = None
    target_rows_after: int | None = None
    effect: Literal["none", "publish"] | None = None

    def __post_init__(self) -> None:
        _normalized_text(self.request_hash, "request_hash")
        object.__setattr__(self, "uri", normalize_lance_uri(self.uri))
        object.__setattr__(
            self, "expected_version",
            _optional_positive_int(self.expected_version, "expected_version"),
        )
        object.__setattr__(
            self, "committed_version",
            _optional_positive_int(self.committed_version, "committed_version"),
        )
        _nonnegative_int(self.input_rows, "input_rows")
        if self.written_rows is not None:
            _nonnegative_int(self.written_rows, "written_rows")
        _normalized_text(self.schema_hash, "schema_hash")
        if self.effect is not None:
            if self.effect not in {"none", "publish"} or self.input_schema_hash is None or self.target_rows_after is None:
                raise InvalidLanceRequest("Current Lance receipt requires complete target and input facts")
            _normalized_text(self.input_schema_hash, "input_schema_hash")
            _nonnegative_int(self.target_rows_after, "target_rows_after")
            if self.status != "committed" or (self.effect == "none" and self.written_rows != 0):
                raise InvalidLanceRequest("Lance effect differs from its actual committed result")
        elif self.input_schema_hash is not None or self.target_rows_after is not None:
            raise InvalidLanceRequest("Partial current Lance receipt facts are unsupported")
        if self.status not in {"committed", "indeterminate"}:
            raise InvalidLanceRequest(f"unsupported Lance write status: {self.status!r}")
        if self.status == "committed":
            if self.committed_version is None or self.written_rows is None:
                raise InvalidLanceRequest("committed Lance receipt is incomplete")
            if self.merge_stats is not None:
                if set(self.merge_stats) != {"updated_rows", "inserted_rows", "ignored_rows"}:
                    raise InvalidLanceRequest("Invalid merge receipt statistics")
                for key, value in self.merge_stats.items():
                    _nonnegative_int(value, key)
                if (self.merge_stats['updated_rows'] + self.merge_stats['inserted_rows'] != self.written_rows
                        or self.written_rows + self.merge_stats['ignored_rows'] != self.input_rows):
                    raise InvalidLanceRequest("Merge receipt row counts differ")
            elif self.written_rows != self.input_rows:
                raise InvalidLanceRequest("committed Lance row counts differ")
            if self.error is not None:
                raise InvalidLanceRequest("committed Lance receipt must not contain an error")
        else:
            if self.written_rows is not None or self.error is None:
                raise InvalidLanceRequest("indeterminate Lance receipt requires only an error")
            object.__setattr__(self, "error", validate_error(self.error))

    def to_dict(self) -> dict[str, Any]:
        """按原 v1 或含 merge_stats 的 v2 格式序列化回执，保留 committed/indeterminate 状态。"""
        result = {
            "schema_version": "demiflow_lance_write_receipt_v2" if self.merge_stats is not None else "demiflow_lance_write_receipt_v1",
            "request_hash": self.request_hash, "uri": self.uri,
            "expected_version": self.expected_version,
            "committed_version": self.committed_version,
            "input_rows": self.input_rows, "written_rows": self.written_rows,
            "schema_hash": self.schema_hash, "status": self.status,
            "error": dict(self.error) if self.error is not None else None,
        }
        if self.merge_stats is not None:
            result['merge_stats'] = dict(self.merge_stats)
        if self.effect is not None:
            result.update(schema_version="demiflow_lance_write_receipt_v3",
                input_schema_hash=self.input_schema_hash, target_rows_after=self.target_rows_after,
                effect=self.effect, merge_stats=dict(self.merge_stats) if self.merge_stats is not None else None)
        return result

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "LanceWriteReceipt":
        """从字段闭合的 v1/v2 回执字典重建并校验版本、行数、状态与合并统计；未知字段或不一致结果报错。"""
        fields = {
            "schema_version", "request_hash", "uri", "expected_version",
            "committed_version", "input_rows", "written_rows", "schema_hash",
            "status", "error",
        }
        if isinstance(value, Mapping) and value.get('schema_version') in {'demiflow_lance_write_receipt_v2', 'demiflow_lance_write_receipt_v3'}:
            fields.add('merge_stats')
        if isinstance(value, Mapping) and value.get('schema_version') == 'demiflow_lance_write_receipt_v3':
            fields.update({'input_schema_hash', 'target_rows_after', 'effect'})
        if not isinstance(value, Mapping) or set(value) != fields:
            raise InvalidLanceRequest("Lance write receipt fields are unsupported")
        if value.get("schema_version") not in {"demiflow_lance_write_receipt_v1", "demiflow_lance_write_receipt_v2", "demiflow_lance_write_receipt_v3"}:
            raise InvalidLanceRequest("unsupported Lance write receipt schema")
        return cls(
            request_hash=value["request_hash"], uri=value["uri"],
            expected_version=value["expected_version"],
            committed_version=value["committed_version"],
            input_rows=value["input_rows"], written_rows=value["written_rows"],
            schema_hash=value["schema_hash"], status=value["status"],
            error=value["error"],
            merge_stats=value.get('merge_stats'),
            input_schema_hash=value.get('input_schema_hash'), target_rows_after=value.get('target_rows_after'),
            effect=value.get('effect'),
        )


@dataclass(frozen=True)
class _LanceScanPartition:
    query: LanceScanSpec
    schema: "pa.Schema"
    schema_hash: str
    partition_index: int
    partition_count: int
    fragment_ids: tuple[int, ...]
    source_inventory_hash: str
    storage_fingerprint: str

    def __post_init__(self) -> None:
        if self.query.version is None or self.query.limit is not None:
            raise InvalidLanceRequest("Lance partition requires an unlimited exact-version scan")
        if (
            isinstance(self.partition_index, bool)
            or not isinstance(self.partition_index, int)
            or isinstance(self.partition_count, bool)
            or not isinstance(self.partition_count, int)
            or self.partition_count <= 0
            or not 0 <= self.partition_index < self.partition_count
        ):
            raise InvalidLanceRequest("Lance partition index/count is invalid")
        if any(isinstance(value, bool) or not isinstance(value, int) or value < 0 for value in self.fragment_ids):
            raise InvalidLanceRequest("Lance fragment IDs are invalid")
        if len(set(self.fragment_ids)) != len(self.fragment_ids):
            raise InvalidLanceRequest("Lance partition contains duplicate fragment IDs")
        _normalized_text(self.schema_hash, "schema_hash")
        _normalized_text(self.source_inventory_hash, "source_inventory_hash")
        _normalized_text(self.storage_fingerprint, "storage_fingerprint")


@dataclass(frozen=True)
class _PreparedLanceAppend:
    operation_id: str
    request_hash: str
    uri: str
    expected_version: int
    schema: "pa.Schema"
    schema_hash: str
    storage_fingerprint: str
    storage_options: StorageOptions

    def __post_init__(self) -> None:
        _normalized_text(self.operation_id, "operation_id")
        _normalized_text(self.request_hash, "request_hash")
        object.__setattr__(self, "uri", normalize_lance_uri(self.uri))
        object.__setattr__(self, "expected_version", _positive_int(self.expected_version, "expected_version"))
        _normalized_text(self.schema_hash, "schema_hash")
        _normalized_text(self.storage_fingerprint, "storage_fingerprint")
        object.__setattr__(self, "storage_options", normalize_storage_options(self.storage_options))


@dataclass(frozen=True)
class _LanceFragmentReceipt:
    operation_id: str
    task_index: int
    rows: int
    schema_hash: str
    fragment_json: str

    def __post_init__(self) -> None:
        _normalized_text(self.operation_id, "operation_id")
        if isinstance(self.task_index, bool) or not isinstance(self.task_index, int) or self.task_index < 0:
            raise InvalidLanceRequest("Lance fragment task_index is invalid")
        if isinstance(self.rows, bool) or not isinstance(self.rows, int) or self.rows <= 0:
            raise InvalidLanceRequest("Lance fragment rows must be positive")
        _normalized_text(self.schema_hash, "schema_hash")
        token = _canonical_fragment_json(self.fragment_json)
        object.__setattr__(self, "fragment_json", token)

    def to_dict(self) -> dict[str, Any]:
        return {
            "operation_id": self.operation_id, "task_index": self.task_index,
            "rows": self.rows, "schema_hash": self.schema_hash,
            "fragment_token": json.loads(self.fragment_json),
        }

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "_LanceFragmentReceipt":
        fields = {"operation_id", "task_index", "rows", "schema_hash", "fragment_token"}
        if not isinstance(value, Mapping) or set(value) != fields:
            raise InvalidLanceRequest("Lance fragment receipt fields are unsupported")
        return cls(
            value["operation_id"], value["task_index"], value["rows"],
            value["schema_hash"], _strict_json(value["fragment_token"]),
        )


def normalize_columns(value: Sequence[str] | tuple[str, ...] | None) -> tuple[str, ...]:
    if value is None:
        return ()
    if isinstance(value, str) or not isinstance(value, Sequence):
        raise InvalidLanceRequest("columns must be a sequence of names")
    result = tuple(_normalized_text(item, "column") for item in value)
    if len(result) != len(set(result)):
        raise InvalidLanceRequest("columns must be unique")
    return result


def normalize_filter(value: str | None) -> str | None:
    if value is None:
        return None
    result = _normalized_text(value, "filter")
    if len(result.encode("utf-8")) > _MAX_FILTER_BYTES:
        raise InvalidLanceRequest("filter exceeds 64 KiB")
    return result


def normalize_vector(value: Sequence[float] | tuple[float, ...]) -> tuple[float, ...]:
    if isinstance(value, (str, bytes)) or not isinstance(value, Sequence) or not value:
        raise InvalidLanceRequest("vector must be a non-empty sequence")
    result = []
    for item in value:
        if isinstance(item, bool) or not isinstance(item, (int, float)) or not math.isfinite(float(item)):
            raise InvalidLanceRequest("vector must contain finite numbers")
        result.append(float(item))
    return tuple(result)


def _canonical_fragment_json(value: str) -> str:
    if not isinstance(value, str):
        raise InvalidLanceRequest("Lance fragment token must be JSON text")
    try:
        decoded = json.loads(value)
    except json.JSONDecodeError as exc:
        raise InvalidLanceRequest("Lance fragment token is invalid JSON") from exc
    if not isinstance(decoded, dict):
        raise InvalidLanceRequest("Lance fragment token must be an object")
    result = _strict_json(decoded)
    if len(result.encode("utf-8")) > _MAX_FRAGMENT_TOKEN_BYTES:
        raise InvalidLanceRequest("Lance fragment token exceeds 1 MiB")
    return result


def _strict_json(value: Any) -> str:
    try:
        return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise InvalidLanceRequest("value must contain strict JSON") from exc


def _json_hash(value: Mapping[str, Any]) -> str:
    return "sha256:" + hashlib.sha256(_strict_json(value).encode("utf-8")).hexdigest()


def _normalized_text(value: Any, label: str) -> str:
    if not isinstance(value, str) or not value or value != value.strip():
        raise InvalidLanceRequest(f"{label} must be a normalized non-empty string")
    return value


def _positive_int(value: Any, label: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise InvalidLanceRequest(f"{label} must be a positive integer")
    return value


def _optional_positive_int(value: Any, label: str) -> int | None:
    return None if value is None else _positive_int(value, label)


def _nonnegative_int(value: Any, label: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise InvalidLanceRequest(f"{label} must be a non-negative integer")
    return value


__all__ = [
    "LanceInspection", "LanceQuerySpec", "LanceScanSpec",
    "LanceVectorSearchSpec", "LanceVectorSource", "LanceWriteReceipt", "LanceWriteSpec",
]

from .flow_contract import declare_write_spec as _declare_write_spec
_declare_write_spec(LanceWriteSpec)
