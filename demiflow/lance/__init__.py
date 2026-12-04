"""Lazy public facade for Demiflow's built-in Lance I/O."""
from __future__ import annotations

from .model import (
    LanceInspection, LanceQuerySpec, LanceScanSpec, LanceVectorSearchSpec, LanceVectorSource,
    LanceWriteReceipt, LanceWriteSpec,
)


def inspect_lance(*args, **kwargs):
    """读取 uri 的指定版本或当前版本，返回固定版本、Arrow schema 及向量字段的 LanceInspection；storage_options 传给连接器。"""
    from .storage import inspect_lance as implementation
    return implementation(*args, **kwargs)


def iter_lance_batches(*args, **kwargs):
    """按 LanceScanSpec 或 LanceVectorSearchSpec 读取 Arrow RecordBatch；batch_size 是每批行数上限，调用方负责关闭迭代器。"""
    from .read import iter_lance_batches as implementation
    return implementation(*args, **kwargs)


def plan_lance_scan_partitions(*args, **kwargs):
    """把 LanceScanSpec 固定到一个实际版本，按 target_partitions 返回分片任务；带全局 limit 的查询不支持分区。"""
    from .read import plan_lance_scan_partitions as implementation
    return implementation(*args, **kwargs)


def iter_lance_partition_batches(*args, **kwargs):
    """按已规划分片的固定版本和原存储指纹读取 RecordBatch；batch_size 限制每批行数，存储变化时拒绝读取。"""
    from .read import iter_lance_partition_batches as implementation
    return implementation(*args, **kwargs)


def find_committed_append(*args, **kwargs):
    """在 uri 的有限版本历史中查找 operation_id 的追加标记，优先核 committed_version，返回匹配版本或 None。"""
    from .reconcile import find_committed_append as implementation
    return implementation(*args, **kwargs)


def reconcile_lance_append(*args, **kwargs):
    """用 prepared、fragment_receipts 与原 receipt 核对同一追加事务；证据完整时返回 committed 回执，否则保留原未确定回执。"""
    from .reconcile import reconcile_lance_append as implementation
    return implementation(*args, **kwargs)


def rowhash_v1(*args, **kwargs):
    """按既有 v1 规范编码一个行 Mapping，返回带 rowhash-v1 前缀的内容摘要；不读取外部对象。"""
    from .digest import rowhash_v1 as implementation
    return implementation(*args, **kwargs)


def table_digest_v1(*args, **kwargs):
    """顺序消费行 Mapping 迭代器并聚合逐行摘要，返回带版本前缀的表摘要；行顺序影响结果。"""
    from .digest import table_digest_v1 as implementation
    return implementation(*args, **kwargs)


def aggregate_digest_v1(*args, **kwargs):
    """顺序聚合 rowhash-v1 摘要或裸十六进制摘要，返回表摘要；非法摘要报错，空输入也有确定结果。"""
    from .digest import aggregate_digest_v1 as implementation
    return implementation(*args, **kwargs)


def write_registered_table(*args, **kwargs):
    """在 datasets_root/relative_uri 写入 rows_factory 的行并按显式 schema 登记；返回 (DatasetRef, 行数, 是否重放)，复用原运行提交。"""
    from .registry import write_registered_table as implementation
    return implementation(*args, **kwargs)


def vector_index_config(*args, **kwargs):
    """校验可选参数字典并返回完整向量索引配置，含有限 CPU、内存、磁盘和截止预算；此调用不建索引或访问存储。"""
    from .index import vector_index_config as implementation
    return implementation(*args, **kwargs)


# 类型直接导入（这些模块顶层仅依赖 stdlib；类不能经函数包装转出，
# 否则 isinstance / from_dict / 类型标注都会失效）。
from .refs import DatasetRef  # noqa: E402
from .registry import (  # noqa: E402
    Catalog, CatalogConflict, ReleaseConflict, ReleaseRegistry,
)


__all__ = [
    'vector_index_config',
    "Catalog", "CatalogConflict",
    "LanceInspection", "LanceQuerySpec", "LanceScanSpec",
    "LanceVectorSearchSpec", "LanceVectorSource", "LanceWriteReceipt", "LanceWriteSpec",
    "aggregate_digest_v1", "DatasetRef",
    "find_committed_append", "inspect_lance", "iter_lance_batches",
    "iter_lance_partition_batches", "plan_lance_scan_partitions",
    "reconcile_lance_append", "ReleaseConflict", "ReleaseRegistry",
    "rowhash_v1", "table_digest_v1",
    "write_registered_table",
]
