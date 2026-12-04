"""Passive connector declarations for checked source plans.

These facts describe a declaration, not a fixed data version or a readable
source. Snapshotting, reader construction and source access remain separate.
"""
from typing import Any

from demiflow.data.runtime_contract import RuntimeContractError
from demiflow.data.sources import (DatasourceSource, FileSource, ItemsSource, IterableSource,
                                  LanceSource, MaterializedSource, RangeSource, SourcePlan, SqlSource)
from demiflow.execution.contracts.dataflow_errors import DataflowError as _source_error
from demiflow.lance.model import LanceScanSpec


def describe_source_declaration(source: SourcePlan) -> dict[str, Any]:
    """Return the exact checked connector facts without opening or pinning data.

    Only the platform's exact Lance scan declaration is supported
    here. Unknown types, native backend options and unmanaged storage options
    retain the checked path's original refusal; graph composition stays with
    the caller. The returned mapping contains kind, arguments and input count.
    """
    if type(source) is LanceSource:
        query = source.query
        if type(query) is not LanceScanSpec or source.native_options is not None:
            raise RuntimeContractError('Unknown native scan contract')
        if query.storage_options:
            raise RuntimeContractError('External storage options have no managed binding')
        names = ('uri', 'version', 'filter', 'limit', 'batch_size', 'batch_readahead', 'fragment_readahead')
        arguments = {name: getattr(query, name) for name in names}
        arguments.update(columns=list(query.columns), projection=dict(query.projection))
        return {'kind': 'read_table', 'arguments': arguments, 'inputs': 0}
    raise RuntimeContractError('Unknown actual source contract: ' + type(source).__name__)


def describe_source_semantics(source: SourcePlan, *, describe) -> dict[str, Any]:
    """Project original leaf-source semantics without opening a reader or factory.

    The compiler supplies its existing semantic encoder; 05 interprets only
    the concrete source declaration. Composite graph traversal stays in 04.
    """
    if isinstance(source, ItemsSource):
        return {"kind": "items", "rows": len(source.items),
                "items": describe(source.items)}
    if isinstance(source, RangeSource):
        return {"kind": "range", "count": source.count}
    if isinstance(source, FileSource):
        # Only newly supported native option objects need a semantic projection;
        # previously valid JSON option bytes keep their original representation.
        options = {key: describe(value) if (type(value).__module__ == 'pyarrow._csv'
                   and type(value).__name__ in {'ReadOptions', 'ParseOptions', 'ConvertOptions'})
                   else value for key, value in source.options.items()}
        return {"kind": "file", "format": source.format,
                "paths": list(source.paths), "options": options}
    if isinstance(source, SqlSource):
        return {"kind": "sql", "sql": source.sql,
                "options": dict(source.options),
                "connection_factory": describe(source.connection_factory)}
    if isinstance(source, LanceSource):
        from .lance_key_source import LanceKeySource
        key_only = isinstance(source, LanceKeySource)
        return {"kind": "lance", "query": describe(source.query),
                **({"key_only": True} if key_only else {})}
    if isinstance(source, MaterializedSource):
        ref = getattr(source.handle, "recovery_reference", None)
        from .materialized_input import materialized_record_materials_bound
        materials = materialized_record_materials_bound(source)
        return {"kind": "materialized", "row_count": source.row_count,
                "reference": describe(ref) if ref is not None else None,
                **({'record_material_refs_max': materials} if materials is not None else {})}
    if isinstance(source, IterableSource):
        return {"kind": "iterable", "factory": describe(source.factory)}
    if isinstance(source, DatasourceSource):
        return {"kind": "datasource",
                "datasource": describe(type(source.datasource))}
    raise _source_error("INVALID_CONTRACT", "unknown source plan: " + type(source).__name__)


def source_declaration_kind(source: SourcePlan) -> str:
    """Return the existing leaf kind; never inspect a live reader or service."""
    if isinstance(source, ItemsSource):
        return "items"
    if isinstance(source, RangeSource):
        return "range"
    if isinstance(source, FileSource):
        return "file"
    if isinstance(source, SqlSource):
        return "sql"
    if isinstance(source, LanceSource):
        return "lance"
    if isinstance(source, MaterializedSource):
        return "materialized"
    if isinstance(source, IterableSource):
        return "iterable"
    if isinstance(source, DatasourceSource):
        return 'datasource'
    raise _source_error("INVALID_CONTRACT", "unknown source plan: " + type(source).__name__)


def describe_source_program(source: SourcePlan, *, describe) -> dict[str, Any] | None:
    """Project file/SQL/Lance code-pin declarations with their original fields.

    None means that 06 must use its existing non-connector identity path.
    The supplied encoder remains the authority for code identity; request
    policy is excluded exactly as before because it is a run-local control.
    No source version is read or pinned here.
    """
    if not isinstance(source, (FileSource, SqlSource, LanceSource)):
        return None
    declaration = describe(source)
    declaration['fields'].pop('request_policy', None)
    return {"source": declaration} if isinstance(source, FileSource) else declaration


def passive_source_declaration(source):
    """Replace an original stored result handle with its owner's passive ref."""
    from dataclasses import replace
    from demiflow.execution.outputs.dataflow_handles import StoredMaterializedHandle
    if type(source) is MaterializedSource and type(source.handle) is StoredMaterializedHandle:
        return replace(source, handle=source.handle.source_reference())
    return source
