"""Passive connector declarations for checked source plans.

These facts describe a declaration, not a fixed data version or a readable
source. Snapshotting, reader construction and source access remain separate.
"""
from typing import Any

from demiflow.data.runtime_contract import RuntimeContractError
from demiflow.data.sources import LanceSource, SourcePlan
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
