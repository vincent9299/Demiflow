"""Data acquisition behind the Dataset operators: web search, raw fetch, documents, images and reading.

The engine reaches network acquisition through Dataset.map_search_web/map_fetch;
format and evidence tools remain ordinary callbacks used by Dataset.map and by
Agent tools. Document publication belongs to an explicit write target. cosio
signs and reads COS objects for fetch; caller declarations retain all limits.
"""

import importlib as _il
import sys as _sys

_LAZY = ("cosio",)


def __getattr__(name):
    """Submodules and contract names are imported on first use."""
    if name in _LAZY and f"{__name__}.{name}" in _sys.modules:
        return _sys.modules[f"{__name__}.{name}"]
    if name in _LAZY:
        return _il.import_module(f"{__name__}.{name}")
    if name in {'FetchPolicy', 'HttpSource', 'CosSource', 'LocalSource'}:
        return getattr(_il.import_module(f'{__name__}.raw_contract'), name)
    if name == 'DocumentLibraryTarget':
        return getattr(_il.import_module(f'{__name__}.document_library_target'), name)
    if name == 'ReadDocumentReceipt':
        return getattr(_il.import_module(f'{__name__}.document_receipts'), name)
    if name in {'SearchConfig', 'Secret', 'search_source_inventory'}:
        return getattr(_il.import_module(f'{__name__}.native_search'), name)
    raise AttributeError(name)


def __dir__():
    return list(globals()) + __all__


__all__ = [*_LAZY, 'SearchConfig', 'Secret', 'search_source_inventory', 'FetchPolicy', 'HttpSource', 'CosSource', 'LocalSource', 'DocumentLibraryTarget', 'ReadDocumentReceipt']
