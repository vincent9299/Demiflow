"""Data acquisition behind the Dataset operators: web search, raw fetch, documents, images and reading.

The engine reaches network acquisition through Dataset.map_search_web/map_fetch;
format and evidence tools remain ordinary callbacks used by Dataset.map and by
Agent tools. Document publication belongs to an explicit write target. cosio
signs and reads COS objects for fetch; caller declarations retain all limits.
"""

import importlib as _il

_EXPORTS = {
    'cosio': ('.cosio', None),
    'FetchPolicy': ('.raw_contract', 'FetchPolicy'),
    'HttpSource': ('.raw_contract', 'HttpSource'),
    'CosSource': ('.raw_contract', 'CosSource'),
    'LocalSource': ('.raw_contract', 'LocalSource'),
    'DocumentLibraryTarget': ('.document_library_target', 'DocumentLibraryTarget'),
    'ReadDocumentReceipt': ('.document_receipts', 'ReadDocumentReceipt'),
    'SearchConfig': ('.native_search.config', 'SearchConfig'),
    'Secret': ('.native_search.config', 'Secret'),
    'search_source_inventory': ('.native_search.config', 'search_source_inventory'),
}


def __getattr__(name):
    """Submodules and contract names are imported on first use."""
    target = _EXPORTS.get(name)
    if target is None:
        raise AttributeError(name)
    module = _il.import_module(target[0], __name__)
    return module if target[1] is None else getattr(module, target[1])


def __dir__():
    return list(globals()) + __all__


__all__ = ['cosio', 'SearchConfig', 'Secret', 'search_source_inventory', 'FetchPolicy', 'HttpSource', 'CosSource', 'LocalSource', 'DocumentLibraryTarget', 'ReadDocumentReceipt']
