"""Compatibility facade forwarding `demiflow.forge.api_reference` to `demiflow.forge.runtime.context.sdk`."""
from __future__ import annotations

from .runtime.context.sdk import (
    DATASET,
    ESSENTIAL,
    MODULES,
    REFERENCE_BYTES,
    SDK_ROOT,
    SOURCE_EXCERPT_BYTES,
    api_markdown,
    build_reference,
    discover_project_sdk_symbols,
    flow_api_summaries,
    module_symbol_index,
    normalize_api_selectors,
    render_reference,
    resolve_api_symbol,
    sdk_identity,
    select_apis,
)

__all__ = [
    'DATASET',
    'ESSENTIAL',
    'MODULES',
    'REFERENCE_BYTES',
    'SDK_ROOT',
    'SOURCE_EXCERPT_BYTES',
    'api_markdown',
    'build_reference',
    'discover_project_sdk_symbols',
    'flow_api_summaries',
    'module_symbol_index',
    'normalize_api_selectors',
    'render_reference',
    'resolve_api_symbol',
    'sdk_identity',
    'select_apis',
]
