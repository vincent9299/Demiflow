"""Pluggable third-party Coding Agent adapter registry (`runtime.agents.registry`).

Registers built-in adapters (`CodexAdapter`, `DeepSeekAdapter`, `GenericCliAdapter`)
at import time and exposes lookup, listing, default resolution, and private-path
aggregation for `runtime.session`.
"""
from __future__ import annotations

from pathlib import Path
from typing import Any

from demiflow.forge.schema import ForgeError

from .contracts import AgentAdapter

_ADAPTERS: dict[str, AgentAdapter] = {}


def register_adapter(adapter: AgentAdapter) -> AgentAdapter:
    """Register or replace an `AgentAdapter` plugin by `adapter.name`."""
    if not isinstance(adapter, AgentAdapter) or not getattr(adapter, 'name', ''):
        raise ForgeError('Invalid Coding Agent adapter registration', code='invalid_request')
    _ADAPTERS[adapter.name] = adapter
    return adapter


def get_adapter(name: str) -> AgentAdapter:
    """Look up a registered `AgentAdapter` by name; raise `ForgeError` if unknown."""
    adapter = _ADAPTERS.get(name)
    if adapter is None:
        raise ForgeError(f'Unknown Coding Agent adapter: {name!r}', code='invalid_request')
    return adapter


def list_adapters() -> tuple[str, ...]:
    """Return sorted names of all registered `AgentAdapter` plugins."""
    return tuple(sorted(_ADAPTERS))


def resolve_default_agent(providers_config: dict[str, dict[str, Any]] | None = None) -> str:
    """Select the default registered agent name given an optional providers map."""
    if providers_config:
        for name in providers_config:
            if name in _ADAPTERS:
                return name
    if _ADAPTERS:
        return next(iter(_ADAPTERS))
    raise ForgeError('No third-party Coding Agent adapter is configured', code='inspection_incomplete')


def all_agent_private_paths(providers_config: dict[str, dict[str, Any]] | None = None) -> tuple[Path, ...]:
    """Aggregate deduplicated host private paths across all registered adapters."""
    paths: list[Path] = []
    for name, adapter in _ADAPTERS.items():
        cfg = (providers_config or {}).get(name)
        for p in adapter.default_private_read_paths(cfg):
            if p not in paths:
                paths.append(p)
    return tuple(paths)


# Default built-in adapter registrations
from .codex import CodexAdapter  # noqa: E402
from .deepseek import DeepSeekAdapter  # noqa: E402
from .generic_cli import GenericCliAdapter  # noqa: E402

register_adapter(CodexAdapter())
register_adapter(DeepSeekAdapter())
register_adapter(GenericCliAdapter())

__all__ = [
    'all_agent_private_paths',
    'get_adapter',
    'list_adapters',
    'register_adapter',
    'resolve_default_agent',
]
