"""Pluggable third-party Coding Agent client adapter registry (`runtime.agents`)."""
from __future__ import annotations

from pathlib import Path
from typing import Any

from demiflow.forge.schema import ForgeError
from .contracts import (
    AgentAdapter,
    AgentCapabilities,
    AgentEvent,
    AgentEventKind,
    AgentLaunchSpec,
    AgentRole,
    AgentSessionDriver,
    AgentTurnOutput,
)

_ADAPTERS: dict[str, AgentAdapter] = {}


def register_adapter(adapter: AgentAdapter) -> AgentAdapter:
    _ADAPTERS[adapter.name] = adapter
    return adapter


def get_adapter(name: str) -> AgentAdapter:
    adapter = _ADAPTERS.get(name)
    if adapter is None:
        raise ForgeError(f'Unknown Coding Agent adapter: {name!r}', code='invalid_request')
    return adapter


def list_adapters() -> tuple[str, ...]:
    return tuple(sorted(_ADAPTERS))


def resolve_default_agent(providers_config: dict[str, dict[str, Any]] | None = None) -> str:
    if providers_config:
        for name in providers_config:
            if name in _ADAPTERS:
                return name
    if _ADAPTERS:
        return next(iter(_ADAPTERS))
    raise ForgeError('No third-party Coding Agent adapter is configured', code='inspection_incomplete')


def all_agent_private_paths(providers_config: dict[str, dict[str, Any]] | None = None) -> tuple[Path, ...]:
    paths: list[Path] = []
    for name, adapter in _ADAPTERS.items():
        cfg = (providers_config or {}).get(name)
        for p in adapter.default_private_read_paths(cfg):
            if p not in paths:
                paths.append(p)
    return tuple(paths)


__all__ = [
    'AgentAdapter',
    'AgentCapabilities',
    'AgentEvent',
    'AgentEventKind',
    'AgentLaunchSpec',
    'AgentRole',
    'AgentSessionDriver',
    'AgentTurnOutput',
    'all_agent_private_paths',
    'get_adapter',
    'list_adapters',
    'register_adapter',
    'resolve_default_agent',
]
