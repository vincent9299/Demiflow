"""Minimal Managed Agent Session primitive (`runtime.session`)."""
from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from typing import Any

from demiflow.forge.runtime.agents import (
    AgentCapabilities,
    AgentSettings,
    all_agent_private_paths,
    get_adapter,
    list_adapters,
    resolve_default_agent,
)
from .contracts import (
    AgentEvent,
    CleanupStatus,
    ManagedSession,
    SessionCallbacks,
    SessionMode,
    SessionOptions,
    ToolInterceptDecision,
    ToolInterceptRequest,
    TurnResult,
)
from .handle import open_session


def run_session_once(
    options: SessionOptions,
    prompt: str,
    *,
    callbacks: SessionCallbacks | None = None,
) -> TurnResult:
    session = open_session(options, callbacks=callbacks)
    try:
        result = session.send_turn(prompt, callbacks=callbacks)
    finally:
        cleanup = session.close()  # the one-shot session's final, observed reaping result
    return replace(result, cleanup=cleanup)


def list_session_agents() -> tuple[str, ...]:
    return tuple(list_adapters())


def resolve_session_agent(providers_config: dict[str, Any] | None = None) -> str:
    return resolve_default_agent(providers_config)


def all_session_private_paths(
    providers_config: dict[str, dict[str, Any]] | None = None,
) -> tuple[str, ...]:
    return tuple(str(p) for p in all_agent_private_paths(providers_config))


def session_agent_private_paths(name: str, config: dict[str, Any] | None = None) -> tuple[str, ...]:
    """Host-private paths declared by the named agent for its configuration."""
    return tuple(str(p) for p in get_adapter(name).default_private_read_paths(config))


def session_agent_settings(name: str) -> AgentSettings:
    """Connection-setting facts declared by the named agent: label, efforts, default endpoint, API-key route."""
    return get_adapter(name).settings


def session_agent_capabilities(name: str) -> AgentCapabilities | None:
    if name in list_adapters():
        return get_adapter(name).capabilities
    return None


def validate_session_agent(name: str, config: dict[str, Any]) -> None:
    if name in list_adapters():
        get_adapter(name).validate_installation(config)


def session_agent_runtime_paths(name: str, config: dict[str, Any]) -> tuple[str, ...]:
    if name in list_adapters():
        return tuple(str(p) for p in get_adapter(name).runtime_paths(config))
    return ()


def is_session_helper_symlink(
    relative: Path,
    target: Path,
    executables: dict[str, str | None],
) -> bool:
    rel_path = Path(relative)
    target_path = Path(target)
    mapping = executables or {}
    fallback_exe = next((v for v in mapping.values() if v), None)
    for name in list_adapters():
        exe = mapping.get(name) or fallback_exe
        if get_adapter(name).is_internal_helper_symlink(rel_path, target_path, exe):
            return True
    return False


__all__ = [
    'AgentEvent',
    'CleanupStatus',
    'ManagedSession',
    'SessionCallbacks',
    'SessionMode',
    'SessionOptions',
    'ToolInterceptDecision',
    'ToolInterceptRequest',
    'TurnResult',
    'all_session_private_paths',
    'is_session_helper_symlink',
    'list_session_agents',
    'open_session',
    'resolve_session_agent',
    'run_session_once',
    'session_agent_capabilities',
    'session_agent_private_paths',
    'session_agent_runtime_paths',
    'session_agent_settings',
    'validate_session_agent',
]
