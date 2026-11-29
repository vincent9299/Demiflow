"""Pluggable third-party Coding Agent client adapter layer (`runtime.agents`).

This package is the sole module in DemiFlow aware of concrete third-party Coding
Agent CLI protocols, launch layouts, private home paths, and model channel bridges.
"""
from __future__ import annotations

from .codex import CodexAdapter, CodexCompactProtocol, CodexProtocol, CodexSessionDriver, is_internal_helper_symlink
from .contracts import (
    AgentAdapter,
    AgentCapabilities,
    AgentEvent,
    AgentEventKind,
    AgentLaunchSpec,
    AgentRole,
    AgentSessionDriver,
    AgentSettings,
    AgentTurnOutput,
)
from .deepseek import (
    ASSETS_DIR,
    DeepSeekAdapter,
    DeepSeekCompactProtocol,
    DeepSeekProtocol,
    DeepSeekSessionDriver,
    asset_path,
    validate_metric,
)
from .generic_cli import GenericCliAdapter, GenericCliSessionDriver
from .registry import (
    all_agent_private_paths,
    get_adapter,
    list_adapters,
    register_adapter,
    resolve_default_agent,
)
from .versions import DEFAULT_VERSIONS, is_qualified, matches_user_agent, qualified_versions

__all__ = [
    'ASSETS_DIR',
    'AgentAdapter',
    'AgentCapabilities',
    'AgentEvent',
    'AgentEventKind',
    'AgentLaunchSpec',
    'AgentRole',
    'AgentSessionDriver',
    'AgentSettings',
    'AgentTurnOutput',
    'CodexAdapter',
    'CodexCompactProtocol',
    'CodexProtocol',
    'CodexSessionDriver',
    'DEFAULT_VERSIONS',
    'DeepSeekAdapter',
    'DeepSeekCompactProtocol',
    'DeepSeekProtocol',
    'DeepSeekSessionDriver',
    'GenericCliAdapter',
    'GenericCliSessionDriver',
    'all_agent_private_paths',
    'asset_path',
    'get_adapter',
    'is_internal_helper_symlink',
    'is_qualified',
    'list_adapters',
    'matches_user_agent',
    'qualified_versions',
    'register_adapter',
    'resolve_default_agent',
    'validate_metric',
]
