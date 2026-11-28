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
from .model_bridge import (
    ModelBroker,
    build_rpc_launcher,
    model_channel_capabilities,
    proxy_environment,
    quota_path_for_turn,
    start_model_broker,
)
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
    'ModelBroker',
    'all_agent_private_paths',
    'asset_path',
    'build_rpc_launcher',
    'get_adapter',
    'is_internal_helper_symlink',
    'is_qualified',
    'list_adapters',
    'matches_user_agent',
    'model_channel_capabilities',
    'proxy_environment',
    'qualified_versions',
    'quota_path_for_turn',
    'register_adapter',
    'resolve_default_agent',
    'start_model_broker',
    'validate_metric',
]
