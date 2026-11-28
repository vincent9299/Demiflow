"""Adapter-backed fixed model channel bridge and JS asset locator (`runtime.agents.model_bridge`).

Bridges `demiflow.forge.runtime.sandbox.model_channel.ModelChannel` with registered
`AgentAdapter` plugins (`adapter.launch_model_broker`) without exposing client-specific
launch helpers to upper layers (`runtime.session`, `development`, `review`, `workbench`).
"""
from __future__ import annotations

import math
import os
from pathlib import Path
import re
from typing import Any, Callable
import urllib.parse

from demiflow.forge.runtime.sandbox.common import reject
from demiflow.forge.runtime.sandbox.model_channel import (
    ModelChannel,
    capabilities as _sandbox_model_capabilities,
    proxy_environment,
)

ASSETS_DIR: Path = Path(__file__).resolve().parent / 'assets'


def asset_path(name: str) -> Path:
    """Resolve a bundled runtime asset under `demiflow/forge/runtime/agents/assets/`."""
    if not isinstance(name, str) or not name or '/' in name or '\\' in name or name in {'.', '..'}:
        reject('Invalid agent runtime asset name', 'invalid_request')
    path = ASSETS_DIR / name
    if not path.is_file():
        reject(f'Missing agent runtime asset: {name}', 'inspection_incomplete')
    return path


def quota_path_for_turn(state_dir: str | Path, owner_id: str) -> tuple[Path, str]:
    """Build a validated `(budget_file_path, owner_id)` quota tuple for `ModelBroker`."""
    if not isinstance(owner_id, str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,128}', owner_id):
        reject('Invalid model quota owner identifier', 'invalid_request')
    return Path(state_dir) / f'{owner_id}.model-budget.json', owner_id


def model_channel_capabilities(agent_name: str, config: dict[str, Any]) -> dict[str, Any]:
    """Check fixed model channel readiness without reading credentials or opening sockets."""
    if agent_name in {'codex', 'deepseek'}:
        return _sandbox_model_capabilities(agent_name, config)
    url = urllib.parse.urlsplit(str(config.get('base_url', '')))
    available = bool(
        config.get('credential_env')
        and os.environ.get(config['credential_env'])
        and url.scheme in {'https', 'http'}
        and url.hostname
        and not url.username
        and not url.password
        and not url.query
        and not url.fragment
        and (url.scheme == 'https' or url.hostname in {'localhost', '127.0.0.1', '::1'})
    )
    return dict(
        available=available,
        reason='' if available else f'受限 {agent_name} 尚未配置固定模型通道',
    )


capabilities = model_channel_capabilities


def build_rpc_launcher(
    agent_name: str,
) -> Callable[[dict[str, Any], Path, str | Path], tuple[list[str], dict[str, str]]] | None:
    """Return an `rpc_launch` callback bound to `adapter.launch_model_broker` when required."""
    from .registry import get_adapter

    adapter = get_adapter(agent_name)
    if not adapter.capabilities.uses_rpc_model_broker:
        return None

    def _launch(
        broker_config: dict[str, Any],
        broker_home: Path,
        broker_root: str | Path,
    ) -> tuple[list[str], dict[str, str]]:
        launched = adapter.launch_model_broker(broker_config, Path(broker_home), Path(broker_root))
        if launched is None:
            reject(f'Adapter {agent_name!r} did not return a model broker launch command')
        return launched

    return _launch


class ModelBroker(ModelChannel):
    """Host-owned fixed model transport wired through `AgentAdapter.launch_model_broker`."""

    def __init__(
        self,
        agent_name: str,
        config: dict[str, Any],
        home: str | Path,
        *,
        deadline: float = math.inf,
        maximum: int = 16 * 1024**2,
        stderr_bytes: int = 1024**2,
        quota: tuple[Path, str] | None = None,
        defer_handshake: bool = False,
        request_seconds: float = 180,
        rpc_launch: Callable[..., tuple[list[str], dict[str, str]]] | None = None,
    ) -> None:
        effective_rpc_launch = rpc_launch if rpc_launch is not None else build_rpc_launcher(agent_name)
        super().__init__(
            agent_name,
            config,
            Path(home),
            deadline=deadline,
            maximum=maximum,
            quota=quota,
            rpc_launch=effective_rpc_launch,
            stderr_bytes=stderr_bytes,
            defer_handshake=defer_handshake,
            request_seconds=request_seconds,
        )

    @property
    def model_boundary(self) -> dict[str, Any]:
        return dict(self.child_config.get('_boundary') or {'token': self.token})

    def begin_turn(self, deadline: float, quota: tuple[Path, str]) -> None:
        """Rebind a parked warm model broker to a new turn deadline and quota."""
        self.bind_turn(deadline, quota)


def start_model_broker(
    agent_name: str,
    config: dict[str, Any],
    home: str | Path,
    *,
    deadline: float = math.inf,
    maximum: int = 16 * 1024**2,
    stderr_bytes: int = 1024**2,
    quota: tuple[Path, str] | None = None,
    defer_handshake: bool = False,
    request_seconds: float = 180,
    rpc_launch: Callable[..., tuple[list[str], dict[str, str]]] | None = None,
) -> ModelBroker:
    """Create and start a `ModelBroker` for `agent_name`."""
    return ModelBroker(
        agent_name,
        config,
        home,
        deadline=deadline,
        maximum=maximum,
        stderr_bytes=stderr_bytes,
        quota=quota,
        defer_handshake=defer_handshake,
        request_seconds=request_seconds,
        rpc_launch=rpc_launch,
    )


__all__ = [
    'ASSETS_DIR',
    'ModelBroker',
    'asset_path',
    'build_rpc_launcher',
    'capabilities',
    'model_channel_capabilities',
    'proxy_environment',
    'quota_path_for_turn',
    'start_model_broker',
]
