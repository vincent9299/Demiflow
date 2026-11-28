"""Locked contracts for pluggable third-party Coding Agent client adapters (`runtime.agents`).

Only `demiflow.forge.runtime.session` may call concrete adapter drivers.
Upper layers (`development`, `review`, `workbench`) must never hardcode specific client names.
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Literal


AgentRole = Literal['developer', 'readonly']
AgentEventKind = Literal[
    'session.started',
    'message.delta',
    'message.completed',
    'item.updated',
    'tool.started',
    'tool.completed',
    'file.changed',
    'approval.requested',
    'usage.observed',
    'turn.started',
    'turn.completed',
    'error',
]


@dataclass(frozen=True)
class AgentCapabilities:
    """Explicit capabilities declared by a third-party Coding Agent client."""

    supports_resume: bool = False
    supports_compact: bool = False
    supports_pre_tool_approval: bool = False
    supports_steer: bool = False
    uses_rpc_model_broker: bool = False


@dataclass(frozen=True)
class AgentSettings:
    """Connection-setting facts declared by a third-party Coding Agent client for host settings."""

    label: str  # display name
    efforts: tuple[str, ...]  # reasoning-effort values the client accepts
    default_base_url: str = ''  # endpoint offered for API-key authentication when none is configured
    api_key_route: str = ''  # `model_provider` route API keys authenticate through; empty keeps the configured one


@dataclass(frozen=True)
class AgentEvent:
    """Normalized event emitted by any third-party Coding Agent driver."""

    kind: str
    payload: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class AgentLaunchSpec:
    """Standard OS process launch specification returned by `AgentAdapter.prepare_launch`."""

    agent_name: str
    command: list[str]
    env: dict[str, str]
    cwd: Path
    private_home: Path
    private_read_paths: tuple[Path, ...] = ()
    runtime_paths: tuple[Path, ...] = ()
    model: str = ''
    version: str = ''


@dataclass(frozen=True)
class AgentTurnOutput:
    """Normalized result of one completed or interrupted Agent turn."""

    session_id: str
    output_text: str
    changed_files: tuple[str, ...] = ()
    usage: dict[str, Any] = field(default_factory=dict)
    interrupted: bool = False
    raw_result: dict[str, Any] = field(default_factory=dict)


class AgentSessionDriver(ABC):
    """Protocol driver attached to a running Agent child process."""

    @property
    @abstractmethod
    def session_id(self) -> str | None:
        """Native provider session/thread identifier once bound."""

    @abstractmethod
    def start_or_resume(self, *, saved_session_id: str | None = None) -> str:
        """Initialize transport and start or resume the native Agent session."""

    @abstractmethod
    def send_turn(
        self,
        prompt: str,
        *,
        deadline: float | None = None,
        check_cancel: Callable[[], None] | None = None,
    ) -> AgentTurnOutput:
        """Execute one prompt turn and return normalized output."""

    def steer(self, text: str) -> bool:
        """Inject a mid-turn steering instruction if supported by capabilities."""
        return False

    def cancel(self) -> None:
        """Request graceful cancellation of the active turn."""

    def respond_approval(self, request_id: str, decision: dict[str, Any]) -> None:
        """Deliver an approval/rejection decision for a pending tool request."""

    def close(self) -> None:
        """Cleanly close protocol transport."""


class AgentAdapter(ABC):
    """Pluggable adapter shielding all client-specific details of one Coding Agent CLI."""

    name: str
    capabilities: AgentCapabilities
    settings: AgentSettings

    def default_private_read_paths(self, config: dict[str, Any] | None = None) -> tuple[Path, ...]:
        """Host paths that must be denied in restricted sandboxes unless explicitly granted."""
        return ()

    def runtime_paths(self, config: dict[str, Any]) -> tuple[Path, ...]:
        """Read-only binary/package paths required inside the sandbox to execute this client."""
        return ()

    @abstractmethod
    def validate_installation(self, config: dict[str, Any]) -> dict[str, Any]:
        """Verify binary existence and version qualification; raise ForgeError if invalid."""

    @abstractmethod
    def prepare_launch(
        self,
        config: dict[str, Any],
        *,
        home: Path,
        cwd: Path,
        role: AgentRole = 'developer',
        project_python: Path | None = None,
        shim_bin: Path | None = None,
        model_boundary: dict[str, Any] | None = None,
        proxy_environment: dict[str, str] | None = None,
    ) -> AgentLaunchSpec:
        """Materialize private HOME config (with inner sandbox disabled) and return launch spec.

        Without a fixed model channel the client process gets exactly the host proxy variables
        `runtime.session` hands over in `proxy_environment`; adapters never read host proxies.
        """

    def launch_model_broker(
        self,
        config: dict[str, Any],
        home: Path,
        root: Path,
        *,
        proxy_environment: dict[str, str] | None = None,
    ) -> tuple[list[str], dict[str, str]] | None:
        """Optional RPC model broker launch hook when `capabilities.uses_rpc_model_broker` is True.

        The broker runs on the host and reaches the upstream model with `proxy_environment`.
        """
        return None

    @abstractmethod
    def create_driver(
        self,
        process: Any,
        launch_spec: AgentLaunchSpec,
        config: dict[str, Any],
        *,
        saved_session_id: str | None = None,
        on_event: Callable[[AgentEvent], None] | None = None,
        on_approval: Callable[[dict[str, Any]], dict[str, Any]] | None = None,
    ) -> AgentSessionDriver:
        """Bind a protocol driver to a spawned Agent child process."""

    def run_compaction(
        self,
        config: dict[str, Any],
        *,
        home: Path,
        cwd: Path,
        session_id: str,
        launch_fn: Callable[..., Any],
        proxy_environment: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        """Compact native session history when `capabilities.supports_compact` is True."""
        raise NotImplementedError(f'{self.name} does not support native session compaction')

    def is_internal_helper_symlink(
        self,
        relative: Path,
        target: Path,
        executable: str | None,
    ) -> bool:
        """Return True if a symlink under private_home is a known internal helper of this CLI."""
        return False
