"""Locked contracts for the minimal Managed Agent Session primitive (`runtime.session`).

`runtime.session` owns process supervision (in a dedicated subreaper child process),
turn dispatch, control forwarding, and PGID reaper cleanup. It owns NO web warm-pool
(`prewarm`) and NO business check/review rules.
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Literal

from demiflow.forge.runtime.agents.contracts import AgentEvent, AgentRole


CleanupStatus = Literal['complete', 'unconfirmed', 'active']
SessionMode = Literal['restricted', 'trusted_local']


@dataclass(frozen=True)
class ToolInterceptRequest:
    """Normalized pre-tool request passed to `SessionCallbacks.on_pre_tool`."""

    kind: str  # 'command' | 'file_write' | 'tool' | 'input' | 'permission' | 'other'
    command: str | None = None
    paths: tuple[str, ...] = ()
    request_id: str = ''
    raw: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class ToolInterceptDecision:
    """Synchronous decision returned by `SessionCallbacks.on_pre_tool`."""

    allow: bool
    reason: str = ''
    guidance: str = ''


@dataclass(frozen=True)
class SessionCallbacks:
    """Generic runtime hooks injected by upper-layer callers (`development` or `review`)."""

    on_event: Callable[[AgentEvent], None] | None = None
    on_pre_tool: Callable[[ToolInterceptRequest], ToolInterceptDecision] | None = None
    on_post_write: Callable[[tuple[str, ...]], list[dict[str, Any]]] | None = None
    check_cancel: Callable[[], None] | None = None
    # Check-gated flow registration served to `forge register` through the sandbox control channel.
    register_flow: Callable[..., dict[str, Any]] | None = None
    # The caller's protected-file snapshot. Control files the host publishes over the control channel during
    # the turn are recorded in it, so the caller's end-of-turn guard keeps them as the authorized version.
    control_snapshot: dict[str, Any] | None = None
    # Receives the bounded record the sandbox's test runner reports for each finished test session (`forge/tests`);
    # its answer goes back to the runner. The caller binds the record to the project state it observes on arrival.
    on_test_run: Callable[[dict[str, Any]], dict[str, Any]] | None = None


@dataclass(frozen=True)
class SessionOptions:
    """Complete configuration for opening a persistent or one-shot ManagedSession."""

    project_root: Path
    role: AgentRole = 'developer'
    mode: SessionMode = 'restricted'
    agent: str | None = None
    agent_config: dict[str, Any] = field(default_factory=dict)
    providers_config: dict[str, dict[str, Any]] = field(default_factory=dict)
    project_python: Path | None = None
    read_roots: tuple[Path, ...] = ()
    denied_paths: tuple[Path, ...] = ()
    extra_env: dict[str, str] = field(default_factory=dict)
    resume_session_id: str | None = None
    # What the caller grants this session; runtime.session derives the OS sandbox from these facts.
    writes: tuple[str, ...] = ()
    protected: tuple[str, ...] = ()
    extra_protected: tuple[Path, ...] = ()
    extra_read_paths: tuple[Path, ...] = ()
    project_kind: str = 'pipeline'
    project_phase: str = 'implementation'
    host_state_root: Path | None = None
    sandbox_seconds: float = 0.0  # sandbox lifetime; 0 is unbounded
    rss_bytes: int = 2 * 1024**3
    processes: int = 32
    file_bytes: int = 64 * 1024**2
    private_bytes: int = 256 * 1024**2
    model_channel_config: dict[str, Any] | None = None
    bridge_handlers: dict[str, Callable[..., Any]] = field(default_factory=dict)
    turn_timeout_seconds: float = 1800.0
    direct_network: bool = False
    # Isolated diagnostic sessions have no implicit project/input capabilities.
    bridge_only: bool = False


@dataclass(frozen=True)
class TurnResult:
    """Outcome of one completed or interrupted turn on a `ManagedSession`."""

    session_id: str
    agent_name: str
    model: str
    output_text: str
    changed_files: tuple[str, ...] = ()
    authorized_paths: tuple[str, ...] = ()
    usage: dict[str, Any] = field(default_factory=dict)
    interrupted: bool = False
    cleanup: CleanupStatus = 'active'


class ManagedSession(ABC):
    """Handle to a running sandboxed Agent session (persistent multi-turn or single-shot)."""

    @property
    @abstractmethod
    def session_id(self) -> str | None:
        """Native session/thread identifier."""

    @property
    @abstractmethod
    def agent_name(self) -> str:
        """Resolved adapter name."""

    @property
    @abstractmethod
    def sandbox_spec(self) -> Any:
        """Active SandboxSpec (or None in trusted_local mode)."""

    @property
    @abstractmethod
    def compatibility_fingerprint(self) -> str:
        """Digest of project, role, python, agent, and effective sandbox permissions."""

    @property
    @abstractmethod
    def supervisor_pid(self) -> int:
        """PID of the dedicated subreaper that owns this session's whole process tree."""

    @abstractmethod
    def tree_usage(self) -> dict[str, int]:
        """Sampled `rss_bytes` and `processes` of this session's process tree, subreaper included."""

    @property
    @abstractmethod
    def alive(self) -> bool:
        """True while the session is open and both its subreaper and agent process run."""

    @abstractmethod
    def update_bridge_handlers(self, handlers: dict[str, Callable[..., Any]] | None) -> None:
        """Rebind the caller-injected control handlers for the next turn of this live session."""

    def is_compatible(self, options: SessionOptions) -> bool:
        """Return True if this live session handle matches `options` without restart."""
        return False

    @abstractmethod
    def send_turn(
        self,
        prompt: str,
        *,
        callbacks: SessionCallbacks | None = None,
        timeout_seconds: float | None = None,
    ) -> TurnResult:
        """Execute one turn on this session."""

    def steer(self, text: str) -> bool:
        """Send mid-turn steering text if supported."""
        return False

    def cancel(self) -> None:
        """Cancel the active turn."""

    def compact(self) -> dict[str, Any]:
        """Compact native session context if supported."""
        raise NotImplementedError

    def approve(self, request_id: str, decision: dict[str, Any]) -> None:
        """Deliver the caller's decision for a pending request (an approval, or the answers to an `input` request)."""

    @abstractmethod
    def close(self) -> CleanupStatus:
        """Terminate child process group via dedicated subreaper and return cleanup status."""

    def __enter__(self) -> ManagedSession:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()
