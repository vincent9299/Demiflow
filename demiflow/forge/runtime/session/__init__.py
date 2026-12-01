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
from demiflow.forge.runtime.sandbox.backends import select_backend
from demiflow.forge.runtime.sandbox.model_channel import capabilities as _model_channel_capabilities
from demiflow.forge.runtime.sandbox.policy import (
    PROTECTED_PROJECT_NAMES as _PROTECTED_PROJECT_NAMES,
    default_private_read_paths as _host_private_read_paths,
    development_read_scope as _development_read_scope,
    development_write_scope as _development_write_scope,
)
from demiflow.forge.runtime.sandbox.sandbox import link_resolves_inside as _link_resolves_inside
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
    lease_fd: int | None = None,
) -> TurnResult:
    """One turn in a fresh session; `lease_fd` is the caller's unit lease, as for `open_session`."""
    session = open_session(options, callbacks=callbacks, lease_fd=lease_fd)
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


# Facts about the OS sandbox sessions run under, for callers that size or describe a session.

def sandbox_readiness() -> dict[str, Any]:
    """Readiness of the OS sandbox backend restricted sessions launch through, with that backend's `name`."""
    backend = select_backend()
    return dict(backend.readiness(), name=backend.name)


def session_read_scope(root, *, read_roots=(), denied_paths=()) -> tuple[str, ...] | None:
    """Read scope of a developer session on `root` (None: the session inherits OS read permissions)."""
    return _development_read_scope(root, read_roots=read_roots, denied_paths=denied_paths)


def session_write_scope(root, *, mode, writes=(), kind='pipeline', phase='implementation', protected=()) -> dict[str, Any]:
    """What a developer session's grant lets it change in `root`, as plain facts a host can describe.

    Restricted mode: the OS write scope its sandbox enforces (``runtime.sandbox.policy.development_write_scope``).
    Trusted local mode has no OS isolation; the development loop enforces the same policy when the turn ends, and
    there a scoped grant covers each granted path whether it exists yet or not. ``paths`` lists a scoped grant's
    writable project-relative paths; ``protected`` the project entries that stay read-only (``.env*`` files too).
    """
    root_path = Path(root).absolute()
    if mode == 'restricted':
        policy, targets = _development_write_scope(root_path, writes=writes, kind=kind, phase=phase)
        paths = [] if policy == 'project_root' else [target.relative_to(root_path).as_posix() for target in targets]
    else:
        policy = 'project_root' if kind == 'pipeline' and phase == 'implementation' else 'scoped'
        paths = [] if policy == 'project_root' else [str(name) for name in writes]
    return dict(
        root=str(root_path), mode=mode, kind=kind, phase=phase, write_policy=policy, paths=sorted(dict.fromkeys(paths)),
        protected=[*_PROTECTED_PROJECT_NAMES, *(str(name) for name in protected if name not in _PROTECTED_PROJECT_NAMES)],
    )


def session_write_scope_enforced(session: ManagedSession, scope: dict[str, Any]) -> bool:
    """Whether `session`'s sandbox enforces the write scope `scope` (``session_write_scope``) describes."""
    spec = session.sandbox_spec
    if spec is None:
        return scope['mode'] != 'restricted'
    if spec.role != 'developer' or spec.write_policy != scope['write_policy']:
        return False
    if spec.write_policy == 'project_root':
        return True
    root = Path(spec.cwd)
    return sorted(Path(path).relative_to(root).as_posix() for path in spec.write_paths) == scope['paths']


def host_private_read_paths() -> tuple[Path, ...]:
    """Host-private paths every session denies unless explicitly granted."""
    return tuple(_host_private_read_paths())


def model_channel_readiness(name: str, config: dict[str, Any]) -> dict[str, Any]:
    """Whether the fixed model channel can serve the named agent's configuration (no credential reads)."""
    return _model_channel_capabilities(name, config)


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


def is_session_contained_link(home: Path, link: Path) -> bool:
    """Whether a link in a session's private HOME resolves inside that HOME, aliasing nothing outside it."""
    return _link_resolves_inside(home, link)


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
    'host_private_read_paths',
    'is_session_contained_link',
    'is_session_helper_symlink',
    'list_session_agents',
    'model_channel_readiness',
    'open_session',
    'resolve_session_agent',
    'run_session_once',
    'sandbox_readiness',
    'session_agent_capabilities',
    'session_agent_private_paths',
    'session_agent_runtime_paths',
    'session_agent_settings',
    'session_read_scope',
    'session_write_scope',
    'session_write_scope_enforced',
    'validate_session_agent',
]
