"""Development sessions as hosts configure and describe them; `runtime.session` runs them.

Hosts (the terminal and the Workbench) state what they grant a development session and render what
it can do; they never assemble a sandbox, read client capabilities, or talk to a client themselves.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import re
from typing import Any, Mapping, Sequence

from ..platform_environment import read_bounded
from ..runtime.context import authoritative_source_paths
from ..runtime.session import (
    SessionOptions,
    all_session_private_paths,
    host_private_read_paths,
    is_session_contained_link,
    is_session_helper_symlink,
    list_session_agents,
    model_channel_readiness,
    sandbox_readiness,
    session_agent_capabilities,
    session_agent_settings,
    session_read_scope,
    session_write_scope,
    session_write_scope_enforced,
    validate_session_agent,
)
from ..schema import ForgeError

# Engineering control files a development session may read but must not change.
_CONTROL_FILES = frozenset({'AGENTS.md', 'PIPELINE_SPEC.md'})


def session_options(
    project: Mapping[str, Any],
    *,
    role: str,
    mode: str,
    agent: str,
    agent_config: dict[str, Any],
    providers_config: dict[str, dict[str, Any]],
    project_python: Path | None,
    denied_paths: Sequence[Path],
    extra_env: dict[str, str],
    resume_session_id: str | None,
    model_channel_config: dict[str, Any] | None,
    bridge_handlers: dict[str, Any],
    turn_timeout_seconds: float,
    direct_network: bool,
    host_state_root: Path | None = None,
    sandbox_seconds: float = 0.0,
    limits: Mapping[str, int] | None = None,
) -> SessionOptions:
    """The session a host requests for `project`, its development grant (root, kind, phase, writes, ...).

    In restricted mode the grant becomes the session's sandbox facts; an implementation session may read
    the project's authoritative sources and never change its engineering control files.
    """
    grant: dict[str, Any] = {}
    if mode == 'restricted':
        authoritative = () if role == 'readonly' else tuple(
            Path(p) for p in authoritative_source_paths(project) if Path(p).is_file())
        grant = dict(
            writes=tuple(project['writes']),
            protected=tuple(project.get('protected', ())),
            extra_read_paths=authoritative,
            extra_protected=tuple(p for p in authoritative if p.name in _CONTROL_FILES),
            project_kind=project.get('kind', 'pipeline'),
            project_phase=project.get('phase', 'implementation'),
            host_state_root=host_state_root,
            sandbox_seconds=sandbox_seconds,
            **dict(limits or {}),
        )
    return SessionOptions(
        project_root=Path(project['root']).absolute(),
        role=role,  # type: ignore[arg-type]
        mode=mode,  # type: ignore[arg-type]
        agent=agent,
        agent_config=agent_config,
        providers_config=providers_config,
        project_python=project_python,
        read_roots=tuple(Path(p) for p in (project.get('read_roots') or ())),
        denied_paths=tuple(denied_paths),
        extra_env=extra_env,
        resume_session_id=resume_session_id,
        model_channel_config=model_channel_config,
        bridge_handlers=bridge_handlers,
        turn_timeout_seconds=turn_timeout_seconds,
        direct_network=direct_network,
        **grant,
    )


def execution_facts(mode: str) -> dict[str, Any]:
    """What a development session in `mode` is isolated by on this host, as hosts present it."""
    if type(mode) is not str or mode not in {'trusted_local', 'restricted'}:
        raise ForgeError('Unsupported development execution mode', code='operation_rejected')
    if mode == 'trusted_local':
        return dict(
            available=True,
            filesystem_enforcement='unsupported',
            anti_tamper=False,
            reason='可信本地模式：使用宿主权限，无 OS 文件/进程隔离。应用范围检查不能阻止同 UID 工具越界或联网。',
        )
    facts = sandbox_readiness()
    enforcement = ('landlock_seccomp' if facts['name'] == 'linux_landlock' else facts['backend']) if facts['available'] else 'unverified'
    return dict(
        available=facts['available'],
        filesystem_enforcement=enforcement,
        anti_tamper=facts['available'],
        reason=facts['reason'],
        backend=facts['backend'],
        implementation=facts['implementation'],
        host_identity=facts['identity_model'],
    )


def provider_capabilities(
    providers: Mapping[str, Mapping[str, Any]],
    *,
    mode: str,
    direct_model: bool,
    execution: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """Per configured client: whether a development session can start, and what it supports."""
    described = []
    for name, config in providers.items():
        if direct_model:
            has_credentials = bool(
                config.get('native_credentials')
                or (config.get('credential_env') and os.environ.get(config['credential_env']))
                or config.get('base_url')
            )
            model = dict(available=has_credentials,
                         reason='' if has_credentials else 'Direct model mode requires credentials or endpoint')
        else:
            model = model_channel_readiness(name, dict(config))
        ready = execution['available'] and (mode != 'restricted' or model['available'])
        caps = session_agent_capabilities(name)
        described.append(dict(
            id=name,
            ready=ready,
            reason=model['reason'] if mode == 'restricted' and not model['available'] else '',
            compaction='native' if caps is not None and caps.supports_compact else 'unsupported',
            input_requests='supported' if caps is not None and caps.supports_pre_tool_approval else 'unsupported',
            history_replay='supported' if caps is not None and caps.supports_resume else 'unsupported',
            steering='supported' if caps is not None and caps.supports_steer else 'unsupported',
        ))
    return described


def agent_settings(name: str) -> Any:
    """Connection-setting facts a client declares: label, efforts, default endpoint, API-key route."""
    return session_agent_settings(name)


def registered_agents() -> tuple[str, ...]:
    """Clients a development session can run."""
    return list_session_agents()


def validate_agent(name: str, config: Mapping[str, Any]) -> None:
    """Admit one client configuration (installation and qualified version); raises on refusal."""
    validate_session_agent(name, dict(config))


def session_private_paths(providers: Mapping[str, Mapping[str, Any]]) -> tuple[Path, ...]:
    """Host locations every development session denies: host-private defaults and each client's private state."""
    return (*host_private_read_paths(), *(Path(p) for p in all_session_private_paths(dict(providers))))


def host_private_paths() -> tuple[Path, ...]:
    """Host-private defaults denied to project reads that run outside a development session."""
    return host_private_read_paths()


def read_scope(root, *, read_roots=(), denied_paths=()) -> tuple[str, ...] | None:
    """The read scope of a development session on `root` (None: ordinary OS read permissions)."""
    return session_read_scope(root, read_roots=read_roots, denied_paths=denied_paths)


# An absolute path written in prose, up to whitespace, quotes, brackets or CJK punctuation.
_ABSOLUTE_PATH = re.compile(r'(?<![\w/.~-])/[^\s`\'"<>()\[\]{}，。；：、！？（）《》“”‘’]+')
_PARAMETER_DIRS = ('configs', 'parameters')


def _declared_external_tables(root: Path, limit: int = 64) -> list[Path]:
    """External Lance tables the project's parameter files declare by absolute path."""
    from ..project_bindings import declared_table_uris

    found: list[Path] = []
    seen = 0
    for directory in _PARAMETER_DIRS:
        base = root / directory
        if not base.is_dir() or base.is_symlink():
            continue
        for path in sorted(base.rglob('*.json')):
            seen += 1
            if seen > limit:
                return found
            if path.is_symlink() or any(part.startswith('.') for part in path.relative_to(root).parts):
                continue
            try:
                doc = json.loads(read_bounded(path, 65536).decode('utf-8'))
                uris = [uri for _, uri, _ in declared_table_uris(doc)] if isinstance(doc, dict) else []
            except (OSError, ValueError, ForgeError):
                continue
            found.extend(Path(uri) for uri in uris[:16] if isinstance(uri, str) and uri.startswith('/'))
    return found


def review_references(root, requirement: str, *, read_roots=(), denied_paths=(), limit: int = 16) -> tuple[Path, ...]:
    """External reference material an independent review reads the way the author's session reads it.

    Candidates are the absolute paths the requirement names and the external tables the project's parameter files
    declare. Each must exist outside the project and be readable under the author's grant: within its explicit read
    roots when it has them, otherwise anywhere ordinary OS permissions reach, except account, system, host-private
    and denied paths. The review sandbox keeps its scoped reads; these join them as read-only grants.
    """
    from ..project_workspace import scoped_data_location

    root_path = Path(root).absolute().resolve()
    private = (*(Path(p) for p in denied_paths), *host_private_read_paths())
    scope = session_read_scope(root_path, read_roots=read_roots, denied_paths=denied_paths)
    granted = [Path(p) for p in scope] if scope is not None else None
    raw = [match.group(0).rstrip('.,;:!?/') for match in _ABSOLUTE_PATH.finditer(requirement or '')][:256]
    candidates = [Path(text) for text in raw if text] + _declared_external_tables(root_path)
    chosen: list[Path] = []
    for candidate in candidates:
        try:
            path = candidate.resolve()
            if not path.exists() or path == root_path or path.is_relative_to(root_path):
                continue
            if scoped_data_location(root_path, path, private=private) is None:
                continue
        except (OSError, RuntimeError, ValueError):
            continue
        if granted is not None and not any(path.is_relative_to(g) for g in granted):
            continue
        if any(path.is_relative_to(kept) for kept in chosen):
            continue
        chosen = [kept for kept in chosen if not kept.is_relative_to(path)] + [path]
        if len(chosen) >= limit:
            break
    return tuple(chosen)


def turn_write_scope(project: Mapping[str, Any], *, mode: str) -> dict[str, Any]:
    """What a development turn on `project` may change under its grant, as the session enforces it.

    The facts behind the turn's grant notice (``runtime.context.session_update.grant_notice``): the same grant
    fields ``session_options`` hands the session, through the derivation its sandbox uses.
    """
    return session_write_scope(
        project['root'], mode=mode, writes=project.get('writes', ()), kind=project.get('kind', 'pipeline'),
        phase=project.get('phase', 'implementation'), protected=project.get('protected', ()))


def write_scope_enforced(session: Any, scope: Mapping[str, Any]) -> bool:
    """Whether the started `session` enforces the write scope its turn is about to describe (``turn_write_scope``)."""
    return session_write_scope_enforced(session, dict(scope))


def is_client_helper_link(relative: Path, target: Path, executables: dict[str, str | None]) -> bool:
    """Whether a link in a client's private state is one of that client's own helper links."""
    return is_session_helper_symlink(relative, target, executables)


def is_client_contained_link(root: Path, link: Path) -> bool:
    """Whether a link in a client's private state resolves inside that state, aliasing nothing outside it."""
    return is_session_contained_link(root, link)


__all__ = [
    'agent_settings',
    'execution_facts',
    'host_private_paths',
    'is_client_contained_link',
    'is_client_helper_link',
    'provider_capabilities',
    'read_scope',
    'registered_agents',
    'review_references',
    'session_options',
    'session_private_paths',
    'turn_write_scope',
    'validate_agent',
    'write_scope_enforced',
]
