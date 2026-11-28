"""Terminal CLI entry (`forge session` / `forge develop`) backed by `runtime.session`."""
from __future__ import annotations

import os
from pathlib import Path
import shutil
import time
from typing import Any

import click

from ..io import no_symlinks
from ..platform import content_digest
from ..platform_environment import read_bounded
from ..project_io import decode_control
from ..review import MAX_REVIEW_SECONDS, REVIEW_SECONDS
from ..runtime.context import assemble_context
from ..runtime.env import python_runtime_dirs, validate_python_executable
from ..runtime.sandbox import (
    backend_readiness,
    build_development_sandbox_spec,
    default_runtime_paths,
    development_read_scope,
)
from ..runtime.sandbox.policy import default_private_read_paths
from ..runtime.session import (
    SessionOptions,
    all_session_private_paths,
    list_session_agents,
    resolve_session_agent,
    session_agent_private_paths,
    session_agent_runtime_paths,
    validate_session_agent,
)
from ..runtime.session.contracts import AgentEvent
from ..schema import ForgeError
from .guard import CONTROL_ENV
from .loop import (
    TURN_OUTPUT_EVENTS,
    build_development_callbacks,
    build_session_reviewer,
    open_author_session,
    run_development,
)
from .state import DevelopmentState, _private


class _DynamicAgentChoice(click.ParamType):
    """Dynamic Click parameter type resolving registered adapters from `runtime.session`."""

    name = 'agent'

    def get_metavar(self, param, ctx=None):
        names = list_session_agents()
        return '[' + '|'.join(names) + ']' if names else 'AGENT'

    def convert(self, value, param, ctx):
        if value is None:
            return None
        token = str(value).strip()
        if not token:
            self.fail('Agent adapter name cannot be empty.', param, ctx)
        names = list_session_agents()
        if names and token not in names:
            choices = ', '.join(repr(n) for n in names)
            self.fail(f'{token!r} is not one of {choices}.', param, ctx)
        return token


def agent_binding(
    provider: str,
    executable: str | Path | None = None,
    profile: str | None = None,
    model: str | None = None,
    *,
    settings: dict[str, Any] | None = None,
    restricted: bool = False,
) -> dict[str, Any]:
    """Pin author binary identity and configuration digest without client-specific hardcoding."""
    cfg = dict(settings or {})
    if executable is not None:
        cfg['executable'] = str(executable)
    if profile is not None:
        cfg['profile'] = profile
    if model is not None:
        cfg['model'] = model

    registered = list_session_agents()
    raw_exe = cfg.get('executable') or shutil.which(provider)
    if not raw_exe or not Path(raw_exe).is_file():
        raise ForgeError('The configured native author CLI is unavailable', code='not_found')
    exe_path = Path(raw_exe).resolve()
    cfg['executable'] = str(exe_path)
    # Reject an unqualified or incomplete adapter configuration before any writer admission.
    validate_session_agent(provider, cfg)

    info = exe_path.stat()
    # Pin the selected agent's own home: the first private path it declares (a directory, or a file in it).
    private_reads = session_agent_private_paths(provider, cfg) if provider in registered else ()
    home_dir = Path(private_reads[0]).resolve() if private_reads else (Path.home() / f'.{provider}').resolve()
    if home_dir.is_file():
        home_dir = home_dir.parent
    cfg_digest: dict[str, str] = {}
    if not restricted and home_dir.is_dir():
        for cand in sorted(home_dir.glob('*.toml'))[:4]:
            if cand.is_file() and not cand.is_symlink():
                try:
                    cfg_digest[str(cand)] = content_digest(read_bounded(cand, 256 * 1024).decode('utf-8', 'ignore'))
                except OSError:
                    continue
    return dict(
        provider=provider,
        executable=str(exe_path),
        profile=profile,
        model=model or cfg.get('model'),
        home=str(home_dir.absolute()),
        configuration=cfg_digest,
        executable_identity=dict(
            device=info.st_dev,
            inode=info.st_ino,
            size=info.st_size,
            modified=info.st_mtime_ns,
        ),
    )


def _load_providers_config(model_config: Path | None) -> dict[str, dict[str, Any]]:
    if model_config is None:
        return {}
    value = decode_control(read_bounded(model_config.absolute(), 1024**2))
    if not isinstance(value, dict) or not isinstance(value.get('providers'), dict):
        raise ForgeError('Model settings require a providers object', code='invalid_request')
    return {k: dict(v) for k, v in value['providers'].items() if isinstance(v, dict)}


def _load_review_fallback_config() -> dict[str, Any] | None:
    env_path = os.getenv('DEMIFLOW_FORGE_REVIEW_CONFIG')
    if not env_path:
        return None
    raw = decode_control(read_bounded(Path(env_path).absolute(), 256 * 1024))
    return dict(raw) if isinstance(raw, dict) else None


def _run_cli_session(
    *,
    root: Path,
    state_dir: Path,
    goal: str | None,
    agent: str | None,
    executable: Path | None,
    profile: str | None,
    model: str | None,
    review: bool,
    project_python: Path | None,
    read_roots: tuple[Path, ...],
    execution_mode: str,
    model_config: Path | None,
    timeout: int,
    review_timeout: int,
    resume: bool,
    status: bool,
) -> dict[str, Any]:
    state = DevelopmentState(state_dir, root)
    if status:
        return state.load()
    with state.lock():
        providers = _load_providers_config(model_config)
        registered = list_session_agents()
        selected_agent = agent
        if not selected_agent:
            if resume and state.path.exists():
                selected_agent = (state.load().get('binding') or {}).get('provider')
            if not selected_agent:
                selected_agent = resolve_session_agent(providers)

        py_str = str(project_python.absolute()) if project_python is not None else None
        if py_str:
            py_str = validate_python_executable(py_str)['path']
        raw_read_roots = tuple(Path(p).resolve() for p in read_roots)
        settings = dict(providers.get(selected_agent) or {})
        review_cfg = _load_review_fallback_config()
        if review_cfg is not None and not providers:
            review_agent = review_cfg.get('provider') or next(
                (n for n in registered if n != selected_agent),
                registered[0] if registered else selected_agent,
            )
            providers_for_review = {review_agent: review_cfg}
        else:
            providers_for_review = dict(providers)
            if review_cfg is not None:
                rev_key = review_cfg.get('provider') or next(
                    (n for n in (*providers_for_review, *registered) if n != selected_agent),
                    selected_agent,
                )
                providers_for_review.setdefault(rev_key, review_cfg)

        if execution_mode == 'restricted':
            if not backend_readiness().get('available'):
                raise ForgeError(
                    'Restricted forge session needs an available OS sandbox. Configure the backend or explicitly select --mode trusted_local.',
                    code='operation_rejected',
                )
            if model_config is not None and selected_agent not in providers:
                raise ForgeError('The selected author has no host provider configuration', code='invalid_request')
            if not settings and executable is None:
                raise ForgeError('Configure --model-config for restricted inference or supply an offline --executable')
            if settings and profile:
                raise ForgeError('The restricted model channel supplies its own private profile')
            native_exe = settings.get('executable') if settings else None
            if executable and native_exe and Path(executable).resolve() != Path(native_exe).resolve():
                raise ForgeError('Author executable differs from the configured provider')
            binding = agent_binding(
                selected_agent,
                executable or native_exe,
                profile,
                model,
                settings=settings,
                restricted=True,
            )
            if settings and (
                not isinstance(settings.get('model'), str)
                or not settings['model']
                or (model and model != settings['model'])
            ):
                raise ForgeError('Author model must match its host provider configuration')

            priv_home = _private(no_symlinks(state.directory.with_name(state.directory.name + '.author-home')))
            denied: list[Path] = [state.directory]
            for p_cfg in (*providers.values(), review_cfg):
                if isinstance(p_cfg, dict) and p_cfg.get('native_credentials'):
                    denied.append(Path(p_cfg['native_credentials']).resolve())
            for cfg_file in (model_config, os.getenv('DEMIFLOW_FORGE_REVIEW_CONFIG')):
                if cfg_file:
                    denied.append(Path(cfg_file).resolve())
            denied.extend(all_session_private_paths(providers))
            forbidden_inputs = tuple(
                dict.fromkeys(Path(p).resolve(strict=False) for p in (*denied, priv_home, *default_private_read_paths()))
            )
            if any(root.resolve().is_relative_to(p) or p.is_relative_to(root.resolve()) for p in forbidden_inputs):
                raise ForgeError('Project source overlaps private author or host settings', code='operation_rejected')

            allowed_roots = development_read_scope(
                root,
                read_roots=tuple(str(p) for p in raw_read_roots),
                denied_paths=forbidden_inputs,
            )
            binding['execution'] = dict(
                mode='restricted',
                python=py_str,
                reads=list(allowed_roots) if allowed_roots is not None else None,
                model_settings=content_digest(dict(providers=providers, review=review_cfg)),
                home=str(priv_home),
            )
            adapter_rt = session_agent_runtime_paths(selected_agent, {**settings, 'executable': binding['executable']})
            rt_paths = default_runtime_paths(
                executable=binding['executable'],
                extra_paths=(*(python_runtime_dirs(validate_python_executable(py_str)) if py_str else ()), *adapter_rt),
            )
            spec_denied = tuple(p for p in forbidden_inputs if p != Path(priv_home).resolve(strict=False))
            author_spec = build_development_sandbox_spec(
                root,
                writes=(),
                protected=(),
                read_roots=tuple(str(p) for p in raw_read_roots),
                runtime_paths=rt_paths,
                denied_paths=spec_denied,
                private_home=priv_home,
                kind='pipeline',
                phase='implementation',
                readonly=False,
                direct_network=False,
                seconds=min(86400, max(1, int(timeout))),
            )
            author_cfg = dict(settings)
            author_cfg.setdefault('executable', binding['executable'])
            author_cfg['_session_home'] = str(priv_home)
            if binding.get('model'):
                author_cfg.setdefault('model', binding['model'])
        else:
            binding = agent_binding(selected_agent, executable, profile, model, settings=settings, restricted=False)
            forbidden_inputs = default_private_read_paths()
            allowed_roots = development_read_scope(root, read_roots=tuple(str(p) for p in raw_read_roots))
            author_spec = None
            author_cfg = dict(settings)
            author_cfg['executable'] = binding['executable']
            if not settings:
                # Without host provider settings the terminal runs the author on its own native installation
                # (login, configuration and profile), as a direct terminal invocation of that CLI would.
                author_cfg['_native_home'] = True
            if profile:
                author_cfg['profile'] = profile
            if binding.get('model'):
                author_cfg['model'] = binding['model']

        ctx_bundle = assemble_context(
            root,
            role='developer',
            python=py_str,
            allowed_roots=[Path(p) for p in allowed_roots] if allowed_roots else None,
            denied_paths=forbidden_inputs,
        )

        def author_fn(proj_root, prompt, *, binding, session, lease_fd, deadline, notify, control_path=None):
            bound_sid = session
            acknowledged = False
            outcome = dict(
                completed=False,
                acknowledged=False,
                cleanup='unconfirmed',
                session=session,
                provider=binding['provider'],
            )

            def _on_event(ev: AgentEvent) -> None:
                nonlocal bound_sid, acknowledged
                if ev.kind == 'session.started':
                    sid = ev.payload.get('session_id') or ev.payload.get('thread_id')
                    if isinstance(sid, str) and sid:
                        if bound_sid and sid != bound_sid:
                            raise ForgeError('Original author session changed', code='conflict')
                        bound_sid = sid
                        notify({'session': bound_sid})
                elif ev.kind in TURN_OUTPUT_EVENTS and not acknowledged:
                    acknowledged = True
                    notify({'delivery': 'acknowledged'})

            # 1. Preparation launches nothing: a failure here leaves no author process behind.
            try:
                remaining = deadline - time.time()
                if remaining <= 0:
                    raise ForgeError('Development deadline exhausted', code='resource_limit')
                expected_binding = {k: v for k, v in binding.items() if k != 'execution'}
                current_binding = agent_binding(
                    binding['provider'],
                    binding['executable'],
                    binding.get('profile'),
                    binding.get('model'),
                    settings=settings,
                    restricted=(execution_mode == 'restricted'),
                )
                if current_binding != expected_binding:
                    raise ForgeError('Original author configuration changed before dispatch', code='conflict')
                extra_env: dict[str, str] = {}
                if control_path is not None:
                    extra_env[CONTROL_ENV] = str(control_path)
                full_prompt = prompt if (session or not ctx_bundle.get('text')) else f"{ctx_bundle['text']}\n\n## 当前工程目标\n{prompt}"
                opts = SessionOptions(
                    project_root=Path(proj_root).absolute(),
                    role='developer',
                    mode=execution_mode,  # type: ignore[arg-type]
                    agent=binding['provider'],
                    agent_config=author_cfg,
                    providers_config=providers,
                    project_python=Path(py_str) if py_str else None,
                    read_roots=raw_read_roots,
                    denied_paths=tuple(Path(p) for p in forbidden_inputs if Path(p) != Path(priv_home).resolve(strict=False)) if execution_mode == 'restricted' else tuple(Path(p) for p in forbidden_inputs),
                    extra_env=extra_env,
                    resume_session_id=session,
                    author_sandbox_spec=author_spec,
                    model_channel_config=settings if (execution_mode == 'restricted' and settings) else None,
                    turn_timeout_seconds=max(0.1, remaining),
                    direct_network=False,
                )
                callbacks = build_development_callbacks(proj_root, on_event=_on_event)
            except (OSError, ValueError, KeyboardInterrupt) as exc:
                outcome.update(reason=str(exc)[:1024] or 'Author interval not started', cleanup='complete')
                return outcome

            # 2. A failed launch carries runtime.session's observed cleanup of what it started.
            try:
                managed = open_author_session(opts, callbacks=callbacks, lease_fd=lease_fd)
            except (OSError, ValueError, KeyboardInterrupt) as exc:
                outcome.update(reason=str(exc)[:1024] or 'Author launch failed', session=bound_sid, cleanup=exc.cleanup)
                return outcome

            # 3. The turn; only a confirmed close proves that the session's process tree is gone.
            try:
                # Opening binds the native session only; the prompt is transmitted by the turn.
                notify({'delivery': 'sending'})
                turn_res = managed.send_turn(full_prompt, callbacks=callbacks, timeout_seconds=max(0.1, deadline - time.time()))
                if turn_res.session_id:
                    if bound_sid and turn_res.session_id != bound_sid:
                        raise ForgeError('Original author session changed', code='conflict')
                    bound_sid = turn_res.session_id
                    notify({'session': bound_sid})
                if not turn_res.interrupted and bound_sid:
                    if not acknowledged:
                        acknowledged = True
                        notify({'delivery': 'acknowledged'})
                    outcome.update(
                        completed=True,
                        acknowledged=True,
                        session=bound_sid,
                        authorized_paths=list(turn_res.authorized_paths),
                    )
                else:
                    outcome.update(
                        completed=False,
                        acknowledged=acknowledged,
                        session=bound_sid,
                        reason='Author turn interrupted',
                    )
            except (OSError, ValueError, KeyboardInterrupt) as exc:
                outcome.update(
                    reason=str(exc)[:1024] or 'Author cancelled',
                    acknowledged=acknowledged,
                    session=bound_sid,
                )
            finally:
                outcome['cleanup'] = 'complete' if managed.close() == 'complete' else 'unconfirmed'
            return outcome

        review_agent_name = None
        if review_cfg is not None and review_cfg.get('provider') in providers_for_review:
            review_agent_name = review_cfg['provider']
        elif providers_for_review:
            review_agent_name = next(
                (n for n in providers_for_review if n != selected_agent),
                next(iter(providers_for_review)),
            )
        reviewer_fn = build_session_reviewer(
            root,
            mode=execution_mode,
            agent=review_agent_name,
            agent_config=providers_for_review.get(review_agent_name) if review_agent_name else None,
            providers_config=providers_for_review,
            read_roots=raw_read_roots,
            denied_paths=forbidden_inputs,
            author_sandbox_spec=author_spec,
            default_timeout=float(review_timeout),
        )

        return run_development(
            state,
            goal=goal,
            binding=binding,
            author=author_fn,
            reviewer=reviewer_fn,
            auto_review=review,
            seconds=timeout,
            review_seconds=review_timeout,
            resume=resume,
            project_python=py_str,
            allowed_roots=allowed_roots,
            denied_paths=forbidden_inputs,
        )


def _attach_session_options(fn):
    options = [
        click.option('--root', required=True, type=click.Path(path_type=Path, file_okay=False)),
        click.option('--state-dir', required=True, type=click.Path(path_type=Path, file_okay=False),
                     help='Private operation directory outside the author project.'),
        click.option('--goal', help='Complete development goal; required for a new operation.'),
        click.option('--agent', type=_DynamicAgentChoice(), default=None,
                     help='Registered Coding Agent adapter name from runtime.session.'),
        click.option('--executable', type=click.Path(path_type=Path, dir_okay=False)),
        click.option('--profile', help='Existing native author profile; no privilege override is added.'),
        click.option('--model', help='Author model identifier.'),
        click.option('--review/--no-review', default=True, help='Enable independent model review after code changes.'),
        click.option('--python', 'project_python', default=None, type=click.Path(path_type=Path, dir_okay=False),
                     help='Explicit project Python interpreter for live B-class package imports and A-class checks.'),
        click.option('--read-root', 'read_roots', multiple=True, type=click.Path(path_type=Path, file_okay=False),
                     help='Restrict external reads to the specified directories and registered read-only locations.'),
        click.option('--model-config', type=click.Path(path_type=Path, dir_okay=False), envvar='DEMIFLOW_FORGE_MODEL_CONFIG',
                     help='Host provider settings for restricted inference. Credentials stay on the host.'),
        click.option('--mode', 'execution_mode', type=click.Choice(['restricted', 'trusted_local']),
                     default='restricted', show_default=True,
                     help='Sandbox execution mode (restricted uses Forge OS sandbox policy shared with Workbench).'),
        click.option('--timeout', type=click.IntRange(1, 7200), default=3600, show_default=True),
        click.option('--review-timeout', type=click.IntRange(1, MAX_REVIEW_SECONDS), default=REVIEW_SECONDS, show_default=True),
        click.option('--resume', is_flag=True, help='Continue a definitely unsent action from this receipt.'),
        click.option('--status', is_flag=True, help='Read the persisted receipt without invoking an agent.'),
        click.option('--json', 'as_json', is_flag=True),
    ]
    for opt in reversed(options):
        fn = opt(fn)
    return fn


def register(forge: click.Group, output) -> None:
    """Register `forge session` and its backward-compatible `forge develop` alias."""

    def _invoke(root, state_dir, goal, agent, executable, profile, model, review, project_python,
                read_roots, execution_mode, model_config, timeout, review_timeout, resume, status, as_json):
        output(
            root,
            as_json,
            lambda: _run_cli_session(
                root=root,
                state_dir=state_dir,
                goal=goal,
                agent=agent,
                executable=executable,
                profile=profile,
                model=model,
                review=review,
                project_python=project_python,
                read_roots=read_roots,
                execution_mode=execution_mode,
                model_config=model_config,
                timeout=timeout,
                review_timeout=review_timeout,
                resume=resume,
                status=status,
            ),
        )

    @forge.command('session')
    @_attach_session_options
    def session_cmd(**kwargs):
        """Run check/review/feedback/repair within a managed native coding session."""
        _invoke(**kwargs)

    @forge.command('develop')
    @_attach_session_options
    def develop_cmd(**kwargs):
        """Compatibility alias for `demiflow forge session`."""
        _invoke(**kwargs)


__all__ = [
    'agent_binding',
    'register',
]
