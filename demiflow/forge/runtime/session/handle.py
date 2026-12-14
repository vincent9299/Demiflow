"""Concrete `ManagedSession` implementation (`runtime.session.handle`).

Bridges `runtime.agents` pluggable client adapters with `runtime.sandbox` OS boundaries
and the dedicated `runtime.session.subreaper` process supervisor. Owns zero business
check/review policy and zero Web warm-pool (`prewarm` is owned elsewhere).
"""
from __future__ import annotations

from dataclasses import asdict
import math
import os
from pathlib import Path
import secrets
import shutil
import stat
import tempfile
import threading
import time
from typing import Any, Callable

from demiflow.forge.runtime.agents import (
    AgentAdapter,
    AgentEvent,
    AgentLaunchSpec,
    AgentSessionDriver,
    AgentTurnOutput,
    all_agent_private_paths,
    get_adapter,
    resolve_default_agent,
)
from demiflow.forge.runtime.sandbox import (
    BridgeServer,
    InputAccess,
    ModelChannel,
    SandboxShims,
    SandboxSpec,
    authorized_read_roots,
    build_development_sandbox_spec,
    build_review_sandbox_spec,
    development_write_scope,
    default_runtime_paths,
    link_resolves_inside,
    model_channel_capabilities,
    proxy_environment,
)
from demiflow.forge.runtime.env import (
    deployment_modules,
    python_runtime_dirs,
    remove as remove_package,
    validate_python_executable,
    vendor as vendor_package,
)
from demiflow.forge.runtime.sandbox.backends import backend_readiness
from demiflow.forge.runtime.sandbox.policy import default_private_read_paths
from demiflow.forge.schema import ForgeError, digest
from demiflow.resources.process_observation import descendants
from .contracts import (
    CleanupStatus,
    ManagedSession,
    SessionCallbacks,
    SessionOptions,
    ToolInterceptDecision,
    ToolInterceptRequest,
    TurnResult,
)
from .subreaper import SubreaperSupervisor, SupervisedProcess

_FORBIDDEN_SANDBOX_ENV_KEYS = frozenset({'PYTHONPATH', 'LD_PRELOAD', 'LD_LIBRARY_PATH', 'PYTHONHOME'})


class _TurnCancelledError(Exception):
    """Internal sentinel raised when `ManagedSession.cancel()` interrupts an active turn."""


def _normalize_python_path(project_python: Path | str | None) -> Path | None:
    if project_python is None:
        return None
    raw = str(project_python).strip()
    if not raw:
        return None
    return Path(raw).absolute()


def _deployment_shared_sources(root: Path) -> dict[str, str] | None:
    """Host-deployed shared Python source map for this project; an unreadable deployment map shares nothing."""
    try:
        return deployment_modules(root)
    except (ForgeError, OSError):
        return None


def _write_scope_facts(options: SessionOptions) -> list[Any] | None:
    if options.mode != 'restricted' or options.role != 'developer':
        return None
    policy, paths = development_write_scope(
        options.project_root, writes=options.writes, kind=options.project_kind, phase=options.project_phase)
    return [policy, sorted(str(path) for path in paths)]


def _compute_compatibility_fingerprint(options: SessionOptions, agent_name: str) -> str:
    py_path = _normalize_python_path(options.project_python)
    payload = {
        'project_root': str(Path(options.project_root).resolve()),
        'role': str(options.role),
        'bridge_only': options.bridge_only,
        'mode': str(options.mode),
        'agent_name': str(agent_name),
        'project_python': str(py_path) if py_path is not None else None,
        'read_roots': sorted({str(Path(p).resolve()) for p in (options.read_roots or ()) if p}),
        'denied_paths': sorted({str(Path(p).absolute()) for p in (options.denied_paths or ()) if p}),
        'direct_network': bool(options.direct_network),
        # The granted permissions the sandbox is derived from.
        'writes': sorted(options.writes),
        'protected': sorted(options.protected),
        'extra_protected': sorted({str(Path(p).absolute()) for p in options.extra_protected}),
        'extra_read_paths': sorted({str(Path(p).absolute()) for p in options.extra_read_paths}),
        'project_kind': options.project_kind,
        'project_phase': options.project_phase,
        # What the sandbox may write, resolved when it starts: a scoped grant's path that appears or disappears
        # later makes a warm session incompatible rather than serving a turn with a stale write scope.
        'write_scope': _write_scope_facts(options),
        'host_state_root': str(Path(options.host_state_root).absolute()) if options.host_state_root else None,
        'limits': [options.rss_bytes, options.processes, options.file_bytes, options.private_bytes],
    }
    return digest(payload)


def _merge_callbacks(
    base: SessionCallbacks | None,
    override: SessionCallbacks | None,
) -> SessionCallbacks:
    if base is None and override is None:
        return SessionCallbacks()
    if base is None:
        return override  # type: ignore[return-value]
    if override is None:
        return base
    return SessionCallbacks(
        on_event=override.on_event or base.on_event,
        on_pre_tool=override.on_pre_tool or base.on_pre_tool,
        on_post_write=override.on_post_write or base.on_post_write,
        check_cancel=override.check_cancel or base.check_cancel,
        register_flow=override.register_flow or base.register_flow,
        control_snapshot=override.control_snapshot if override.control_snapshot is not None else base.control_snapshot,
        on_test_run=override.on_test_run or base.on_test_run,
    )


def _extract_paths_from_payload(payload: dict[str, Any]) -> tuple[str, ...]:
    collected: list[str] = []
    for key in ('paths', 'files'):
        items = payload.get(key)
        if isinstance(items, (list, tuple)):
            for item in items:
                if isinstance(item, str) and item and item not in collected:
                    collected.append(item)
                elif isinstance(item, dict) and isinstance(item.get('path'), str) and item['path']:
                    if item['path'] not in collected:
                        collected.append(item['path'])
    single = payload.get('path')
    if isinstance(single, str) and single and single not in collected:
        collected.append(single)
    return tuple(collected)


# Requests only the caller can decide (answers to questions, permission escalation); never pre-tool interception.
_CALLER_DECIDED_KINDS = frozenset({'input', 'permission'})


def _normalize_intercept_request(payload: dict[str, Any]) -> ToolInterceptRequest:
    request_id = str(payload.get('request_id') or payload.get('id') or payload.get('call_id') or '')
    raw_cmd = payload.get('command')
    if isinstance(raw_cmd, (list, tuple)):
        command: str | None = ' '.join(str(part) for part in raw_cmd)
    elif isinstance(raw_cmd, str):
        command = raw_cmd
    else:
        command = None
    paths = _extract_paths_from_payload(payload)
    raw_kind = payload.get('kind')
    method_hint = str(payload.get('method') or '').lower()
    if raw_kind in ('command', 'file_write', 'tool', 'input', 'permission', 'other'):
        kind = str(raw_kind)
    elif command is not None or 'command' in method_hint:
        kind = 'command'
    elif paths or 'file' in method_hint or 'write' in method_hint:
        kind = 'file_write'
    else:
        kind = 'other'
    return ToolInterceptRequest(
        kind=kind,
        command=command,
        paths=paths,
        request_id=request_id,
        raw=dict(payload),
    )


class _SessionBridgeServer(BridgeServer):
    """`BridgeServer` extension dispatching `forge/dep` through `runtime.env` plus caller-injected `bridge_handlers`."""

    def __init__(
        self,
        input_access: Any = None,
        *,
        private_home: str | Path | None = None,
        extra_handlers: dict[str, Callable[..., Any]] | None = None,
        **kwargs: Any,
    ) -> None:
        """`private_home`: the agent's private HOME; packages it stages there (its $TMPDIR) may be vendored."""
        self.bridge_only = kwargs.pop('bridge_only', False)
        self.bind_handlers(extra_handlers)
        super().__init__(input_access, **kwargs)
        self.private_home = Path(private_home).resolve() if private_home is not None else None

    def bind_handlers(self, handlers: dict[str, Callable[..., Any]] | None) -> None:
        self._extra_handlers = dict(handlers or {})
        if not self.bridge_only:
            self._extra_handlers.setdefault('forge/dep', self._dependency_request)

    def _dependency_request(self, params: Any) -> dict[str, Any]:
        """Run an offline `forge dep vendor|remove` with this turn's project and read scope."""
        with self.lock:
            if self.project_root is None:
                raise ForgeError('Dependency updates require an active editable project turn', code='operation_rejected')
            if type(params) is not dict or params.get('action') not in {'vendor', 'remove'}:
                raise ForgeError('Unsupported restricted dependency operation', code='invalid_request')
            name = params.get('name')
            if not isinstance(name, str) or not name:
                raise ForgeError('Package name is required', code='invalid_request')
            if params['action'] == 'vendor':
                source = params.get('source')
                if not isinstance(source, str) or not source:
                    raise ForgeError('Vendor source directory is required', code='invalid_request')
                answer = vendor_package(
                    self.project_root,
                    name,
                    Path(source).absolute(),
                    allowed_roots=self.allowed_read_roots,
                    denied_paths=self.denied_paths,
                    exempt_roots=(self.private_home,) if self.private_home is not None else (),
                )
            else:
                answer = remove_package(self.project_root, name)
            self.authorized_layout_paths.update({'packages', f'packages/{name}'})
            return answer

    def dispatch(self, method: str, params: Any, active: Any) -> Any:
        if self.bridge_only and method not in self._extra_handlers:
            raise ForgeError('Session capability not granted', code='operation_rejected')
        custom = self._extra_handlers.get(method)
        if custom is not None:
            with self.lock:
                if active is None or active is not self.input_access:
                    raise ForgeError('Development control capability does not match this turn', code='not_found')
                active.require_active()
            return custom(params)
        return super().dispatch(method, params, active)


class _ManagedAgentSession(ManagedSession):
    """Live persistent or single-turn handle to a sandboxed Agent session."""

    def __init__(
        self,
        options: SessionOptions,
        *,
        agent_name: str,
        adapter: AgentAdapter,
        config: dict[str, Any],
        launch_cfg: dict[str, Any],
        proxy_environment: dict[str, str],
        launch_spec: AgentLaunchSpec,
        sandbox_spec: SandboxSpec | None,
        fingerprint: str,
        project_root: Path,
        agent_home: Path,
        host_ctrl_dir: Path,
        input_scratch: Path,
        temp_root: Path,
        effective_denied: tuple[Path, ...],
        runtime_paths: tuple[str, ...],
        allowed_read_roots: tuple[str, ...] | None,
        shims: SandboxShims,
        bridge: _SessionBridgeServer,
        model_channel: ModelChannel | None,
        supervisor: SubreaperSupervisor,
        process: SupervisedProcess,
        default_callbacks: SessionCallbacks | None,
    ) -> None:
        self._options = options
        self._agent_name = agent_name
        self._adapter = adapter
        self._config = config
        self._launch_cfg = launch_cfg
        self._proxy_environment = proxy_environment
        self._launch_spec = launch_spec
        self._sandbox_spec = sandbox_spec
        self._fingerprint = fingerprint
        self._project_root = project_root
        self._agent_home = agent_home
        self._host_ctrl_dir = host_ctrl_dir
        self._input_scratch = input_scratch
        self._temp_root = temp_root
        self._effective_denied = effective_denied
        self._runtime_paths = runtime_paths
        self._allowed_read_roots = allowed_read_roots
        self._shims = shims
        self._bridge = bridge
        self._model_channel = model_channel
        self._supervisor = supervisor
        self._process = process
        self._default_callbacks = default_callbacks
        self._bridge_handlers: dict[str, Callable[..., Any]] = dict(options.bridge_handlers or {})

        self._turn_lock = threading.Lock()
        self._reap_lock = threading.Lock()
        self._close_lock = threading.RLock()
        self._approval_cond = threading.Condition()
        self._pending_approvals: dict[str, dict[str, Any]] = {}
        self._handled_approval_ids: set[str] = set()
        self._post_write_seen: set[str] = set()
        self._turn_changed_files: list[str] = []
        self._turn_usage: dict[str, Any] = {}
        self._turn_partial_text: list[str] = []

        self._active_callbacks: SessionCallbacks = default_callbacks or SessionCallbacks()
        self._active_turn = False
        self._cancel_requested = threading.Event()
        self._timed_out = threading.Event()
        self._terminated_processes = False
        self._closed = False
        self._author_released = False  # the native session was handed to an out-of-process compaction
        self._cleanup_status: CleanupStatus = 'active'
        self._session_id: str | None = options.resume_session_id
        self._model_name: str = str(launch_spec.model or config.get('model') or '')

        self._driver: AgentSessionDriver = adapter.create_driver(
            process,
            launch_spec,
            launch_cfg,
            saved_session_id=options.resume_session_id,
            on_event=self._handle_driver_event,
            on_approval=self._handle_driver_approval,
        )

        # Bind/resume native session once at session open so multi-turn calls reuse it.
        if self._model_channel is not None:
            init_deadline = time.time() + max(30.0, float(options.turn_timeout_seconds or 60.0))
            self._model_channel.bind_turn(init_deadline, (self._host_ctrl_dir / 'quota-init.json', 'session-init'))
        try:
            started_id = self._driver.start_or_resume(saved_session_id=options.resume_session_id)
            if started_id:
                self._session_id = str(started_id)
        finally:
            if self._model_channel is not None:
                self._model_channel.park_idle()

    @property
    def session_id(self) -> str | None:
        return self._session_id or self._driver.session_id

    @property
    def agent_name(self) -> str:
        return self._agent_name

    @property
    def sandbox_spec(self) -> SandboxSpec | None:
        return self._sandbox_spec

    @property
    def compatibility_fingerprint(self) -> str:
        return self._fingerprint

    @property
    def cleanup_status(self) -> CleanupStatus:
        return self._cleanup_status

    @property
    def supervisor_pid(self) -> int:
        return self._supervisor.subreaper_pid

    def tree_usage(self) -> dict[str, int]:
        rows = descendants(self._supervisor.subreaper_pid, include_owner=True)
        return {'rss_bytes': sum(row['rss_bytes'] for row in rows.values()), 'processes': len(rows)}

    @property
    def alive(self) -> bool:
        return (not self._closed and not self._author_released and self._supervisor.is_alive()
                and self._process.poll() is None)

    def update_bridge_handlers(self, handlers: dict[str, Callable[..., Any]] | None) -> None:
        if self._options.bridge_only:
            raise ForgeError('Isolated bridge capabilities are immutable', code='operation_rejected')
        mapping = dict(handlers or {})
        self._bridge_handlers = mapping
        with self._bridge.lock:
            self._bridge.bind_handlers({
                k: v for k, v in mapping.items()
                if k not in {'forge/review', 'forge/projects'}
            })

    def is_compatible(self, options: SessionOptions) -> bool:
        if self._closed or self._terminated_processes or self._author_released:
            return False
        if not self._supervisor.is_alive():
            return False
        if self._process.poll() is not None:
            return False
        try:
            other_agent = options.agent or resolve_default_agent(options.providers_config)
            other_fp = _compute_compatibility_fingerprint(options, other_agent)
        except (ForgeError, OSError, ValueError):
            return False
        return other_fp == self._fingerprint

    def _emit_event(self, event: AgentEvent) -> None:
        cb = self._active_callbacks.on_event
        if cb is not None:
            cb(event)

    def _handle_driver_event(self, event: AgentEvent) -> None:
        kind = event.kind
        payload = event.payload or {}

        if kind == 'session.started':
            sid = payload.get('session_id')
            if isinstance(sid, str) and sid:
                self._session_id = sid
            self._emit_event(event)
            return

        if kind == 'message.delta':
            delta = payload.get('delta') or payload.get('text')
            if isinstance(delta, str) and delta:
                self._turn_partial_text.append(delta)
            self._emit_event(event)
            return

        if kind == 'usage.observed':
            if isinstance(payload, dict):
                self._turn_usage.update(payload)
            self._emit_event(event)
            return

        if kind == 'approval.requested':
            req = _normalize_intercept_request(payload)
            if req.request_id and req.request_id in self._handled_approval_ids:
                return
            pre_hook = self._active_callbacks.on_pre_tool
            if (req.kind not in _CALLER_DECIDED_KINDS and self._adapter.capabilities.supports_pre_tool_approval
                    and pre_hook is not None):
                if req.request_id:
                    self._handled_approval_ids.add(req.request_id)
                decision_obj = pre_hook(req)
                decision_dict = asdict(decision_obj)
                self._driver.respond_approval(req.request_id, decision_dict)
                return
            self._emit_event(event)
            return

        if kind == 'file.changed':
            self._emit_event(event)
            paths = _extract_paths_from_payload(payload)
            for p in paths:
                if p not in self._turn_changed_files:
                    self._turn_changed_files.append(p)
            post_hook = self._active_callbacks.on_post_write
            if paths and post_hook is not None:
                unseen = tuple(p for p in paths if p not in self._post_write_seen)
                target_paths = unseen or paths
                self._post_write_seen.update(target_paths)
                diagnostics = post_hook(target_paths)
                if diagnostics:
                    self._emit_event(AgentEvent('item.updated', {'diagnostics': list(diagnostics)}))
            return

        self._emit_event(event)

    def _handle_driver_approval(self, raw_request: dict[str, Any]) -> dict[str, Any]:
        req = _normalize_intercept_request(raw_request)
        if req.request_id:
            self._handled_approval_ids.add(req.request_id)
        caller_decides = req.kind in _CALLER_DECIDED_KINDS
        pre_hook = self._active_callbacks.on_pre_tool
        if not caller_decides and self._adapter.capabilities.supports_pre_tool_approval and pre_hook is not None:
            decision_obj: ToolInterceptDecision = pre_hook(req)
            return asdict(decision_obj)

        # Caller-decided requests already reached the caller as `approval.requested`; otherwise there is
        # no synchronous on_pre_tool hook: emit approval.requested. Either way wait for approve().
        if not caller_decides:
            self._emit_event(AgentEvent('approval.requested', dict(raw_request)))
        if not req.request_id:
            return {'allow': False, 'reason': 'Missing request_id for manual approval', 'guidance': ''}
        with self._approval_cond:
            while (
                req.request_id not in self._pending_approvals
                and not self._closed
                and not self._cancel_requested.is_set()
                and not self._timed_out.is_set()
            ):
                self._approval_cond.wait(timeout=0.1)
            if req.request_id in self._pending_approvals:
                return self._pending_approvals.pop(req.request_id)
        return {'allow': False, 'reason': 'Session interrupted while awaiting approval', 'guidance': ''}

    def _terminate_session_processes(self, *, grace_seconds: float = 0.25, reap_timeout: float = 5.0) -> CleanupStatus:
        with self._reap_lock:
            if self._terminated_processes and self._cleanup_status in ('complete', 'unconfirmed'):
                return self._cleanup_status
            cleanup = self._supervisor.terminate_all(grace_seconds=grace_seconds, reap_timeout=reap_timeout)
            self._terminated_processes = True
            self._cleanup_status = cleanup
            return cleanup

    def send_turn(
        self,
        prompt: str,
        *,
        callbacks: SessionCallbacks | None = None,
        timeout_seconds: float | None = None,
    ) -> TurnResult:
        if self._closed or self._terminated_processes:
            raise ForgeError('Managed session is closed or already terminated', code='conflict')
        if self._author_released:
            raise ForgeError('Managed session handed its native session to a compaction; open a new session',
                             code='conflict')
        if not self._turn_lock.acquire(blocking=False):
            raise ForgeError('Managed session already has an active turn', code='busy')

        effective_callbacks = _merge_callbacks(self._default_callbacks, callbacks)
        effective_timeout = float(
            self._options.turn_timeout_seconds if timeout_seconds is None else timeout_seconds
        )
        has_deadline = effective_timeout > 0 and math.isfinite(effective_timeout)
        wall_deadline = (time.time() + effective_timeout) if has_deadline else None
        mono_deadline = (time.monotonic() + effective_timeout) if has_deadline else None

        turn_id = secrets.token_hex(16)
        epoch = secrets.token_hex(8)
        self._active_callbacks = effective_callbacks
        self._cancel_requested.clear()
        self._timed_out.clear()
        self._handled_approval_ids.clear()
        self._post_write_seen.clear()
        self._turn_changed_files.clear()
        self._turn_usage.clear()
        self._turn_partial_text.clear()
        self._active_turn = True

        def _check_turn_active() -> None:
            if effective_callbacks.check_cancel is not None:
                effective_callbacks.check_cancel()
            if self._cancel_requested.is_set() or self._closed:
                raise _TurnCancelledError('Session turn cancelled')
            if mono_deadline is not None and time.monotonic() >= mono_deadline:
                self._timed_out.set()
                raise TimeoutError(f'Agent session turn exceeded timeout ({effective_timeout}s)')

        handlers = self._bridge_handlers
        delivery_review = handlers.get('forge/review')
        catalog = handlers.get('forge/projects')

        input_access = InputAccess(
            turn_id,
            {'root': str(self._project_root)},
            self._input_scratch,
            denied_paths=self._effective_denied,
            runtime_paths=self._runtime_paths,
            deadline=wall_deadline if wall_deadline is not None else math.inf,
            epoch=epoch,
            check_active=_check_turn_active,
        )
        self._bridge.set_turn(
            input_access,
            delivery_review=delivery_review,
            project_root=self._project_root if self._options.role == 'developer' else None,
            catalog=catalog,
            allowed_read_roots=self._allowed_read_roots,
            denied_paths=self._effective_denied,
            register_flow=effective_callbacks.register_flow,
            protected_snapshot=effective_callbacks.control_snapshot,
            test_run=effective_callbacks.on_test_run,
        )
        self._shims.set_control_binding(self._bridge.token, turn_id, epoch)
        if self._model_channel is not None:
            mc_deadline = wall_deadline if wall_deadline is not None else (time.time() + 86400.0)
            self._model_channel.bind_turn(mc_deadline, (self._host_ctrl_dir / f'quota-{turn_id}.json', turn_id))

        watchdog: threading.Timer | None = None
        if has_deadline:
            def _on_timeout() -> None:
                if not self._active_turn:
                    return
                self._timed_out.set()
                with self._approval_cond:
                    self._approval_cond.notify_all()
                try:
                    self._driver.cancel()
                except Exception:
                    pass
                self._terminate_session_processes(grace_seconds=0.15, reap_timeout=5.0)

            watchdog = threading.Timer(effective_timeout, _on_timeout)
            watchdog.daemon = True
            watchdog.start()

        turn_output: AgentTurnOutput | None = None
        try:
            _check_turn_active()
            turn_output = self._driver.send_turn(
                prompt,
                deadline=wall_deadline,
                check_cancel=_check_turn_active,
            )
            if turn_output.session_id:
                self._session_id = str(turn_output.session_id)
        except (_TurnCancelledError, TimeoutError) as exc:
            if isinstance(exc, TimeoutError):
                self._timed_out.set()
        except Exception as exc:
            if self._timed_out.is_set() or self._cancel_requested.is_set():
                pass
            elif (
                isinstance(exc, ForgeError)
                and exc.code == 'resource_limit'
                and mono_deadline is not None
                and time.monotonic() >= mono_deadline
            ):
                self._timed_out.set()
            else:
                self._terminate_session_processes(grace_seconds=0.15, reap_timeout=5.0)
                raise
        finally:
            self._active_turn = False
            if watchdog is not None:
                watchdog.cancel()
            self._shims.clear_control_binding()
            bridge_paths = self._bridge.finish_turn()
            if self._model_channel is not None:
                self._model_channel.park_idle()
            self._active_callbacks = self._default_callbacks or SessionCallbacks()
            self._turn_lock.release()

        merged_files: list[str] = list(self._turn_changed_files)
        if turn_output is not None:
            for f in turn_output.changed_files:
                if f not in merged_files:
                    merged_files.append(f)
        for bp in bridge_paths:
            if bp not in merged_files:
                merged_files.append(bp)

        merged_usage = dict(self._turn_usage)
        if turn_output is not None and turn_output.usage:
            merged_usage.update(turn_output.usage)

        interrupted = bool(
            self._timed_out.is_set()
            or self._cancel_requested.is_set()
            or (turn_output is not None and turn_output.interrupted)
        )
        cleanup: CleanupStatus = 'active'
        if self._timed_out.is_set() or self._cancel_requested.is_set() or self._terminated_processes:
            cleanup = self._terminate_session_processes(grace_seconds=0.2, reap_timeout=5.0)
            if self._timed_out.is_set() and effective_callbacks.on_event is not None:
                effective_callbacks.on_event(
                    AgentEvent('error', {'code': 'timeout', 'message': f'Turn timed out after {effective_timeout}s'})
                )

        output_text = (
            turn_output.output_text
            if turn_output is not None
            else ''.join(self._turn_partial_text)
        )
        return TurnResult(
            session_id=str(self.session_id or ''),
            agent_name=self._agent_name,
            model=self._model_name,
            output_text=output_text,
            changed_files=tuple(merged_files),
            authorized_paths=tuple(bridge_paths),
            usage=merged_usage,
            interrupted=interrupted,
            cleanup=cleanup,
        )

    def steer(self, text: str) -> bool:
        if (self._closed or self._terminated_processes or self._author_released
                or not self._adapter.capabilities.supports_steer):
            return False
        return bool(self._driver.steer(text))

    def cancel(self) -> None:
        self._cancel_requested.set()
        with self._approval_cond:
            self._approval_cond.notify_all()
        try:
            self._driver.cancel()
        except Exception:
            pass
        if self._active_turn:
            self._terminate_session_processes(grace_seconds=0.2, reap_timeout=5.0)

    def compact(self) -> dict[str, Any]:
        if self._closed:
            raise ForgeError('Managed session is closed', code='conflict')
        if not self._adapter.capabilities.supports_compact:
            raise NotImplementedError(f'{self._agent_name} does not support native session compaction')
        sid = self.session_id
        if not sid:
            raise ForgeError('Cannot compact session before native session_id is bound', code='conflict')
        self._release_author()

        def _launch_compact(command: list[str], env: dict[str, str] | None = None, cwd: Path | str | None = None) -> SupervisedProcess:
            c_env = dict(env or self._launch_spec.env)
            if self._options.mode == 'restricted':
                for bad_key in _FORBIDDEN_SANDBOX_ENV_KEYS:
                    c_env.pop(bad_key, None)
            return self._supervisor.spawn(
                command,
                env=c_env,
                cwd=cwd or self._project_root,
                mode=self._options.mode,
                sandbox_spec=self._sandbox_spec,
                control_socket=self._bridge.path if self._options.mode == 'restricted' else None,
                model_socket=(
                    self._model_channel.socket_path
                    if (self._options.mode == 'restricted' and self._model_channel is not None)
                    else None
                ),
            )

        if self._model_channel is not None:
            compact_deadline = time.time() + max(60.0, float(self._options.turn_timeout_seconds or 180.0))
            compact_id = 'compact-' + secrets.token_hex(8)
            self._model_channel.bind_turn(compact_deadline, (self._host_ctrl_dir / f'quota-{compact_id}.json', compact_id))
        try:
            return self._adapter.run_compaction(
                self._launch_cfg,
                home=self._agent_home,
                cwd=self._project_root,
                session_id=sid,
                launch_fn=_launch_compact,
                proxy_environment=self._proxy_environment,
            )
        finally:
            if self._model_channel is not None:
                self._model_channel.park_idle()

    def _release_author(self) -> None:
        """Hand the native session to an out-of-process operation on the saved session (compaction).

        Native compaction runs in its own process and resumes the saved session, while this handle's author
        connection resumed it when the handle opened. A client may let only one connection hold a session and refuse
        a second one while the first holds it, so the author connection closes its session first and its process is
        given a moment to exit. The handle then sends no further turns; hosts close it
        after a compaction as before, which reaps what is left.
        """
        self._author_released = True
        try:
            self._driver.close()
        except Exception:
            pass
        until = time.monotonic() + 5.0
        while self._process.poll() is None and time.monotonic() < until:
            time.sleep(0.05)

    def approve(self, request_id: str, decision: dict[str, Any]) -> None:
        if self._closed:
            raise ForgeError('Managed session is closed', code='conflict')
        with self._approval_cond:
            self._pending_approvals[request_id] = dict(decision)
            self._approval_cond.notify_all()
        try:
            self._driver.respond_approval(request_id, dict(decision))
        except Exception:
            pass

    def close(self) -> CleanupStatus:
        # Other threads wait for the one shutdown and get its observed result. A call
        # nested inside that shutdown (same thread) cannot wait: nothing is confirmed yet.
        with self._close_lock:
            if self._closed:
                return 'unconfirmed' if self._cleanup_status == 'active' else self._cleanup_status
            self._closed = True
            self._cancel_requested.set()
            with self._approval_cond:
                self._approval_cond.notify_all()

            try:
                self._driver.close()
            except Exception:
                pass

            with self._reap_lock:  # a racing turn-end reap reads this result instead of its own
                cleanup = self._supervisor.shutdown(grace_seconds=0.25, reap_timeout=5.0)
                self._terminated_processes = True
                self._cleanup_status = cleanup
            self._process.close_streams()

            try:
                self._bridge.close()
            except Exception:
                pass
            if self._model_channel is not None:
                try:
                    self._model_channel.close()
                except Exception:
                    pass
            try:
                self._shims.close()
            except Exception:
                pass
            if cleanup == 'complete':
                shutil.rmtree(self._temp_root, ignore_errors=True)
            return cleanup


def _validate_agent_home(home: Path, adapter: AgentAdapter, executable: str | None) -> None:
    """Reject links leaving a persistent agent HOME (except the adapter's own helpers) and special files
    before adapter preparation."""
    info = home.lstat()
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
        raise ValueError('Provider private HOME contains a link alias or non-directory')
    os.chmod(home, 0o700)
    pending = [home]
    scanned = 0
    while pending:
        cur = pending.pop()
        with os.scandir(cur) as entries:
            for entry in entries:
                scanned += 1
                if scanned > 65536:
                    raise ForgeError('Provider private HOME exceeds entry scan budget', code='resource_limit')
                st = entry.stat(follow_symlinks=False)
                child = Path(entry.path)
                rel = child.relative_to(home)
                if stat.S_ISLNK(st.st_mode):
                    if link_resolves_inside(home, child):
                        continue
                    target = child.readlink()
                    resolved_target = (child.parent / target).resolve(strict=False)
                    if not adapter.is_internal_helper_symlink(rel, resolved_target, executable):
                        raise ValueError(f'Provider private HOME contains an unexpected link alias: {rel}')
                    continue
                if stat.S_ISDIR(st.st_mode):
                    pending.append(child)
                elif not stat.S_ISREG(st.st_mode) or st.st_nlink != 1:
                    raise ValueError(f'Provider private HOME contains an unsupported entry or link alias: {rel}')
    shutil.rmtree(home / 'tmp', ignore_errors=True)


def open_session(
    options: SessionOptions,
    callbacks: SessionCallbacks | None = None,
    *,
    lease_fd: int | None = None,
) -> ManagedSession:
    """Open a managed, sandboxed Coding Agent session supervised by a dedicated subreaper.

    `lease_fd` is the caller's unit lease. The session subreaper holds it until it has reaped
    its whole process tree and exited (the agent never inherits it), so its release proves
    that no process of this session runs any more, even if the caller dies.

    Every exception raised here carries `cleanup`, with `close()`'s meaning: 'complete' when
    nothing was started under the session subreaper or it confirmed reaping everything,
    otherwise 'unconfirmed'.
    """
    temp_root: Path | None = None
    shims: SandboxShims | None = None
    bridge: _SessionBridgeServer | None = None
    model_channel: ModelChannel | None = None
    supervisor: SubreaperSupervisor | None = None
    process: SupervisedProcess | None = None
    starting = False

    try:
        if options.bridge_only and (options.mode != 'restricted' or options.role != 'readonly'
                or options.direct_network or options.read_roots or options.extra_read_paths
                or options.resume_session_id or not options.model_channel_config or len(options.bridge_handlers) != 1):
            raise ForgeError('Isolated bridge requires a new restricted read-only session', code='invalid_request')
        if options.role not in ('developer', 'readonly'):
            raise ForgeError(f'Unsupported session role: {options.role!r}', code='invalid_request')
        if options.mode not in ('restricted', 'trusted_local'):
            raise ForgeError(f'Unsupported session mode: {options.mode!r}', code='invalid_request')
        if lease_fd is not None:
            if type(lease_fd) is not int or lease_fd < 3:
                raise ForgeError('Invalid development process lease descriptor', code='invalid_request')
            os.fstat(lease_fd)
        if options.mode == 'restricted':
            # The backend the session subreaper will launch through; refuse before any preparation.
            readiness = backend_readiness()
            if not readiness['available']:
                raise ForgeError(f"Restricted sandbox is unavailable: {readiness['reason']}", code='operation_rejected')

        project_root = Path(options.project_root).resolve()
        if not project_root.is_dir():
            raise ForgeError(f'Session project_root does not exist: {project_root}', code='not_found')

        agent_name = options.agent or resolve_default_agent(options.providers_config)
        adapter = get_adapter(agent_name)
        raw_cfg = options.agent_config or (options.providers_config or {}).get(agent_name, {})
        cfg = dict(raw_cfg)
        adapter.validate_installation(cfg)

        fingerprint = _compute_compatibility_fingerprint(options, agent_name)
        project_python_path = (
            _normalize_python_path(options.project_python) if options.role == 'developer' else None
        )

        temp_root = Path(tempfile.mkdtemp(prefix='demiflow-session-'))
        os.chmod(temp_root, 0o700)
        custom_home_raw = cfg.get('_session_home')
        if isinstance(custom_home_raw, (str, Path)) and str(custom_home_raw).strip():
            agent_home = Path(custom_home_raw).absolute()
            if not agent_home.exists():
                agent_home.mkdir(parents=True, mode=0o700, exist_ok=True)
            _validate_agent_home(agent_home, adapter, cfg.get('executable'))
        else:
            agent_home = temp_root / 'home'
            agent_home.mkdir(mode=0o700)
        host_ctrl_dir = temp_root / 'host'
        host_ctrl_dir.mkdir(mode=0o700)
        input_scratch = host_ctrl_dir / 'input-scratch'
        input_scratch.mkdir(mode=0o700)
        broker_home = host_ctrl_dir / 'model-broker'
        broker_home.mkdir(mode=0o700)

        active_cred: Path | None = None
        if options.mode == 'restricted' and options.direct_network and cfg.get('native_credentials'):
            cred_cand = Path(str(cfg['native_credentials'])).resolve()
            if cred_cand.is_file():
                active_cred = cred_cand

        denied_candidates: list[Path] = [
            *(Path(p) for p in (options.denied_paths or ())),
            *all_agent_private_paths(options.providers_config),
            *adapter.default_private_read_paths(cfg),
            host_ctrl_dir,
        ]

        # Set up ModelChannel when restricted + either explicitly configured or channel-capable.
        if options.mode == 'restricted':
            mc_cfg: dict[str, Any] | None = None
            if options.model_channel_config is not None:
                mc_cfg = dict(options.model_channel_config)
            elif not options.direct_network and model_channel_capabilities(agent_name, cfg).get('available'):
                mc_cfg = dict(cfg)
            if mc_cfg is not None:
                rpc_launch = None
                if adapter.capabilities.uses_rpc_model_broker:
                    def _rpc_launch(settings: dict[str, Any], directory: str | Path, root_str: str | Path) -> tuple[list[str], dict[str, str]]:
                        # The broker runs on the host and reaches the upstream model through the proxies its settings opt into.
                        res = adapter.launch_model_broker(settings, Path(directory), Path(root_str),
                                                          proxy_environment=proxy_environment(settings))
                        if res is None:
                            raise ForgeError(
                                f'Adapter {agent_name!r} declared uses_rpc_model_broker without launch_model_broker',
                                code='invalid_request',
                            )
                        return res
                    rpc_launch = _rpc_launch

                req_secs = min(3600.0, max(1.0, float(options.turn_timeout_seconds or 180.0)))
                model_channel = ModelChannel(
                    agent_name,
                    mc_cfg,
                    broker_home,
                    deadline=time.time() + max(60.0, float(options.turn_timeout_seconds or 1800.0)),
                    maximum=64 * 1024**2,
                    quota=None,
                    rpc_launch=rpc_launch,
                    request_seconds=req_secs,
                    **({'request_limit': 8} if options.bridge_only else {}),
                )
                denied_candidates.append(model_channel.socket_dir)

        client_proxies: dict[str, str] = {}
        if model_channel is not None:
            model_boundary: dict[str, Any] | None = dict(model_channel.child_config['_boundary'])
            launch_cfg = {
                k: v for k, v in cfg.items()
                if k not in {'native_credentials', 'credential_env', 'base_url', 'inherit_proxy'}
            }
        elif options.mode == 'restricted' and not options.direct_network:
            model_boundary = None
            launch_cfg = {
                k: v for k, v in cfg.items()
                if k not in {'native_credentials', 'credential_env', 'inherit_proxy'}
            }
        else:
            model_boundary = None
            launch_cfg = dict(cfg)
            # Without a fixed model channel the client reaches its model through the host proxies it opts into.
            client_proxies = proxy_environment(cfg)

        extra_bridge = {
            k: v for k, v in (options.bridge_handlers or {}).items()
            if k not in {'forge/review', 'forge/projects'}
        }
        bridge = _SessionBridgeServer(private_home=agent_home, extra_handlers=extra_bridge,
                                      bridge_only=options.bridge_only)
        denied_candidates.append(bridge.directory)

        filtered_denied = tuple(
            p for p in denied_candidates
            if active_cred is None or p.resolve(strict=False) != active_cred
        )

        if options.role == 'readonly':
            allowed_read_roots: tuple[str, ...] | None = authorized_read_roots(
                project_root,
                read_roots=options.read_roots,
                denied_paths=filtered_denied,
                private_home=agent_home,
            )
        elif options.read_roots:
            allowed_read_roots = authorized_read_roots(
                project_root,
                read_roots=options.read_roots,
                denied_paths=filtered_denied,
                private_home=agent_home,
            )
        else:
            allowed_read_roots = None

        interpreter = validate_python_executable(project_python_path) if project_python_path is not None else None
        shims = SandboxShims(
            {
                'root': str(project_root),
                'bridge_method': next(iter(extra_bridge)) if options.bridge_only else None,
                'kind': options.project_kind if options.role == 'developer' else 'review',
                'phase': options.project_phase if options.role == 'developer' else 'review',
                'writes': list(options.writes) if options.role == 'developer' else [],
                'dev_network': bool(options.direct_network),
            },
            execution_mode=options.mode,
            project_python=interpreter['path'] if interpreter is not None else None,
            shared_sources=_deployment_shared_sources(project_root) if interpreter is not None else None,
            input_access=not options.bridge_only,
            readonly=options.bridge_only,
            allowed_read_roots=allowed_read_roots,
            denied_paths=filtered_denied,
        )

        launch_spec = adapter.prepare_launch(
            launch_cfg,
            home=agent_home,
            cwd=project_root,
            role=options.role,
            project_python=project_python_path,
            shim_bin=shims.bin,
            model_boundary=model_boundary,
            proxy_environment=client_proxies,
        )

        effective_denied = tuple(
            p for p in (*filtered_denied, *launch_spec.private_read_paths)
            if active_cred is None or Path(p).resolve(strict=False) != active_cred
        )
        rt_paths = default_runtime_paths(
            executable=cfg.get('executable') or (launch_spec.command[0] if launch_spec.command else None),
            extra_paths=(
                *(python_runtime_dirs(interpreter) if interpreter is not None else ()),
                *adapter.runtime_paths(cfg),
                *launch_spec.runtime_paths,
                *shims.runtime_paths,
            ),
        )

        spawn_env = {str(k): str(v) for k, v in launch_spec.env.items()}
        shim_bin_str = str(shims.bin)
        cur_path = spawn_env.get('PATH', '/usr/bin:/bin')
        if shim_bin_str not in cur_path.split(os.pathsep):
            spawn_env['PATH'] = f'{shim_bin_str}{os.pathsep}{cur_path}' if cur_path else shim_bin_str
        for k, v in (options.extra_env or {}).items():
            spawn_env[str(k)] = str(v)

        spec: SandboxSpec | None
        if options.mode == 'trusted_local':
            spec = None
            spawn_env.setdefault('DEMIFLOW_CONTROL_ENDPOINT', str(bridge.path))
        else:
            for bad_key in _FORBIDDEN_SANDBOX_ENV_KEYS:
                spawn_env.pop(bad_key, None)
            if options.role == 'developer':
                priv_res = Path(launch_spec.private_home).resolve(strict=False)
                state_res = (
                    Path(options.host_state_root).resolve(strict=False) if options.host_state_root is not None else None
                )
                spec = build_development_sandbox_spec(
                    project_root,
                    writes=options.writes,
                    protected=options.protected,
                    read_roots=options.read_roots,
                    extra_read_paths=(*options.extra_read_paths, *shims.read_paths),
                    runtime_paths=rt_paths,
                    # Never deny the agent's own HOME, nor a denied ancestor of it other than the host state root.
                    denied_paths=tuple(
                        p for p in effective_denied
                        if Path(p).resolve(strict=False) != priv_res
                        and not (
                            priv_res.is_relative_to(Path(p).resolve(strict=False))
                            and (state_res is None or Path(p).resolve(strict=False) != state_res)
                        )
                    ),
                    private_home=launch_spec.private_home,
                    host_state_root=options.host_state_root,
                    kind=options.project_kind,
                    phase=options.project_phase,
                    readonly=False,
                    direct_network=bool(options.direct_network),
                    active_credential_path=active_cred,
                    extra_protected=options.extra_protected,
                    seconds=options.sandbox_seconds,
                    rss_bytes=options.rss_bytes,
                    processes=options.processes,
                    file_bytes=options.file_bytes,
                    private_bytes=options.private_bytes,
                )
            else:
                readonly_denied = (*default_private_read_paths(), *effective_denied)
                readonly_reads = (
                    *authorized_read_roots(
                        project_root,
                        read_roots=options.read_roots,
                        denied_paths=readonly_denied,
                        private_home=launch_spec.private_home,
                    ),
                    *(str(p) for p in shims.read_paths),
                )
                review_seconds = min(
                    86400.0,
                    max(30.0, float(options.turn_timeout_seconds or 120.0) + 15.0),
                )
                spec = build_review_sandbox_spec(
                    private_home=launch_spec.private_home,
                    project_root=project_root,
                    seconds=review_seconds,
                    extra_runtime_paths=rt_paths,
                    extra_read_paths=(*readonly_reads, *options.extra_read_paths),
                    denied_paths=readonly_denied,
                    direct_network=bool(options.direct_network),
                    host_state_root=options.host_state_root,
                    extra_protected=options.extra_protected,
                    rss_bytes=options.rss_bytes,
                    processes=options.processes,
                    file_bytes=options.file_bytes,
                    private_bytes=options.private_bytes,
                )

        starting = True  # a SubreaperSupervisor() that raises may already have started the subreaper
        supervisor = SubreaperSupervisor(lease_fd=lease_fd)
        process = supervisor.spawn(
            launch_spec.command,
            env=spawn_env,
            cwd=launch_spec.cwd,
            mode=options.mode,
            sandbox_spec=spec,
            control_socket=bridge.path if options.mode == 'restricted' else None,
            model_socket=(
                model_channel.socket_path
                if (options.mode == 'restricted' and model_channel is not None)
                else None
            ),
        )

        return _ManagedAgentSession(
            options,
            agent_name=agent_name,
            adapter=adapter,
            config=cfg,
            launch_cfg=launch_cfg,
            proxy_environment=client_proxies,
            launch_spec=launch_spec,
            sandbox_spec=spec,
            fingerprint=fingerprint,
            project_root=project_root,
            agent_home=Path(launch_spec.private_home),
            host_ctrl_dir=host_ctrl_dir,
            input_scratch=input_scratch,
            temp_root=temp_root,
            effective_denied=effective_denied,
            runtime_paths=rt_paths,
            allowed_read_roots=allowed_read_roots,
            shims=shims,
            bridge=bridge,
            model_channel=model_channel,
            supervisor=supervisor,
            process=process,
            default_callbacks=callbacks,
        )
    except BaseException as error:
        cleanup: CleanupStatus = 'unconfirmed' if starting else 'complete'
        if supervisor is not None:
            try:
                cleanup = supervisor.shutdown(grace_seconds=0.05, reap_timeout=2.0)
            except Exception:
                cleanup = 'unconfirmed'
        if process is not None:
            process.close_streams()
        if bridge is not None:
            try:
                bridge.close()
            except Exception:
                pass
        if model_channel is not None:
            try:
                model_channel.close()
            except Exception:
                pass
        if shims is not None:
            try:
                shims.close()
            except Exception:
                pass
        if temp_root is not None and cleanup == 'complete':
            shutil.rmtree(temp_root, ignore_errors=True)
        error.cleanup = cleanup  # lets a caller release what it holds only on confirmed cleanup
        raise
