"""Web conversation thin shell over `demiflow.forge.development` and `WarmPool`.

Workbench holds session lists, event display cache, human follow-up queues,
global model settings, and standby warm-pool scheduling (`prewarm`), while all
Coding Agent session execution, static checks, independent review, and rework
delegate to `demiflow.forge.development` (backed by `forge.runtime.session`).
"""
from __future__ import annotations

from dataclasses import replace
from functools import partial
import fcntl
import json
import os
from pathlib import Path
import secrets
import shutil
import tempfile
import threading
import time
from typing import Any

from demiflow.forge.development import (
    build_session_reviewer,
    compact_author_session,
    feedback_current,
    review_requested as needs_review,
    run_development_turn,
)
from demiflow.forge.development.state import claim_writer, start_writer, writer_key
from demiflow.forge.process import process_identity
from demiflow.forge.runtime import session as _session_mod
from demiflow.forge.runtime.env import python_runtime_dirs, validate_python_executable
from demiflow.forge.runtime.sandbox import (
    build_development_sandbox_spec,
    default_runtime_paths,
    development_read_scope,
)
from demiflow.forge.runtime.session import ManagedSession, SessionOptions
from demiflow.forge.runtime.session.contracts import AgentEvent
from demiflow.forge.schema import ForgeError
from demiflow.resources.process_observation import descendants, unit_stopped
from demiflow.workbench.conversations.common import (
    digest,
    directory_bytes,
    identifier,
    plain_path,
    private_directory_bytes,
    read_file,
    reject,
    root_identity,
    strict_json,
    wire,
)
from demiflow.workbench.conversations.existing_http import ExistingHTTP, FORMAT as EXISTING_HTTP_FORMAT
from demiflow.workbench.conversations.policy import Deployment, POLICY_BYTES, proxy_environment, turn_deadline
from demiflow.workbench.conversations.store import StorageUnavailable, Store, finished
from demiflow.workbench.conversations.warm_pool import (
    WARM_SANDBOX_SECONDS,
    WarmEntry,
    WarmPool,
    compute_session_fingerprint,
)


class _DeliveryReviewRequest:
    """Turn-scoped idempotent review request handler passed via `SessionOptions.bridge_handlers`."""

    def __init__(self, store: Store, turn_id: str, notify_fn):
        self.store = store
        self.turn_id = turn_id
        self.notify_fn = notify_fn
        self.selection: dict[str, Any] | None = None

    def request(self, arguments: dict[str, Any]) -> dict[str, Any]:
        if type(arguments) is not dict or arguments.keys() - {'entry', 'params'}:
            reject('评审只接受入口和参数文件。', 'invalid_request')
        if 'entry' in arguments:
            entry = arguments['entry']
            if not isinstance(entry, str) or ':' not in entry:
                reject('评审入口需要文件及函数名。', 'invalid_request')
            name, symbol = entry.rsplit(':', 1)
            if not symbol.isidentifier() or not plain_path(name).endswith('.py'):
                reject('无效的评审入口。', 'invalid_request')
        if 'params' in arguments:
            if 'entry' not in arguments:
                reject('评审参数需要指定入口。', 'invalid_request')
            plain_path(arguments['params'])
        if self.selection is None:
            self.store.event(self.turn_id, 'review.requested', {'request_id': self.turn_id, 'selection': arguments})
            self.selection = dict(arguments)
            self.notify_fn()
        elif self.selection != arguments:
            reject('本轮已经提交了不同范围的评审。', 'conflict')
        return {
            'request_id': self.turn_id,
            'status': 'queued',
            'detail': '评审将在本轮开发进程结束后开始，结果保存在当前会话。',
        }


def _effective_project_python(project: dict[str, Any]) -> str | None:
    configured = project.get('python')
    return configured.strip() if isinstance(configured, str) and configured.strip() else None


def _automatic_approval(project: dict[str, Any], request: dict[str, Any], *, assurance: str) -> bool:
    if not request.get('allow_once'):
        return False
    if project.get('kind') != 'pipeline' or assurance != 'enforced':
        return False
    method = str(request.get('method') or '')
    if method.endswith('requestUserInput') or method == 'item/permissions/requestApproval':
        return False
    if method in {'item/fileChange/requestApproval', 'item/commandExecution/requestApproval', 'session/request_permission'}:
        return True
    return False


def _validate_input_answer(request: dict[str, Any], answer: Any) -> None:
    params = request.get('params') if isinstance(request.get('params'), dict) else {}
    questions = params.get('questions') if isinstance(params.get('questions'), list) else request.get('questions')
    method = str(request.get('method') or '')
    if isinstance(questions, list) or method.endswith('requestUserInput'):
        q_ids = {q['id'] for q in (questions or ()) if isinstance(q, dict) and isinstance(q.get('id'), str)}
        if type(answer) is not dict or not answer or (q_ids and set(answer) != q_ids):
            reject('Please provide answers for every requested question', 'invalid_request')
        if any(not isinstance(v, str) for v in answer.values()):
            reject('Question answers must be strings', 'invalid_request')
        return
    if answer not in {'allow_once', 'deny'}:
        reject('Approval decision must be allow_once or deny', 'invalid_request')
    if answer == 'allow_once' and request.get('allow_once') is False:
        reject('Permission escalation is not permitted in this deployment', 'invalid_request')


class _TurnWorkerProcess:
    """Thread-backed process status adapter for `Service.workers` observability."""

    def __init__(self, controller: _ActiveTurnController):
        self._controller = controller

    @property
    def pid(self) -> int:
        return self._controller.supervisor_pid or os.getpid()

    def poll(self) -> int | None:
        return None if not self._controller.finished.is_set() else 0


class _ActiveTurnController:
    """In-memory handle coordinating cancel, steer, and interactive input for one running turn."""

    def __init__(self, turn_row: dict[str, Any], workspace: str, session_id: str, root_path: str):
        self.turn_row = dict(turn_row)
        self.tid = turn_row['id']
        self.epoch = turn_row['epoch']
        self.workspace = workspace
        self.session_id = session_id
        self.root_path = root_path
        self.lock = threading.Lock()
        self.session: ManagedSession | None = None
        self.supervisor_pid: int | None = None
        self.cancelled = False
        self.cancel_reason: str | None = None
        self.finished = threading.Event()
        self.input_wakeup = threading.Event()
        self.outstanding_requests: dict[str, dict[str, Any]] = {}
        self.thread: threading.Thread | None = None
        self.proc_view = _TurnWorkerProcess(self)

    def bind_session(self, handle: ManagedSession) -> int:
        with self.lock:
            self.session = handle
            pid = None
            for attr in ('supervisor_pid', 'pid'):
                v = getattr(handle, attr, None)
                if isinstance(v, int) and v > 0:
                    pid = v
                    break
            if pid is None:
                for p_attr in ('process', '_process', '_supervisor'):
                    proc = getattr(handle, p_attr, None)
                    v = getattr(proc, 'pid', None)
                    if isinstance(v, int) and v > 0:
                        pid = v
                        break
            self.supervisor_pid = pid or os.getpid()
            already_cancelled = self.cancelled
        if already_cancelled:
            try:
                handle.cancel()
            except Exception:
                pass
        return self.supervisor_pid

    def request_cancel(self, reason: str = 'stop_requested') -> None:
        with self.lock:
            self.cancelled = True
            self.cancel_reason = self.cancel_reason or reason
            handle = self.session
        self.input_wakeup.set()
        if handle is not None:
            try:
                handle.cancel()
            except Exception:
                pass


class Service:
    remote = False

    def __init__(self, config_path, *, input_denied_paths=()):
        self.settings = None
        self.workflow_registry = None
        self.deployment = Deployment.load(config_path)
        self.input_denied_paths = tuple(dict.fromkeys(str(Path(p).absolute()) for p in (
            config_path,
            *input_denied_paths,
            *(cfg['native_credentials'] for cfg in self.deployment.providers.values() if cfg.get('native_credentials')),
        )))
        self.root = self.deployment.state
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        if self.root.is_symlink() or self.root.stat().st_mode & 0o077:
            reject('Development state must be private physical directory')
        self.owner = os.open(self.root / 'service.lock', os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        try:
            fcntl.flock(self.owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            os.close(self.owner)
            reject('Development state already belongs to a service', 'busy')
        try:
            self._initialize_state()
        except BaseException:
            os.close(self.owner)
            raise

    def _initialize_state(self):
        if self.root.stat().st_dev != Path(self.deployment.value['host_budget']['device_path']).stat().st_dev:
            reject('Development state is outside the declared disk device partition')
        self.store = Store(self.root, self.deployment.limits, initialize=True)
        self.lock = threading.RLock()
        self.workers: dict[str, tuple[Any, int]] = {}
        self._controllers: dict[str, _ActiveTurnController] = {}
        self.closed = False
        self.wakeup = threading.Condition()
        self.worker_targets: dict[str, tuple[str, str, str, str]] = {}
        self.warm_pool = WarmPool(on_cleanup_reserved=self._cleanup_reserved_dir, on_closed=self.store.settle_parked)
        self.warm_workers = self.warm_pool.entries
        self._policy_meta_cache: dict[str, dict[str, Any]] = {}
        self.queue_readers: set[str] = set()
        self.queue_shutdown = threading.Event()
        with self.store.connect(write=True) as db:
            db.execute("UPDATE followups SET error='服务已重启，排队已暂停。' WHERE error=''")
        self.coding_catalog = None
        self._coding_reference_cache: dict[str, Any] | None = None
        self.policy_hash, self.config_path = self.seal_policy(self.deployment)
        with self.store.connect() as db:
            completed = db.execute("SELECT id FROM turns WHERE cleanup='complete' AND json_extract(process,'$.forge_writer') IS NOT NULL")
            for row in completed:
                self.store.retire_writer(row[0])
        for t in self.store.unresolved():
            self.store.interrupt_unresolved(t['id'])
        self.store.settle_parked(None, 'unknown')  # the previous host's warm pool is gone

    def _cleanup_reserved_dir(self, reserved_sid: str) -> None:
        try:
            with self.store.connect() as db:
                exists = db.execute('SELECT 1 FROM sessions WHERE id=?', (reserved_sid,)).fetchone()
            if not exists:
                shutil.rmtree(self.root / reserved_sid, ignore_errors=True)
        except Exception:
            pass

    def seal_policy(self, deployment):
        """Persist the exact bounded non-secret policy before creating a session."""
        from demiflow.forge.io import fsync_directory
        value = json.loads(wire(deployment.value))
        for p in value['projects'].values():
            p.pop('identity', None)
        revision = digest(value)
        path = self.root / (revision + '.json')
        raw = wire(value, POLICY_BYTES)
        if not path.exists():
            total = count = policies = 0
            with os.scandir(self.root) as entries:
                for entry in entries:
                    count += 1
                    if count > self.deployment.limits.sessions + 128:
                        reject('Development policy inventory exceeds budget', 'resource_limit')
                    if entry.name.endswith('.json') and entry.name != 'global-development-settings.json':
                        policies += 1
                        info = entry.stat(follow_symlinks=False)
                        total += max(info.st_size, info.st_blocks * 512)
            if policies >= 32 or total + len(raw) > 2 * 1024**2:
                reject('Development policy history is full; explicit maintenance required', 'resource_limit')
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
            with os.fdopen(fd, 'wb') as stream:
                stream.write(raw)
                stream.flush()
                os.fsync(stream.fileno())
            fsync_directory(self.root)
        return revision, path

    def binding(self, workspace, root, *, seal=False):
        if self.settings is not None:
            return self.settings.binding(workspace, root, seal=seal)
        return self.deployment, self.policy_hash, self.config_path

    def current_hash(self, workspace, root):
        return self.binding(workspace, root)[1]

    def session_policy(self, session):
        value = strict_json(read_file(self.root / (session['policy_hash'] + '.json'), POLICY_BYTES))
        if digest(value) != session['policy_hash']:
            reject('Conversation policy snapshot changed', 'conflict')
        return Deployment(value)

    def project(self, workspace, root):
        return self.binding(workspace, root)[0].project(workspace, root)

    def _automatic_grant(self, workspace, root):
        """True when global settings bind the project with the automatic grant (no explicit one)."""
        return self.settings is not None and self.deployment.explicit_project(workspace, root_identity(root)) is None

    def _feedback_scope(self, workspace, root):
        deployment, _, config_path = self.binding(workspace, root)
        project = deployment.project(workspace, root)
        denied = deployment.private_paths(config_path, *self.input_denied_paths)
        allowed = development_read_scope(root, read_roots=project.get('read_roots'), denied_paths=denied)
        return allowed, tuple(denied)

    def capabilities(self, workspace, root):
        deployment, _, _ = self.binding(workspace, root)
        caps = deployment.capabilities(workspace, root)
        return dict(
            caps,
            message_queue=True,
            message_steering=True,
            service_configured=True,
            project_authorized=caps['enabled'],
        )

    def create(self, workspace, root, request_id, provider_id):
        self.project(workspace, root)
        identifier(provider_id)
        deployment, revision, _ = self.binding(workspace, root, seal=True)
        if provider_id not in deployment.providers:
            reject('Provider is not configured')
        return self.store.create(workspace, root_identity(root), provider_id, request_id, revision)

    def conversation(self, workspace, root):
        self.project(workspace, root)
        session = self.store.primary(workspace, root_identity(root), self.current_hash(workspace, root))
        return dict(session=self.show(workspace, session['id']) if session else None)

    def create_project(self, workspace, root, request_id, provider_id, new_conversation=False, session_kind='development'):
        if type(new_conversation) is not bool:
            reject('new_conversation must be a boolean', 'invalid_request')
        if session_kind != 'development':
            reject('Invalid project conversation kind', 'invalid_request')
        self.project(workspace, root)
        identifier(provider_id)
        deployment, revision, _ = self.binding(workspace, root, seal=True)
        if provider_id not in deployment.providers:
            reject('Provider is not configured')
        identity = root_identity(root)
        root_path = identity['path']
        reserved_warm = self.warm_pool.adopt_reserved(
            workspace=workspace,
            root_path=root_path,
            provider=provider_id,
            policy_hash=revision,
            operation='message',
        )
        reserved_sid = reserved_warm.session_id if reserved_warm is not None else None
        args = (workspace, identity, provider_id, request_id, revision)
        if new_conversation:
            session = self.store.create_conversation(*args, session_kind='development', session_id=reserved_sid)
        else:
            session = self.store.ensure_project(*args, session_id=reserved_sid)
        if reserved_warm is not None and session['id'] == reserved_sid:
            reserved_warm.reserved = False
        return dict(session, writable=True)

    def _ensure_coding_reference(self) -> dict[str, Any]:
        with self.lock:
            if self._coding_reference_cache is None:
                from demiflow.forge.runtime.context import REFERENCE_BYTES, build_reference
                ref = build_reference()
                wire(ref, REFERENCE_BYTES)
                self._coding_reference_cache = ref
            return self._coding_reference_cache

    def _build_session_options(
        self,
        *,
        deployment: Deployment,
        policy_path: Path,
        project: dict[str, Any],
        provider_name: str,
        session_id: str,
        saved_provider_session: str | None = None,
        readonly: bool = False,
        bridge_handlers: dict[str, Any] | None = None,
        turn_created: float | None = None,
        standby: bool = False,
    ) -> tuple[SessionOptions, float, tuple[Path, ...]]:
        root = Path(project['root']).absolute()
        session_home = self.root / session_id
        session_home.mkdir(mode=0o700, exist_ok=True)
        provider_home = (session_home / 'provider') if deployment.mode == 'restricted' else session_home
        provider_home.mkdir(mode=0o700, exist_ok=True)

        config = dict(deployment.providers[provider_name])
        config['_session_home'] = str(provider_home)
        config['_project_scope'] = dict(project, readonly=readonly)
        proj_py = None if readonly else _effective_project_python(project)
        read_roots = tuple(Path(p) for p in (project.get('read_roots') or ()))
        host_private = tuple(dict.fromkeys((
            policy_path,
            *(Path(p) for p in self.input_denied_paths),
        )))
        source_denied = deployment.private_paths(*host_private)

        direct_network = bool(
            deployment.mode == 'restricted'
            and (deployment.direct_model or (not readonly and bool(project.get('dev_network', False))))
        )
        active_cred = None
        if direct_network and deployment.direct_model and config.get('native_credentials'):
            cred_path = Path(config['native_credentials']).resolve()
            if cred_path.is_file():
                active_cred = cred_path

        sandbox_spec = None
        sandbox_deadline = 0.0
        if deployment.mode == 'restricted':
            limits = deployment.limits
            if not readonly:
                # A writable session's sandbox outlives one turn so the warm pool
                # can reuse it: at least WARM_SANDBOX_SECONDS, never below one turn.
                spec_seconds = (
                    0 if limits.turn_seconds == 0
                    else min(86400, max(limits.turn_seconds, int(WARM_SANDBOX_SECONDS)))
                )
            else:
                created = turn_created if turn_created is not None else time.time()
                dur = max(0.1, created + (limits.turn_seconds or 3600) - time.time())
                spec_seconds = min(86400, max(0.1, dur))

            rt_fn = getattr(_session_mod, 'session_agent_runtime_paths', None)
            registered_agents = tuple(getattr(_session_mod, 'list_session_agents', lambda: ())())
            adapter_rt = (
                tuple(rt_fn(provider_name, config))
                if (callable(rt_fn) and provider_name in registered_agents)
                else ()
            )
            rt_paths = default_runtime_paths(
                executable=config['executable'],
                extra_paths=(
                    *(python_runtime_dirs(validate_python_executable(proj_py)) if proj_py else ()),
                    *adapter_rt,
                    *((config['node'],) if config.get('node') else ()),
                ),
            )
            from demiflow.forge.runtime.context import authoritative_source_paths
            auth_sources = [] if readonly else [p for p in authoritative_source_paths(project) if Path(p).is_file()]
            extra_protected = [Path(p) for p in auth_sources if Path(p).name in {'AGENTS.md', 'PIPELINE_SPEC.md'}]
            denied_for_spec = [
                p for p in source_denied
                if active_cred is None or Path(p).resolve(strict=False) != active_cred
            ]
            sandbox_spec = build_development_sandbox_spec(
                root,
                writes=project['writes'],
                protected=project.get('protected', ()),
                read_roots=project.get('read_roots') or (),
                extra_read_paths=auth_sources,
                runtime_paths=rt_paths,
                denied_paths=denied_for_spec,
                private_home=provider_home,
                host_state_root=self.root if provider_home.is_relative_to(self.root) else None,
                kind=project.get('kind', 'pipeline'),
                phase=project.get('phase', 'implementation'),
                readonly=readonly,
                direct_network=direct_network,
                active_credential_path=active_cred,
                extra_protected=extra_protected,
                seconds=spec_seconds,
                rss_bytes=limits.rss_bytes,
                processes=limits.processes,
                file_bytes=min(64 * 1024**2, limits.provider_bytes),
                private_bytes=min(limits.provider_bytes, limits.private_total_bytes),
            )
            sandbox_deadline = (time.time() + spec_seconds) if spec_seconds > 0 else 0.0

        extra_env: dict[str, str] = {}
        if config.get('credential_env') and config['credential_env'] in os.environ and (
            deployment.mode == 'trusted_local' or direct_network
        ):
            extra_env[config['credential_env']] = os.environ[config['credential_env']]
        extra_env.update(proxy_environment(config))

        turn_timeout = float(deployment.limits.turn_seconds) if deployment.limits.turn_seconds > 0 else 86400.0
        options = SessionOptions(
            project_root=root,
            role='readonly' if readonly else 'developer',
            mode=deployment.mode,  # type: ignore[arg-type]
            agent=provider_name,
            agent_config=config,
            providers_config={k: dict(v) for k, v in deployment.providers.items()},
            project_python=Path(proj_py) if proj_py else None,
            read_roots=read_roots,
            denied_paths=source_denied,
            extra_env=extra_env,
            resume_session_id=saved_provider_session or None,
            author_sandbox_spec=sandbox_spec,
            model_channel_config=(
                config if (deployment.mode == 'restricted' and not direct_network) else None
            ),
            bridge_handlers=dict(bridge_handlers or {}),
            turn_timeout_seconds=turn_timeout,
            direct_network=direct_network,
        )
        return options, sandbox_deadline, source_denied

    def prewarm(self, workspace, root, *, session_id=None, provider_id=None, session_kind='development'):
        """Best-effort standby pre-warming via `WarmPool` so Turn 1 skips cold Agent startup."""
        if session_kind == 'notebook':
            return dict(status='unavailable')
        if session_kind != 'development':
            reject('Invalid project conversation kind', 'invalid_request')
        project = self.project(workspace, root)
        deployment, revision, policy_path = self.binding(workspace, root, seal=True)
        caps = self.capabilities(workspace, root)
        available_providers = [p['id'] for p in caps['providers'] if p['available']]
        if not caps['start'] or not available_providers:
            return dict(status='unavailable')

        identity = root_identity(root)
        root_path = identity['path']
        reserved = session_id is None
        saved_provider_session = None
        if not reserved:
            identifier(session_id)
            session = self.store.show(workspace, session_id)
            if (session.get('session_kind') != 'development'
                    or not self.store.writable(workspace, session_id, identity, revision, deployment.providers)):
                return dict(status='skipped')
            target_provider = session['provider'] if session['provider'] in available_providers else available_providers[0]
            target_sid = session_id
            saved_provider_session = self.store.session(session_id).get('provider_session') or None
        else:
            if provider_id is not None:
                identifier(provider_id)
            target_provider = provider_id if provider_id in available_providers else available_providers[0]
            target_sid = 'd' + secrets.token_hex(16)

        with self.lock:
            if self.closed:
                return dict(status='stopping')
            self._reap()
            target_path = Path(root_path)
            for tid, (_, _, _, active_root_json) in self.worker_targets.items():
                if tid in self.workers:
                    active_root = Path(json.loads(active_root_json)['path'])
                    if target_path == active_root or target_path in active_root.parents or active_root in target_path.parents:
                        return dict(status='busy')

            probe_sid = target_sid if not reserved else '__standby__'
            options_probe, sandbox_deadline, prewarm_denied = self._build_session_options(
                deployment=deployment,
                policy_path=policy_path,
                project=project,
                provider_name=target_provider,
                session_id=probe_sid,
                saved_provider_session=saved_provider_session,
                standby=True,
            )
            if reserved:
                shutil.rmtree(self.root / '__standby__', ignore_errors=True)
            coding_ref = self._ensure_coding_reference() if project['kind'] == 'pipeline' else None
            prewarm_instructions = ''
            if not saved_provider_session:
                # A new native session is opened with the project context of
                # this moment; it is part of the standby's compatibility.
                from demiflow.forge.runtime.context import assemble
                try:
                    _, prewarm_instructions = assemble(
                        project,
                        '',
                        deployment.limits,
                        execution_mode=deployment.mode,
                        input_access=(project['kind'] == 'pipeline'),
                        coding=coding_ref,
                        allowed_roots=(
                            development_read_scope(project['root'], read_roots=project.get('read_roots'), denied_paths=prewarm_denied)
                            if project['kind'] == 'pipeline' else None
                        ),
                        denied_paths=prewarm_denied,
                        delivery_review=(len(deployment.providers) > 1 or bool(deployment.providers)),
                        previous_review=(self.store.recent_review(target_sid) if (not reserved and project['kind'] == 'pipeline') else None),
                    )
                except (OSError, ValueError):
                    return dict(status='skipped')
            if prewarm_instructions:
                options_probe.agent_config['_developer_instructions'] = prewarm_instructions
            probe_fp = compute_session_fingerprint(options_probe, policy_hash=revision)
            min_rem = deployment.limits.turn_seconds + 60
            existing = self.warm_pool.find_matching_standby(
                session_id=None if reserved else target_sid,
                reserved=reserved,
                workspace=workspace,
                root_path=root_path,
                provider=target_provider,
                policy_hash=revision,
                fingerprint=probe_fp,
                operation='message',
                min_remaining=min_rem,
            )
            if existing is not None:
                return dict(
                    status='ready' if existing.idle else 'warming',
                    **({'standby': True} if reserved else {'session_id': target_sid}),
                )

            try:
                self.deployment.validate_runtime(admit=True)
                if (self.root / 'storage-pressure').exists():
                    return dict(status='skipped')
                fs = os.statvfs(self.root)
                if fs.f_bavail * fs.f_frsize < self.deployment.limits.provider_bytes + self.deployment.limits.output_bytes:
                    return dict(status='skipped')
                exe_map = {k: v.get('executable') for k, v in deployment.providers.items()}
                homes = private_directory_bytes(
                    self.root,
                    entries=self.deployment.limits.sessions + 64,
                    provider_executables=exe_map,
                )
                used = sum(homes.values())
                allowance = self.deployment.limits.provider_bytes
                reserved_bytes = sum(max(0, allowance - homes.get(t['session'], 0)) for t in self.store.unresolved())
                if used + reserved_bytes + max(0, allowance - homes.get( '' if reserved else target_sid, 0)) > self.deployment.limits.private_total_bytes:
                    return dict(status='skipped')
            except Exception:
                return dict(status='skipped')

            options, sandbox_deadline, _ = self._build_session_options(
                deployment=deployment,
                policy_path=policy_path,
                project=project,
                provider_name=target_provider,
                session_id=target_sid,
                saved_provider_session=saved_provider_session,
                standby=True,
            )
            if prewarm_instructions:
                options.agent_config['_developer_instructions'] = prewarm_instructions
            self.warm_pool.start_prewarm(
                session_id=target_sid,
                workspace=workspace,
                root_path=root_path,
                provider=target_provider,
                policy_hash=revision,
                options=options,
                reserved=reserved,
                operation='message',
                sandbox_deadline=sandbox_deadline,
                on_ready=self.notify,
            )
            return dict(status='warming', standby=True, session_id=None if reserved else target_sid)

    def sessions(self, workspace, root, offset=0, limit=20):
        self.project(workspace, root)
        return self.store.list(
            workspace, offset, limit,
            identity=root_identity(root),
            policy_hash=self.current_hash(workspace, root),
            providers=self.binding(workspace, root)[0].providers,
        )

    def start_project(self, workspace, root, session_id, submission_id, expected_revision, text,
                      operation='message', auto_review=False, rework_depth=0, purpose='message', forge_options=None):
        self._require_writable(workspace, root, session_id)
        if operation != 'message':
            reject('Unsupported conversation operation', 'invalid_request')
        return self.start(
            workspace, root, session_id, submission_id, expected_revision, text,
            operation=operation, auto_review=auto_review, rework_depth=rework_depth,
            purpose=purpose, forge_options=forge_options,
        )

    def steer(self, workspace, root, session_id, turn_id, submission_id, text, from_queue=False):
        with self.lock:
            self._require_writable(workspace, root, session_id)
            if self.closed or not self.capabilities(workspace, root)['start']:
                reject('当前开发服务无法发送消息。', 'busy')
            self.store.steer(workspace, session_id, turn_id, submission_id, text, from_queue=from_queue)
            ctrl = self._controllers.get(turn_id)
        if ctrl is not None:
            self._deliver_pending_steers(ctrl)
        return {'accepted': True}

    def _deliver_pending_steers(self, ctrl: _ActiveTurnController) -> None:
        with ctrl.lock:
            handle = ctrl.session
        if handle is None or ctrl.cancelled:
            return
        while not ctrl.cancelled:
            claimed = self.store.claim_steer(ctrl.tid, ctrl.epoch)
            if not claimed:
                break
            sub_id, steer_text = claimed
            try:
                accepted = bool(handle.steer(steer_text))
            except Exception:
                accepted = False
            self.store.finish_steer(ctrl.tid, sub_id, 'accepted' if accepted else 'missed')
            self.notify()

    def enqueue(self, workspace, root, session_id, turn_id, submission_id, text, auto_review=False, purpose='message'):
        with self.lock:
            self._require_writable(workspace, root, session_id)
            if self.closed or not self.capabilities(workspace, root)['start']:
                reject('当前开发服务无法发送消息。', 'busy')
            self.store.enqueue(
                workspace, session_id, turn_id, submission_id, text,
                forge_options=dict(auto_review=bool(auto_review), purpose=purpose, origin='user'),
            )
            self._watch_queue(workspace, root, session_id)
            return {'accepted': True}

    def change_queue(self, workspace, root, session_id, submission_id, action):
        with self.lock:
            self._require_writable(workspace, root, session_id)
            self.store.change_queue(workspace, session_id, submission_id, action)
            if action == 'resume':
                self._watch_queue(workspace, root, session_id)
            return {'accepted': True}

    def _watch_queue(self, workspace, root, sid):
        if self.closed or sid in self.queue_readers:
            return
        self.queue_readers.add(sid)

        def drain():
            while not self.queue_shutdown.is_set():
                with self.lock:
                    try:
                        if self.closed:
                            break
                        self._reap()
                        session = self.store.show(workspace, sid)
                        queue = session['queued_messages']
                        if not queue or queue[0]['error']:
                            self.queue_readers.discard(sid)
                            return
                        if finished(session['turn']):
                            head = queue[0]
                            options = json.loads(head.get('forge_options') or '{}')
                            self.start_project(
                                workspace, root, sid, head['submission'], session['revision'], head['text'],
                                forge_options=options, auto_review=bool(options.get('auto_review')),
                                rework_depth=int(options.get('round', 0)),
                            )
                    except (OSError, ValueError) as exc:
                        self.queue_readers.discard(sid)
                        self.store.hold_queue(sid, str(exc))
                        return
                self.queue_shutdown.wait(.35)
            with self.lock:
                self.queue_readers.discard(sid)

        threading.Thread(target=drain, daemon=True, name='development-followups').start()

    def _require_writable(self, workspace, root, session_id):
        self.project(workspace, root)
        if not self.store.writable(
            workspace, session_id, root_identity(root), self.current_hash(workspace, root),
            self.binding(workspace, root)[0].providers, pin=True,
        ):
            reject('This is a read-only earlier conversation or its grant changed', 'conflict')

    def compact(self, workspace, root, session_id, submission_id, expected_revision):
        self._require_writable(workspace, root, session_id)
        session = self.store.session(session_id)
        if not session['provider_session'] or not self.store.has_dispatched(session_id):
            reject('No provider conversation is available to compact', 'conflict')
        return self.start(workspace, root, session_id, submission_id, expected_revision, '压缩上下文', operation='compact')

    def _maybe_drain_queue(self, workspace, root_path, sid):
        if self.closed or not workspace or not root_path or not sid:
            return
        try:
            session = self.store.show(workspace, sid)
            queue = session.get('queued_messages') or []
            if queue and not queue[0].get('error'):
                self._watch_queue(workspace, root_path, sid)
        except (OSError, ValueError):
            pass

    def start(self, workspace, root, session_id, submission_id, expected_revision, text, *,
              operation='message', auto_review=False, rework_depth=0, purpose='message', forge_options=None):
        if operation not in {'message', 'compact'}:
            reject('Unsupported conversation operation', 'invalid_request')
        self.project(workspace, root)
        deployment, current_hash, _ = self.binding(workspace, root, seal=True)
        caps = self.capabilities(workspace, root)
        session = self.store.show(workspace, session_id)
        available_providers = [p['id'] for p in caps['providers'] if p['available']]
        if not caps['start'] or not available_providers:
            reject('Development provider is unavailable in this deployment')
        options = (
            forge_options if forge_options is not None else
            dict(origin='user', purpose=purpose, auto_review=bool(auto_review), round=int(rework_depth))
        )
        if options.get('origin') == 'forge':
            fb_allowed, fb_denied = self._feedback_scope(workspace, root)
            if (
                session['provider'] not in available_providers
                or options.get('policy_hash') != current_hash
                or not feedback_current(
                    root, options,
                    dict(provider=session['provider'], session=self.store.session(session_id)['provider_session']),
                    allowed_roots=fb_allowed, denied_paths=fb_denied,
                )
            ):
                reject('原作者配置或候选已变化，自动修正已停止，请重新检查。', 'conflict')
        target_provider = session['provider'] if session['provider'] in available_providers else available_providers[0]
        with self.lock:
            if self.closed:
                reject('Development service is stopping', 'busy')
            self._reap()
            self.deployment.validate_runtime(admit=True)
            if (self.root / 'storage-pressure').exists():
                reject('Development storage reserve was consumed; explicit maintenance is required', 'busy')
            fs = os.statvfs(self.root)
            if fs.f_bavail * fs.f_frsize < self.deployment.limits.provider_bytes + self.deployment.limits.output_bytes:
                reject('Insufficient free space for the development turn reservation', 'resource_limit')
            existing = self.store.submission(session_id, submission_id)
            if existing is not None:
                if existing['body_hash'] != digest({'text': text, **({'operation': operation} if operation != 'message' else {})}):
                    reject('Submission key has different text', 'conflict')
                if json.loads(existing['forge_options']) != options:
                    reject('Submission key has different engineering options', 'conflict')
                return self.store.public_turn(existing)
            exe_map = {k: v.get('executable') for k, v in deployment.providers.items()}
            homes = private_directory_bytes(
                self.root,
                entries=self.deployment.limits.sessions + 64,
                provider_executables=exe_map,
            )
            used = sum(homes.values())
            allowance = self.deployment.limits.provider_bytes
            reserved_bytes = sum(max(0, allowance - homes.get(t['session'], 0)) for t in self.store.unresolved())
            if used + reserved_bytes + max(0, allowance - homes.get(session_id, 0)) > self.deployment.limits.private_total_bytes:
                reject('Retained provider homes exhaust private disk reservation', 'resource_limit')
            # Another conversation's session parked on this project still holds it;
            # close it first so admission sees its observed cleanup.
            self.warm_pool.close_conflicting(session_id, str(Path(root).absolute()))
            value, fresh = self.store.submit(
                workspace, session_id, submission_id, expected_revision, text,
                root_identity(root), current_hash,
                operation=operation, provider=target_provider, forge_options=options,
            )
            if not fresh:
                return self.store.public_turn(value)
            session_full = self.store.session(session_id)
            return self._dispatch_turn(value, session_full)

    def _unit_path(self, turn):
        return self.root / turn['session'] / (turn['id'] + '.unit')

    def _dispatch_turn(self, turn_row: dict[str, Any], session_row: dict[str, Any]):
        workspace, session_id = session_row['workspace'], session_row['id']
        policy = self.session_policy(session_row)
        policy_path = self.root / (session_row['policy_hash'] + '.json')
        tid = turn_row['id']
        lease = self._unit_path(turn_row)
        fd = None
        try:
            root_path = json.loads(session_row['root'])['path']
            project = policy.project(workspace, root_path)
            coding = None
            if turn_row.get('operation') == 'message' and project['kind'] == 'pipeline':
                coding = self._ensure_coding_reference()
            lease.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            fd = os.open(lease, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
            fcntl.flock(fd, fcntl.LOCK_SH)
            info = os.fstat(fd)
            os.fsync(fd)
            from demiflow.forge.io import fsync_directory
            fsync_directory(lease.parent)
            fsync_directory(self.root)
            unit_ident = dict(device=info.st_dev, inode=info.st_ino)
            ownership = dict(unit_path=str(lease), unit_identity=unit_ident, nonce=turn_row['epoch'])
            inherited = None
            if turn_row.get('operation') == 'message':
                # The conversation's parked session keeps its writer for the turns it
                # serves; the writer is retired once all of them have cleaned up.
                inherited = self.store.parked_writer(session_id)
                ownership['forge_writer'] = inherited or writer_key(str(self.root) + ':' + tid)
            self.store.update(tid, process=wire(ownership).decode())
            if ownership.get('forge_writer'):
                if inherited is None:
                    try:
                        claim_writer(root_path, str(self.root) + ':' + tid, lease, unit_ident)
                    except ForgeError as exc:
                        if exc.code != 'busy':
                            raise
                        self.store.retire_completed_writers(root_path)
                        claim_writer(root_path, str(self.root) + ':' + tid, lease, unit_ident)
                start_writer(ownership['forge_writer'])
            self.store.update(tid, launch_phase='spawning')
            self.worker_targets[tid] = (workspace, session_id, turn_row['epoch'], session_row['root'])

            ctrl = _ActiveTurnController(turn_row, workspace, session_id, root_path)
            self._controllers[tid] = ctrl
            self.workers[tid] = (ctrl.proc_view, 1)
            turn_fd = fd
            t = threading.Thread(
                target=self._run_turn_thread,
                args=(ctrl, session_row, policy, policy_path, project, unit_ident, turn_fd, coding),
                name=f'demiflow-turn-{tid[:10]}',
                daemon=True,
            )
            ctrl.thread = t
            t.start()
            fd = None
        except BaseException:
            if fd is not None:
                try:
                    os.close(fd)
                except OSError:
                    pass
            self._controllers.pop(tid, None)
            self.workers.pop(tid, None)
            self.worker_targets.pop(tid, None)
            try:
                self._finish_unstarted(self.store.turn(tid))
            except Exception:
                pass
            raise
        return self.store.public_turn(self.store.turn(tid))

    def _run_turn_thread(
        self,
        ctrl: _ActiveTurnController,
        session_row: dict[str, Any],
        policy: Deployment,
        policy_path: Path,
        project: dict[str, Any],
        unit_ident: dict[str, Any],
        lease_fd: int,
        coding: dict[str, Any] | None,
    ) -> None:
        tid = ctrl.tid
        session_id = session_row['id']
        workspace = session_row['workspace']
        limits = policy.limits
        operation = ctrl.turn_row.get('operation', 'message')
        compact = operation == 'compact'
        guided = (not compact) and project.get('kind') == 'pipeline'
        home = policy.state / session_id
        scratch = home / tid
        scratch.mkdir(mode=0o700, exist_ok=True)
        deadline = turn_deadline(ctrl.turn_row, limits)
        forge_opts = json.loads(ctrl.turn_row.get('forge_options') or '{}')
        auto_review = bool(forge_opts.get('auto_review'))
        rework_depth = int(forge_opts.get('round', forge_opts.get('rework_depth')) or 0)
        peaks = {'rss_bytes': 0, 'private_bytes': 0, 'processes': 0}
        last_sample = 0.0

        catalog = None
        catalog_observations = None
        if guided and self.workflow_registry is not None:
            from demiflow.workbench.workflows.resolver import registered_project_catalog, workflow_review_observations
            catalog = partial(registered_project_catalog, self.workflow_registry, workspace, project['root'])
            catalog_observations = partial(workflow_review_observations, catalog)

        delivery_review = _DeliveryReviewRequest(self.store, tid, self.notify) if (guided and project.get('phase') == 'implementation') else None
        bridge_handlers: dict[str, Any] = {}
        if catalog is not None:
            bridge_handlers['forge/projects'] = catalog
        if delivery_review is not None:
            bridge_handlers['forge/review'] = delivery_review.request

        pending_events: list[tuple[str, dict[str, Any], bool]] = []
        pending_bytes = 0
        last_flush = time.monotonic()

        def flush_events() -> None:
            nonlocal pending_bytes, last_flush
            if not pending_events:
                return
            batch = list(pending_events)
            pending_events.clear()
            pending_bytes = 0
            last_flush = time.monotonic()
            self.store.events_batch(tid, batch)
            self.notify()

        def emit_event(kind: str, data: dict[str, Any]) -> None:
            nonlocal pending_bytes
            if kind in {'message.delta', 'message.completed', 'output.delta'}:
                content = data.get('text', '')
                encoded_len = len(content.encode())
                if encoded_len > 32768:
                    if kind == 'message.completed':
                        pending_events.append(('message.completed', dict(data, text='', paged=True), False))
                        kind = 'output.delta'
                    for offset in range(0, len(content), 8000):
                        part = content[offset:offset + 8000]
                        pending_events.append((kind, dict(data, text=part), False))
                        pending_bytes += len(part.encode())
                    flush_events()
                    return
                if kind in {'message.delta', 'output.delta'} and pending_events:
                    prev_kind, prev_data, _ = pending_events[-1]
                    if prev_kind == kind and {k: v for k, v in prev_data.items() if k != 'text'} == {k: v for k, v in data.items() if k != 'text'}:
                        prev_text = prev_data.get('text', '')
                        if len(prev_text.encode()) + encoded_len <= 16384:
                            pending_events[-1] = (prev_kind, dict(prev_data, text=prev_text + content), False)
                            pending_bytes += encoded_len
                            if pending_bytes >= 4096 or time.monotonic() - last_flush >= 0.016:
                                flush_events()
                            return
                pending_events.append((kind, data, False))
                pending_bytes += encoded_len
                if kind == 'message.completed' or pending_bytes >= 4096 or time.monotonic() - last_flush >= 0.016:
                    flush_events()
                return
            pending_events.append((kind, data, False))
            pending_bytes += 256
            if kind != 'usage.observed' or len(pending_events) >= 16 or time.monotonic() - last_flush >= 0.016:
                flush_events()

        def check_cancel_and_budgets() -> None:
            nonlocal last_sample
            if ctrl.cancelled or time.time() > deadline:
                if time.time() > deadline and not ctrl.cancelled:
                    ctrl.request_cancel('deadline')
                raise InterruptedError(ctrl.cancel_reason or 'stop_requested')
            try:
                cur = self.store.turn(tid)
                if cur.get('stop_at'):
                    ctrl.request_cancel('stop_requested')
                    raise InterruptedError('stop_requested')
            except (StorageUnavailable, OSError):
                if self.closed:
                    ctrl.request_cancel('service_closing')
                    raise InterruptedError('service_closing')
            now = time.monotonic()
            if now - last_sample >= 0.2:
                last_sample = now
                sup_pid = ctrl.supervisor_pid
                if sup_pid and sup_pid != os.getpid() and Path(f'/proc/{sup_pid}').exists():
                    rows = descendants(sup_pid, include_owner=True)
                    rss = sum(r['rss_bytes'] for r in rows.values())
                    peaks['rss_bytes'] = max(peaks['rss_bytes'], rss)
                    peaks['processes'] = max(peaks['processes'], len(rows))
                    if rss > limits.rss_bytes or len(rows) > limits.processes:
                        reject('Development process tree exceeded sampled budget', 'resource_limit')
                exe_map = {k: v.get('executable') for k, v in policy.providers.items()}
                used = directory_bytes(home, provider_executables=exe_map)
                peaks['private_bytes'] = max(peaks['private_bytes'], used)
                if used > limits.provider_bytes:
                    reject('Provider private directory exceeded sampled budget', 'resource_limit')
            self._deliver_pending_steers(ctrl)

        warm_entry: WarmEntry | None = None
        managed_session: ManagedSession | None = None
        final_state = 'failed'
        reason: str | None = None
        completed = False
        drained = True
        assurance = 'enforced' if policy.mode == 'restricted' else 'host_permissions'
        changes: list[dict[str, Any]] = []
        protected_violations: list[str] = []
        revision_summary: dict[str, str] | None = None
        receipt: dict[str, Any] | None = None
        review_report: dict[str, Any] | None = None
        compaction_meta: dict[str, Any] | None = None
        keep_warm = False
        worker_claimed = False

        try:
            saved_provider_session = session_row.get('provider_session') if self.store.has_dispatched(session_id) else None
            options, sandbox_deadline, source_denied = self._build_session_options(
                deployment=policy,
                policy_path=policy_path,
                project=project,
                provider_name=session_row['provider'],
                session_id=session_id,
                saved_provider_session=saved_provider_session or None,
                readonly=compact,
                bridge_handlers=bridge_handlers,
                turn_created=ctrl.turn_row['created'],
            )
            turn_allowed_roots = (
                development_read_scope(project['root'], read_roots=project.get('read_roots'), denied_paths=source_denied)
                if guided else None
            )

            # Assemble engineering context / validate context budget BEFORE claiming or spawning when message turn.
            from demiflow.forge.source_snapshot import capture
            # An automatic grant may write anywhere in the project root (the Forge
            # sandbox write scope), so it observes the whole root rather than its
            # fixed-name list; existing top-level files are then reviewed as well.
            observe_root = not compact and self._automatic_grant(workspace, project['root'])
            if observe_root:
                from demiflow.forge.development import root_entry_names
                watched = sorted(root_entry_names(project['root']))
            else:
                watched = [] if compact else list(project['watch'])
            excluded = tuple(project.get('protected', ())) if guided else ()
            baseline = capture(project['root'], watched, exclude=excluded, source_dir=scratch / 'sources') if watched else {}
            self.store.update(tid, baseline=wire(baseline).decode())

            if compact:
                context_prompt = ''
                manifest = dict(operation='compact', provider=session_row['provider'], delivery='not_applicable')
                self.store.update(tid, context=wire(manifest).decode(), delivery='not_applicable')
            else:
                from demiflow.forge.runtime.context import assemble
                if coding is not None:
                    from demiflow.forge.runtime.context import sdk_identity
                    if sdk_identity(coding['catalog']) != coding['sdk_revision']:
                        reject('Native SDK changed before context delivery', 'conflict')
                manifest, context_instructions = assemble(
                    project,
                    ctrl.turn_row['text'],
                    limits,
                    execution_mode=policy.mode,
                    input_access=guided,
                    coding=coding,
                    allowed_roots=turn_allowed_roots,
                    denied_paths=source_denied,
                    delivery_review=delivery_review is not None,
                    previous_review=self.store.recent_review(session_id) if guided else None,
                )
                self.store.update(tid, context=wire(manifest).decode(), delivery='prepared')
                self.store.event(tid, 'context.bound', {
                    'digest': manifest['digest'],
                    'kind': manifest['kind'],
                    'sources': len(manifest['sources']),
                    'bytes': manifest['bytes'],
                    'delivery': 'prepared',
                })
                self.notify()
                if not saved_provider_session and context_instructions:
                    options.agent_config['_developer_instructions'] = context_instructions
                context_prompt = ctrl.turn_row['text']

            if forge_opts.get('origin') == 'forge':
                if not feedback_current(
                    project['root'],
                    forge_opts,
                    dict(provider=session_row['provider'], session=session_row.get('provider_session')),
                    allowed_roots=turn_allowed_roots,
                    denied_paths=source_denied,
                ):
                    reject('自动修正候选或原作者已变化，输入未发送。', 'inputs_changed')

            check_cancel_and_budgets()

            provider_bound_emitted = False

            def _on_agent_event(ev: AgentEvent) -> None:
                nonlocal provider_bound_emitted
                check_cancel_and_budgets()
                payload = dict(ev.payload or {})
                if ev.kind == 'session.started':
                    sid_native = payload.get('session_id') or payload.get('thread_id')
                    if isinstance(sid_native, str) and sid_native:
                        self.store.bind_provider(session_id, sid_native)
                    if payload.get('history_gap'):
                        emit_event('history.gap', {'reason': str(payload['history_gap'])})
                    flush_events()
                    self.store.update(
                        tid,
                        delivery='not_applicable' if compact else 'acknowledged',
                        dispatch='acknowledged',
                        state='running',
                        provider_turn=str(payload.get('turn_id') or sid_native or tid),
                    )
                    self.notify()
                elif ev.kind in {'message.delta', 'message.completed', 'output.delta'}:
                    emit_event(ev.kind, payload)
                elif ev.kind == 'item.updated':
                    if payload.get('output_delta'):
                        emit_event('output.delta', {'item_id': payload.get('item_id') or payload.get('id'), 'text': payload['output_delta']})
                    else:
                        emit_event('item.updated', payload)
                elif ev.kind in {'tool.started', 'tool.completed', 'file.changed'}:
                    status_val = 'running' if ev.kind == 'tool.started' else payload.get('status', 'completed')
                    row = {
                        'id': payload.get('id') or payload.get('call_id') or 'tool',
                        'type': 'fileChange' if ev.kind == 'file.changed' else payload.get('type', 'tool'),
                        'title': payload.get('title') or payload.get('name') or ('Edit' if ev.kind == 'file.changed' else 'Bash'),
                        'status': status_val,
                    }
                    for opt_k in ('command', 'rawInput', 'output', 'content', 'description'):
                        if opt_k in payload:
                            row[opt_k] = payload[opt_k]
                    emit_event('item.updated', row)
                elif ev.kind == 'usage.observed':
                    emit_event('usage.observed', payload)
                elif ev.kind == 'approval.requested':
                    flush_events()
                    if _automatic_approval(project, payload, assurance=assurance):
                        if managed_session is not None:
                            req_id = str(payload.get('rpc_id') or payload.get('id') or '')
                            managed_session.approve(req_id, {'decision': 'allow_once'})
                        self.store.event(tid, 'approval.automatic', {'method': payload.get('method', ''), 'authorization': 'existing_deployment_scope'})
                        self.notify()
                        return
                    key = self.store.request(tid, payload)
                    ctrl.outstanding_requests[key] = payload
                    is_q = str(payload.get('method') or '').endswith('requestUserInput')
                    self.store.update(tid, state='waiting_input' if is_q else 'waiting_approval')
                    self.notify()
                    while key in ctrl.outstanding_requests:
                        check_cancel_and_budgets()
                        pending_rows = {p['id']: p for p in self.store.pending(tid)}
                        row_p = pending_rows.get(key)
                        if row_p is None or row_p['expires'] < time.time():
                            raise TimeoutError('Input request expired without approval')
                        if row_p['answer'] is not None:
                            ans = json.loads(row_p['answer'])
                            req_id = str(payload.get('rpc_id') or key)
                            if managed_session is not None:
                                managed_session.approve(req_id, ans if isinstance(ans, dict) else {'decision': ans})
                            self.store.resolved(key)
                            ctrl.outstanding_requests.pop(key, None)
                            self.store.update(tid, state='running' if not ctrl.outstanding_requests else 'waiting_input')
                            self.notify()
                            break
                        ctrl.input_wakeup.wait(0.05)
                        ctrl.input_wakeup.clear()
                elif ev.kind == 'error':
                    emit_event('provider.error', payload)

            min_rem = limits.turn_seconds + 60
            # From here this turn may start processes; the stopped unit no longer proves
            # anything, only the observed cleanup of what was started can finish it.
            self.store.update(tid, launch_phase='launching')
            try:
                managed_session, warm_entry, warm_reused, standby_prewarmed = self.warm_pool.acquire_or_open(
                    session_id=session_id,
                    workspace=workspace,
                    root_path=ctrl.root_path,
                    provider=session_row['provider'],
                    policy_hash=session_row['policy_hash'],
                    turn_id=tid,
                    options=options,
                    operation=operation,
                    sandbox_deadline=sandbox_deadline,
                    min_remaining=min_rem,
                    lease_fd=lease_fd,
                )
            except BaseException as error:
                drained = error.cleanup == 'complete'  # what the failed acquisition left running
                raise
            sup_pid = ctrl.bind_session(managed_session)
            self.store.claim_worker(tid, ctrl.epoch, unit_ident, process_identity(sup_pid))
            worker_claimed = True
            self.notify()

            bound_payload: dict[str, Any] = {
                'provider': session_row['provider'],
                'model': policy.providers[session_row['provider']]['model'],
                'execution_assurance': assurance,
            }
            if warm_reused:
                bound_payload['warm_reused'] = True
            if standby_prewarmed:
                bound_payload['standby_prewarmed'] = True
            self.store.event(tid, 'provider.bound', bound_payload)
            provider_bound_emitted = True
            self.notify()

            if watched:
                prepared = capture(project['root'], watched, exclude=excluded, source_dir=scratch / 'sources')
                if prepared != baseline:
                    reject('Watched sources changed during preparation; no model turn sent', 'conflict')

            check_cancel_and_budgets()
            self.store.update(tid, dispatch='unknown', state='running', delivery='not_applicable' if compact else 'sent')
            self.notify()

            if compact:
                with self.store.connect() as db:
                    history_boundary = db.execute('SELECT min(sequence)-1 FROM events WHERE turn=?', (tid,)).fetchone()[0] or 0
                compaction_raw = compact_author_session(options, session=managed_session)
                if not isinstance(compaction_raw, dict) or compaction_raw.get('status') != 'compacted':
                    final_state = 'failed'
                    reason = 'Provider did not confirm a context compaction item'
                else:
                    compaction_meta = dict(compaction_raw, history_through_sequence=history_boundary)
                    self.store.event(tid, 'compaction.completed', compaction_meta)
                    self.store.update(tid, dispatch='acknowledged', delivery='not_applicable')
                    final_state = 'completed'
                    completed = True
            else:
                selection_override = forge_opts.get('selection')
                if selection_override is None and forge_opts.get('purpose') == 'review':
                    selection_override = {}

                def _on_progress(progress_payload: dict[str, Any]) -> None:
                    flush_events()
                    self.store.event(tid, 'review.progress', progress_payload)
                    self.notify()

                review_agent = next((n for n in policy.providers if n != session_row['provider']), session_row['provider'])
                reviewer_fn = build_session_reviewer(
                    project['root'],
                    mode=policy.mode,
                    agent=review_agent,
                    agent_config=policy.providers.get(review_agent),
                    providers_config=policy.providers,
                    read_roots=options.read_roots,
                    denied_paths=source_denied,
                    author_sandbox_spec=options.author_sandbox_spec,
                    default_timeout=float(forge_opts.get('budget', {}).get('seconds', limits.review_seconds)),
                    check_cancel=check_cancel_and_budgets,
                    on_event=_on_progress,
                )

                def _on_review_started() -> None:
                    flush_events()
                    if delivery_review is not None and delivery_review.selection is None:
                        delivery_review.request({})
                    self.store.event(tid, 'review.started', {'request_id': tid})
                    self.notify()

                def _can_inline_rework() -> bool:
                    if ctrl.cancelled:
                        return False
                    queued = self.store.show(workspace, session_id).get('queued_messages') or []
                    return len(queued) == 0

                turn_outcome = run_development_turn(
                    project['root'],
                    context_prompt,
                    session=managed_session,
                    options=options,
                    goal=lambda: self.store.review_inputs(
                        session_id,
                        include_paths=not (delivery_review and delivery_review.selection) or auto_review,
                    ),
                    watched=None if observe_root else watched,
                    writes=project['writes'],
                    exclude=excluded,
                    source_dir=scratch / 'sources',
                    guided=guided,
                    pipeline_implementation=(
                        project.get('kind') == 'pipeline' and project.get('phase') == 'implementation'
                    ),
                    auto_review=auto_review,
                    selection=(delivery_review.selection if (delivery_review and delivery_review.selection is not None) else selection_override),
                    round=rework_depth,
                    max_rework_rounds=1,
                    inline_rework=True,
                    can_rework=_can_inline_rework,
                    budget=forge_opts.get('budget') or dict(calls=34, seconds=float(limits.review_seconds)),
                    reference=coding,
                    reviewer=reviewer_fn,
                    project_python=_effective_project_python(project),
                    allowed_roots=turn_allowed_roots,
                    denied_paths=source_denied,
                    observations=catalog_observations,
                    on_event=_on_agent_event,
                    on_violation=lambda paths: self.store.event(tid, 'protected.violation', {'paths': paths, 'restored': True}),
                    on_progress=_on_progress,
                    on_review=_on_review_started,
                    check_cancel=check_cancel_and_budgets,
                    submission=tid,
                    timeout_seconds=max(0.1, deadline - time.time()) if deadline != float('inf') else None,
                    inspect=coding is not None,
                )
                flush_events()
                t_res = turn_outcome['turn_result']
                if t_res is not None and t_res.session_id:
                    self.store.bind_provider(session_id, t_res.session_id)
                self.store.update(tid, dispatch='acknowledged', delivery='acknowledged')
                changes = turn_outcome['changes']
                protected_violations = turn_outcome['protected_violations']
                receipt = turn_outcome['receipt']
                review_report = turn_outcome['review']

                if changes:
                    source_hash = lambda values: digest({name: (fact or {}).get('sha256') for name, fact in values.items()})
                    revision_summary = dict(
                        before=source_hash(turn_outcome['baseline']),
                        after=source_hash(turn_outcome['after']),
                    )
                    for ch in changes:
                        self.store.event(tid, 'change.observed', {
                            'files': [ch],
                            'authorship': 'unknown_shared_workspace',
                            'evidence': 'stale',
                        })
                if turn_outcome['scope_violation']:
                    final_state = 'failed'
                    reason = 'Watched changes outside authorized scope; all contents preserved'
                elif ctrl.cancelled or (t_res is not None and t_res.interrupted):
                    final_state = 'cancelled'
                    reason = ctrl.cancel_reason or 'stop_requested'
                else:
                    final_state = 'completed'
                    completed = True
                    want_rev = guided and needs_review(
                        changes=changes,
                        auto_review=auto_review,
                        selection=(delivery_review.selection if delivery_review else selection_override),
                    )
                    keep_warm = not want_rev

        except InterruptedError as exc:
            try:
                flush_events()
            except Exception:
                pass
            final_state = 'cancelled'
            reason = str(exc) or ctrl.cancel_reason or 'stop_requested'
            keep_warm = False
        except (ConnectionError, BrokenPipeError, EOFError, TimeoutError) as exc:
            try:
                flush_events()
            except Exception:
                pass
            final_state = 'cancelled' if ctrl.cancelled else 'interrupted'
            reason = f'{type(exc).__name__}: {exc}'[:2048]
            keep_warm = False
        except BaseException as exc:
            try:
                flush_events()
            except Exception:
                pass
            msg = str(exc)
            is_conn_loss = any(tok in msg.lower() for tok in ('connection lost', 'stdout closed', 'disconnected', 'exited unexpectedly', 'exit='))
            final_state = 'cancelled' if ctrl.cancelled else ('interrupted' if is_conn_loss else 'failed')
            reason = reason or f'{type(exc).__name__}: {msg}'[:2048]
            keep_warm = False
            try:
                cur_t = self.store.turn(tid)
                if cur_t['delivery'] == 'sent':
                    self.store.update(tid, delivery='unknown')
                if cur_t['dispatch'] == 'sent':
                    self.store.update(tid, dispatch='unknown')
            except Exception:
                pass
        finally:
            min_rem = limits.turn_seconds + 60
            parked = (keep_warm and warm_entry is not None and not self.closed and not ctrl.cancelled
                      and self.warm_pool.park_idle(warm_entry, min_remaining=min_rem))
            if not parked:
                if warm_entry is not None:
                    drained = self.warm_pool.release_and_close(warm_entry) == 'complete'
                elif managed_session is not None:
                    try:
                        drained = managed_session.close() == 'complete'
                    except Exception:
                        drained = False

            result_doc: dict[str, Any] = dict(
                reason=reason,
                peaks=peaks,
                changed_files=len(changes),
                evidence='stale' if changes else 'missing',
                # A parked session lives on in the warm pool for the next turn; the
                # pool records its observed cleanup on this turn when it closes it.
                cleanup='active' if parked else 'complete' if drained else 'unknown',
                provider_completed=completed,
                execution_assurance=assurance,
            )
            if protected_violations:
                result_doc['protected_violations'] = protected_violations
            if revision_summary is not None:
                result_doc['revision'] = revision_summary
            if compaction_meta is not None:
                result_doc['compaction'] = compaction_meta
            if receipt is not None and receipt.get('checks') is not None:
                result_doc['pipeline_checks'] = receipt['checks']

            try:
                self.store.finish_provider(
                    tid,
                    state=final_state if drained else 'stopping',
                    cleanup=result_doc['cleanup'],
                    result=result_doc,
                    review=review_report,
                    forge=receipt,
                )
            except BaseException:
                try:
                    self.store.update(tid, state='stopping', cleanup='unknown')
                except BaseException:
                    pass

            try:
                os.close(lease_fd)
            except OSError:
                pass
            ctrl.finished.set()
            with self.lock:
                self._controllers.pop(tid, None)
                self.workers.pop(tid, None)
                self.worker_targets.pop(tid, None)
                if not self.closed:
                    self._maybe_drain_queue(workspace, ctrl.root_path, session_id)
            self.notify()

    def notify(self):
        wakeup = getattr(self, 'wakeup', None)
        if wakeup is not None:
            with wakeup:
                wakeup.notify_all()

    def wait_update(self, timeout):
        if timeout <= 0:
            return
        wakeup = getattr(self, 'wakeup', None)
        if wakeup is not None:
            with wakeup:
                wakeup.wait(timeout)
        else:
            time.sleep(timeout)

    def _finish_unstarted(self, turn):
        if turn['cleanup'] == 'complete':
            self.store.retire_writer(turn['id'])
            return True
        if turn['launch_phase'] == 'admitted':
            done = self.store.finish_unstarted(turn)
            if done:
                self.store.retire_writer(turn['id'])
            return done
        if turn['launch_phase'] == 'spawning':
            ownership = json.loads(turn['process'] or '{}')
            lease = self._unit_path(turn)
            if (ownership.get('nonce') != turn['epoch'] or ownership.get('unit_path') != str(lease)
                    or not ownership.get('unit_identity') or ownership.get('supervisor')):
                return False
            try:
                stopped = unit_stopped(lease, ownership['unit_identity'])
            except OSError:
                return False
            if stopped:
                done = self.store.finish_unstarted(turn)
                if done:
                    self.store.retire_writer(turn['id'])
                return done
        return False

    def _reap(self):
        for tid, (proc_view, _) in list(self.workers.items()):
            if proc_view.poll() is not None:
                del self.workers[tid]
                self._controllers.pop(tid, None)
                target = self.worker_targets.pop(tid, None)
                if not finished(self.store.turn(tid)):
                    if not self._finish_unstarted(self.store.turn(tid)):
                        self.store.update(tid, state='interrupted', cleanup='unknown')
                self.store.retire_writer(tid)
                if target and not self.closed:
                    try:
                        root_path = json.loads(target[3])['path']
                        self._maybe_drain_queue(target[0], root_path, target[1])
                    except (ValueError, KeyError, IndexError):
                        pass
        self.warm_pool.evict_expired()

    def show(self, workspace, sid):
        with self.lock:
            self._reap()
            value = self.store.show(workspace, sid)
        value['writable'] = False
        session_identity = json.loads(self.store.session(sid)['root'])
        try:
            project = self.project(workspace, session_identity['path'])
        except (ValueError, OSError):
            project = None
        if project:
            try:
                self.project(workspace, project['root'])
                value['writable'] = self.store.writable(
                    workspace, sid, root_identity(project['root']),
                    self.current_hash(workspace, project['root']),
                    self.binding(workspace, project['root'])[0].providers,
                )
            except (ValueError, OSError):
                pass
        session = self.store.session(sid)
        if session:
            try:
                phash = session['policy_hash']
                cache = getattr(self, '_policy_meta_cache', None)
                providers = cache.get(phash) if cache is not None else None
                if providers is None:
                    policy = strict_json(read_file(self.root / (phash + '.json'), POLICY_BYTES))
                    if digest(policy) == phash:
                        providers = policy['providers']
                        if cache is not None:
                            if len(cache) >= 64:
                                cache.pop(next(iter(cache)))
                            cache[phash] = providers
                if providers is not None:
                    provider = providers.get(session['provider'], {})
                    value.update(model=provider.get('model'), effort=provider.get('effort'))
            except Exception:
                pass
        return value

    def input(self, workspace, root, session_id, turn_id, pending_request_id, expected_digest, answer):
        self.project(workspace, root)
        self.store.show(workspace, session_id)
        pending = next((p for p in self.store.pending(turn_id) if p['id'] == pending_request_id), None)
        if pending and pending['digest'] == expected_digest:
            request = json.loads(pending['request'])
            _validate_input_answer(request, answer)
        result = self.store.respond(workspace, session_id, turn_id, pending_request_id, expected_digest, answer)
        with self.lock:
            ctrl = self._controllers.get(turn_id)
        if ctrl is not None:
            ctrl.input_wakeup.set()
        return result

    def cancel(self, workspace, root, session_id, turn_id, request_id):
        self.project(workspace, root)
        identifier(request_id)
        identifier(session_id)
        identifier(turn_id)
        with self.lock:
            target = self.worker_targets.get(turn_id)
            if target and (target[:2] != (workspace, session_id) or json.loads(target[3]) != root_identity(root)):
                reject('Turn does not belong to session/project', 'not_found')
            ctrl = self._controllers.get(turn_id)
            try:
                res = self.store.cancel(workspace, session_id, turn_id)
            except StorageUnavailable:
                if target and ctrl is not None:
                    ctrl.request_cancel('stop_requested')
                    if turn_id in self.workers:
                        self.workers[turn_id] = (self.workers[turn_id][0], -1)
                raise
        if ctrl is not None:
            ctrl.request_cancel('stop_requested')
        return res

    def recover(self, workspace, root, session_id, expected_revision):
        self.project(workspace, root)
        with self.lock:
            self._reap()
            value = self.store.show(workspace, session_id)
            if value['revision'] != expected_revision:
                reject('Session revision changed', 'conflict')
            turn = value['turn']
            if turn and not finished(turn):
                saved = self.store.turn(turn['id'])
                process = json.loads(saved['process'] or '{}')
                if self._finish_unstarted(saved):
                    value = self.store.show(workspace, session_id)
                    value['recovery'] = dict(status='clean', can_continue=True)
                    return value
                supervisor = process.get('supervisor')
                value['recovery'] = dict(
                    status='live' if supervisor and process_identity(supervisor['pid']) == supervisor else 'ownership_unknown',
                    can_continue=False,
                    reason='No new prompt will be sent; missing descendant cleanup proof retains the project lease',
                )
            else:
                value['recovery'] = dict(status='clean', can_continue=True)
            return value

    def close(self):
        failure = None
        active_ctrls: list[_ActiveTurnController] = []
        with self.lock:
            if self.closed:
                return
            self.closed = True
            self.queue_shutdown.set()
            active_ctrls = list(self._controllers.values())
            for ctrl in active_ctrls:
                try:
                    self.store.cancel(ctrl.workspace, ctrl.session_id, ctrl.tid)
                except Exception as exc:
                    if failure is None and not isinstance(exc, StorageUnavailable):
                        # Let independent cancellation proceed; check final read below.
                        pass
                    if ctrl.tid in self.workers:
                        self.workers[ctrl.tid] = (self.workers[ctrl.tid][0], -1)
                ctrl.request_cancel('service_closing')
            self.warm_pool.close_idle()

        deadline = time.monotonic() + 12.0
        for ctrl in active_ctrls:
            remaining = max(0.05, deadline - time.monotonic())
            if ctrl.thread is not None:
                ctrl.thread.join(timeout=remaining)
            try:
                _ = self.store.turn(ctrl.tid)
            except Exception as exc:
                failure = exc

        with self.lock:
            try:
                self._reap()
            except Exception as exc:
                failure = exc
            self.warm_pool.close_all()
            self.workers.clear()
            self._controllers.clear()
            self.worker_targets.clear()
            if self.coding_catalog is not None:
                self.coding_catalog.close()
                self.coding_catalog = None
        os.close(self.owner)
        if failure is not None:
            reject('Development shutdown could not read final cleanup state', 'busy')


def connect(config_path, *, input_denied_paths=()):
    """Choose a closed backend without constructing a second local owner."""
    value = strict_json(read_file(config_path, POLICY_BYTES))
    if type(value) is not dict:
        reject('Invalid development deployment fields')
    return ExistingHTTP(config_path) if value.get('format') == EXISTING_HTTP_FORMAT else Service(
        config_path, input_denied_paths=input_denied_paths
    )


__all__ = ['Service', 'connect']
