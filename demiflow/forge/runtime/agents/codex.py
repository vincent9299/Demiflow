"""Codex app-server JSON-RPC adapter (`runtime.agents.codex`).

Encapsulates Codex CLI version qualification, private HOME materialization (with inner
sandbox fixed to `danger-full-access` and `mcp_servers={}`), JSON-RPC session/turn
protocol driving, pre-tool approval normalization, steering, and native compaction.
"""
from __future__ import annotations

from dataclasses import dataclass
import inspect
import json
import os
from pathlib import Path
import time
from typing import Any, Callable

from demiflow.forge.runtime.sandbox.common import reject, safe_path, text, wire
from demiflow.forge.runtime.sandbox.model_channel import proxy_environment
from demiflow.forge.runtime.sandbox.transport import Transport
from demiflow.forge.schema import ForgeError

from .contracts import (
    AgentAdapter,
    AgentCapabilities,
    AgentEvent,
    AgentLaunchSpec,
    AgentRole,
    AgentSessionDriver,
    AgentTurnOutput,
)
from .versions import is_qualified, matches_user_agent

READONLY_SYSTEM_INSTRUCTIONS = (
    '[READ-ONLY REVIEW MODE] You are running in read-only inspection/review mode. '
    'Inspect files and run read-only `demiflow forge context` queries only. '
    'Do not create, modify, or delete any files.'
)

_PROTECTED_ROOT_ENTRIES = frozenset({
    '.git', '.forge', '.venv', '.env', '.env.local',
    'AGENTS.md', 'workspace.json', 'PIPELINE_SPEC.md', 'packages',
})
_FORBIDDEN_WRITE_DIRS = frozenset({('packages',), ('.forge',)})


@dataclass(frozen=True)
class _TransportLimits:
    frame_bytes: int = 1024 * 1024
    output_bytes: int = 16 * 1024 * 1024
    stderr_bytes: int = 256 * 1024


def is_internal_helper_symlink(relative: Path, target: Path, executable: str | None) -> bool:
    """Return True if a symlink under private_home is a known internal helper of Codex CLI."""
    parts = Path(relative).parts
    if parts[:1] == ('provider',):
        parts = parts[1:]
    if (
        not executable
        or parts[:-3] not in {('codex', 'tmp'), ('tool-home', '.codex', 'tmp')}
        or parts[-3] not in {'arg0', 'arg0-linux'}
        or not parts[-2].startswith('codex-arg0')
        or parts[-1] not in {'apply_patch', 'applypatch', 'codex-linux-sandbox'}
    ):
        return False
    installed = Path(executable).resolve()
    if target == installed:
        return True
    if installed.suffix != '.js' or target.name != 'codex':
        return False
    package = installed.parent.parent
    return any(
        target == binary
        for modules in (package / 'node_modules/@openai', package.parent)
        for binary in modules.glob('codex-linux-*/vendor/*/bin/codex')
    )


native_helper_link = is_internal_helper_symlink


def _toml_literal(value: Any) -> str:
    if isinstance(value, dict):
        return '{' + ', '.join(json.dumps(k) + '=' + _toml_literal(v) for k, v in value.items()) + '}'
    return json.dumps(value, ensure_ascii=False)


def _extract_boundary(
    config: dict[str, Any],
    model_boundary: dict[str, Any] | None,
) -> tuple[dict[str, Any] | None, dict[str, Any]]:
    if model_boundary is not None:
        if (
            not isinstance(model_boundary, dict)
            or not isinstance(model_boundary.get('token'), str)
            or len(model_boundary['token']) != 64
            or set(model_boundary) - {'token', 'request_seconds'}
        ):
            reject('Restricted Codex requires a valid fixed task model channel token')
        sanitized = {
            k: v for k, v in config.items()
            if k not in {'base_url', 'credential_env', 'native_credentials', 'inherit_proxy'}
        }
        return {'token': model_boundary['token']}, sanitized
    boundary = config.get('_boundary')
    if boundary is not None and (
        type(boundary) is not dict
        or set(boundary) != {'token'}
        or type(boundary['token']) is not str
        or len(boundary['token']) != 64
        or any(config.get(k) for k in ('base_url', 'credential_env', 'native_credentials', 'inherit_proxy'))
    ):
        reject('Restricted Codex requires a fixed task model channel without upstream credentials')
    return boundary, dict(config)


def _invoke_launch_fn(launch_fn: Callable[..., Any], launch_spec: AgentLaunchSpec) -> Any:
    try:
        sig = inspect.signature(launch_fn)
        params = [
            p for p in sig.parameters.values()
            if p.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
        ]
        has_varargs = any(p.kind == inspect.Parameter.VAR_POSITIONAL for p in sig.parameters.values())
        if not has_varargs and len(params) == 3:
            return launch_fn(launch_spec.command, launch_spec.env, launch_spec.cwd)
    except (TypeError, ValueError):
        pass
    return launch_fn(launch_spec)


class CodexProtocol:
    """Pure JSON-RPC state machine for Codex `app-server` (`stdio://`)."""

    name = 'codex'

    def __init__(
        self,
        transport: Any,
        config: dict[str, Any],
        project: dict[str, Any],
        saved_session: str | None = None,
    ) -> None:
        self.transport = transport
        self.config = config
        self.project = project
        self.thread: str | None = saved_session
        self.turn: str | None = None
        self.items: dict[str, dict[str, Any]] = {}

    def initialize(self) -> str:
        return self.transport.request(
            'initialize',
            {
                'clientInfo': {'name': 'demiflow-forge', 'version': '1'},
                'capabilities': {'experimentalApi': True},
            },
        )

    def initialized(self, result: dict[str, Any]) -> str:
        if not matches_user_agent(
            'codex',
            result.get('userAgent', ''),
            expected_version=self.config.get('version'),
        ):
            reject('Codex runtime version differs from the qualified version')
        self.transport.send(dict(method='initialized', params={}))
        return self.transport.request('config/read', dict(cwd=self.project['root'], includeLayers=True))

    def verify_config(self, result: dict[str, Any]) -> dict[str, Any]:
        cfg = result.get('config', {})
        for name in ('mcp_servers', 'plugins'):
            if cfg.get(name):
                reject('Unexpected merged provider integrations: ' + name)
        features = cfg.get('features') or {}
        for key in ('apps', 'hooks', 'multi_agent', 'multi_agent_v2'):
            if features.get(key) is not False:
                reject('Provider capability was not explicitly disabled: ' + key)
        if cfg.get('shell_environment_policy', {}).get('inherit') != 'none':
            reject('Provider shell environment is not isolated from credential environment')
        if any(cfg.get(k) for k in ('notify', 'experimental_thread_store_endpoint', 'model_instructions_file')):
            reject('Unexpected external provider configuration')
        if cfg.get('web_search') != 'disabled':
            reject('Native web search is not disabled')
        return dict(integrations='disabled', shell_environment='allowlist', filesystem='host_permissions')

    def open(self, instructions: str = '') -> str:
        params: dict[str, Any] = dict(
            cwd=self.project['root'],
            model=self.config['model'],
            approvalPolicy='on-request',
            approvalsReviewer='user',
            sandbox='danger-full-access',
            developerInstructions=instructions,
        )
        if self.config.get('base_url') or self.config.get('_boundary'):
            params['modelProvider'] = 'devchat'
        if self.thread:
            params.update(threadId=self.thread, excludeTurns=True)
            return self.transport.request('thread/resume', params)
        params.update(
            ephemeral=False,
            experimentalRawEvents=False,
            allowProviderModelFallback=False,
            dynamicTools=[],
        )
        return self.transport.request('thread/start', params)

    def opened(self, result: dict[str, Any]) -> str:
        if result.get('cwd') != self.project['root'] or result.get('model') != self.config['model']:
            reject('Provider effective cwd/model differs from the authorized request')
        if result.get('approvalPolicy') != 'on-request' or result.get('sandbox', {}).get('type') != 'dangerFullAccess':
            reject('Provider effective permission policy differs from explicit dangerFullAccess mode')
        self.thread = result['thread']['id']
        return self.thread

    def start(self, message: str, submission: str) -> str:
        return self.transport.request(
            'turn/start',
            dict(
                threadId=self.thread,
                input=[dict(type='text', text=message)],
                clientUserMessageId=submission,
                effort=self.config.get('effort', 'xhigh'),
                model=self.config['model'],
            ),
        )

    def steer(self, message: str, submission: str) -> str:
        return self.transport.request(
            'turn/steer',
            dict(
                threadId=self.thread,
                expectedTurnId=self.turn,
                input=[dict(type='text', text=message)],
                clientUserMessageId=submission,
            ),
        )

    def started(self, response: dict[str, Any]) -> str | None:
        self.turn = response['turn']['id']
        return self.turn

    def interrupt(self) -> str | None:
        if self.thread and self.turn:
            return self.transport.request('turn/interrupt', dict(threadId=self.thread, turnId=self.turn))
        return None

    def event(self, event: dict[str, Any]) -> list[tuple[str, dict[str, Any]]]:
        method, params = event.get('method'), event.get('params', {})
        if type(method) is not str or type(params) is not dict:
            reject('Invalid provider event')
        if params.get('threadId') not in {None, self.thread}:
            reject('Provider thread identity mismatch')
        if self.turn and params.get('turnId') not in {None, self.turn}:
            if 'id' not in event and method == 'thread/tokenUsage/updated' and params.get('threadId') == self.thread:
                return []  # Native resume can republish usage from the preceding turn.
            reject('Provider turn identity mismatch: ' + method)
        if 'id' in event:
            if params.get('threadId') != self.thread or not params.get('turnId'):
                reject('Server request lacks current thread/turn identity')
            accepted = {
                'item/tool/requestUserInput',
                'item/commandExecution/requestApproval',
                'item/fileChange/requestApproval',
                'item/permissions/requestApproval',
            }
            if method not in accepted:
                self.transport.send(
                    dict(id=event['id'], error=dict(code=-32601, message='Unsupported development request'))
                )
                reject('Unsupported provider permission/input request: ' + method)
            allowed = self.approvable(method, params)
            kind = (
                'command'
                if method == 'item/commandExecution/requestApproval'
                else 'file_write'
                if method == 'item/fileChange/requestApproval'
                else 'other'
            )
            paths: list[str] = []
            if kind == 'file_write':
                item = self.items.get(params.get('itemId', ''), {})
                paths = [c.get('path', '') for c in item.get('changes', []) if c.get('path')]
            return [(
                'approval.requested',
                dict(
                    request_id=str(event['id']),
                    rpc_id=event['id'],
                    method=method,
                    kind=kind,
                    command=params.get('command') if kind == 'command' else None,
                    cwd=params.get('cwd'),
                    paths=paths,
                    params=params,
                    allow_once=allowed,
                ),
            )]
        if method == 'turn/started':
            actual = params['turn']['id']
            if self.turn and self.turn != actual:
                reject('Unexpected overlapping provider turn')
            self.turn = actual
            return []
        if method == 'turn/completed':
            actual = params['turn']['id']
            if self.turn != actual:
                reject('Unexpected completed turn identity')
            raw_status = params['turn']['status']
            mapped = {'completed': 'completed', 'failed': 'failed', 'interrupted': 'interrupted'}.get(
                raw_status, 'failed'
            )
            return [('turn.completed', dict(turn_id=actual, status=mapped, error=params['turn'].get('error')))]
        if method == 'item/agentMessage/delta':
            return [('message.delta', dict(item_id=params['itemId'], text=params['delta'], channel='answer'))]
        if method == 'item/reasoning/summaryTextDelta':
            # Only the public summary channel; raw reasoning remains excluded.
            index = params.get('summaryIndex', 0)
            if type(index) is not int or not 0 <= index < 128:
                reject('Reasoning summary index exceeds budget', 'resource_limit')
            if type(params.get('delta')) is not str:
                reject('Invalid reasoning summary text')
            return [(
                'message.delta',
                dict(item_id=f"{params['itemId']}:summary:{index}", text=params['delta'], channel='summary'),
            )]
        if method == 'item/commandExecution/outputDelta':
            return [(
                'item.updated',
                dict(
                    id=params['itemId'],
                    item_id=params['itemId'],
                    type='commandExecution',
                    text=params['delta'],
                    delta=params['delta'],
                    channel='output',
                ),
            )]
        if method in {'item/started', 'item/completed'}:
            item = params['item']
            kind = item.get('type')
            if kind == 'reasoning':
                if method != 'item/completed':
                    return []
                summary = item.get('summary', [])
                if type(summary) is not list or len(summary) > 128:
                    reject('Reasoning summary exceeds budget', 'resource_limit')
                out: list[tuple[str, dict[str, Any]]] = []
                for index, part in enumerate(summary):
                    if type(part) is not str:
                        reject('Invalid public reasoning summary')
                    out.append((
                        'message.completed',
                        dict(item_id=f"{item['id']}:summary:{index}", text=part, channel='summary'),
                    ))
                return out
            if kind == 'userMessage':
                return []
            if len(self.items) >= 128 and item['id'] not in self.items:
                reject('Provider item count exceeded budget', 'resource_limit')
            safe = {
                k: v for k, v in item.items()
                if k in {'id', 'type', 'text', 'status', 'command', 'cwd', 'exitCode', 'durationMs', 'changes', 'name'}
            }
            remembered: dict[str, Any] = dict(id=item['id'], type=kind)
            if kind == 'fileChange':
                remembered['changes'] = [dict(path=c.get('path', '')) for c in item.get('changes', [])]
            wire(remembered, 16384)
            self.items[item['id']] = remembered
            if kind == 'agentMessage':
                if method == 'item/completed':
                    return [(
                        'message.completed',
                        dict(item_id=item['id'], text=item.get('text', ''), channel='answer'),
                    )]
                return []
            if kind in {'commandExecution', 'mcpToolCall', 'dynamicToolCall'}:
                return [('tool.started' if method == 'item/started' else 'tool.completed', safe)]
            if kind == 'fileChange':
                if method == 'item/completed':
                    paths = [c.get('path', '') for c in item.get('changes', []) if c.get('path')]
                    return [(
                        'file.changed',
                        dict(
                            id=item['id'],
                            paths=paths,
                            changes=item.get('changes', []),
                            status=item.get('status', 'completed'),
                        ),
                    )]
                return [('item.updated', safe)]
            return [('item.updated', safe)]
        if method == 'thread/tokenUsage/updated':
            return [('usage.observed', params.get('tokenUsage', {}))]
        if method == 'error':
            return [('error', {k: params[k] for k in ('error', 'willRetry') if k in params})]
        if method == 'account/rateLimits/updated':
            return []
        if method.startswith(('account/', 'mcp', 'permissions/')):
            reject('Unexpected provider identity/integration event: ' + method)
        return []

    def approvable(self, method: str, params: dict[str, Any]) -> bool:
        if method == 'item/tool/requestUserInput':
            return True
        if method == 'item/commandExecution/requestApproval':
            return bool(
                params.get('command')
                and params.get('cwd') == self.project['root']
                and not any(
                    params.get(k)
                    for k in (
                        'additionalPermissions',
                        'networkApprovalContext',
                        'proposedNetworkPolicyAmendments',
                        'environmentId',
                    )
                )
            )
        if method == 'item/fileChange/requestApproval':
            item = self.items.get(params.get('itemId', ''), {})
            paths = [c.get('path', '') for c in item.get('changes', [])]
            return bool(paths) and not params.get('grantRoot') and all(self.writable(p) for p in paths)
        return False

    def writable(self, path: str) -> bool:
        if self.project.get('readonly'):
            return False
        p = Path(path)
        if p.is_absolute():
            try:
                path = str(p.relative_to(self.project['root']))
            except ValueError:
                return False
        try:
            target = safe_path(self.project['root'], path, missing=True)
        except (ValueError, OSError):
            return False
        root_resolved = Path(self.project['root']).resolve()
        try:
            rel_path = target.relative_to(root_resolved)
        except ValueError:
            return False
        parts = rel_path.parts
        if not parts:
            return False
        rel = rel_path.as_posix()
        kind = self.project.get('kind')
        phase = self.project.get('phase')
        if (kind == 'pipeline' and phase == 'implementation') or (
            kind is None and 'writes' not in self.project
        ):
            if parts[:1] in _FORBIDDEN_WRITE_DIRS or parts[0] in _PROTECTED_ROOT_ENTRIES:
                return False
            if parts[0].startswith('.env.') and parts[0] not in {'.env.example', '.env.sample'}:
                return False
            for prot in self.project.get('protected', ()):
                norm = str(prot).strip('/')
                if norm and (rel == norm or rel.startswith(norm + '/')):
                    return False
            return True
        writes = self.project.get('writes', ())
        return any(rel == w or rel.startswith(w + '/') for w in writes)

    @staticmethod
    def answer(request: dict[str, Any], decision: Any) -> dict[str, Any]:
        method, params = request['method'], request['params']
        if method == 'item/tool/requestUserInput':
            payload = decision.get('answers') if isinstance(decision, dict) and 'answers' in decision else decision
            questions = params['questions']
            if type(payload) is not dict or set(payload) != {q['id'] for q in questions}:
                reject('Every current input question needs an explicit answer', 'invalid_request')
            return dict(answers={key: dict(answers=[text(value, 8192)]) for key, value in payload.items()})
        normalized = decision
        if isinstance(decision, dict):
            if 'decision' in decision:
                raw_dec = decision['decision']
                normalized = 'allow_once' if raw_dec in {'allow_once', 'accept', True} else (
                    'deny' if raw_dec in {'deny', 'decline', False} else raw_dec
                )
            elif 'allow' in decision:
                normalized = 'allow_once' if decision['allow'] else 'deny'
        if normalized not in ('allow_once', 'deny'):
            reject('Choose allow_once or deny', 'invalid_request')
        if normalized == 'allow_once' and not request['allow_once']:
            reject('This request exceeds the authorized scope')
        if method == 'item/permissions/requestApproval':
            return dict(permissions={}, scope='turn')
        return dict(decision='accept' if normalized == 'allow_once' else 'decline')


class CodexCompactProtocol(CodexProtocol):
    """Native Codex compaction protocol (`thread/compact/start`)."""

    def __init__(
        self,
        transport: Any,
        config: dict[str, Any],
        project: dict[str, Any],
        saved_session: str | None = None,
    ) -> None:
        super().__init__(transport, config, project, saved_session)
        self.compaction_result: dict[str, Any] | None = None

    def open(self, instructions: str = '') -> str:
        if not self.thread:
            reject('Compaction requires an existing provider thread')
        params: dict[str, Any] = dict(
            threadId=self.thread,
            cwd=self.project['root'],
            model=self.config['model'],
            excludeTurns=True,
            approvalPolicy='on-request',
            approvalsReviewer='user',
            sandbox='danger-full-access',
        )
        if self.config.get('base_url') or self.config.get('_boundary'):
            params['modelProvider'] = 'devchat'
        return self.transport.request('thread/resume', params)

    def start(self, message: str = '', submission: str = '') -> str:
        return self.transport.request('thread/compact/start', dict(threadId=self.thread))

    def started(self, response: dict[str, Any]) -> str | None:
        if response != {}:
            reject('Unexpected compaction acknowledgement')
        return None

    def event(self, event: dict[str, Any]) -> list[tuple[str, dict[str, Any]]]:
        result = super().event(event)
        if (
            event.get('method') == 'item/completed'
            and event.get('params', {}).get('item', {}).get('type') == 'contextCompaction'
        ):
            self.compaction_result = dict(
                status='compacted',
                agent='codex',
                provider='codex',
                session_id=self.thread,
            )
        return result


class CodexSessionDriver(AgentSessionDriver):
    """`AgentSessionDriver` wrapping `CodexProtocol` over a bounded `Transport`."""

    def __init__(
        self,
        process: Any,
        launch_spec: AgentLaunchSpec,
        config: dict[str, Any],
        *,
        saved_session_id: str | None = None,
        on_event: Callable[[AgentEvent], None] | None = None,
        on_approval: Callable[[dict[str, Any]], dict[str, Any]] | None = None,
    ) -> None:
        self._process = process
        self._launch_spec = launch_spec
        self._config = dict(config)
        if launch_spec.env.get('DEMIFLOW_MODEL_TOKEN') and '_boundary' not in self._config:
            self._config['_boundary'] = {'token': launch_spec.env['DEMIFLOW_MODEL_TOKEN']}
        self._role: AgentRole = (
            'readonly' if launch_spec.env.get('DEMIFLOW_AGENT_ROLE') == 'readonly' else 'developer'
        )
        limits = config.get('_limits') or _TransportLimits()
        if hasattr(process, 'request') and hasattr(process, 'send') and hasattr(process, 'poll'):
            self._transport = process
            self._owns_transport = False
        else:
            self._transport = Transport(process, limits, acp=False)
            self._owns_transport = True

        project_scope = dict(config.get('_project_scope') or {})
        project_scope['root'] = str(launch_spec.cwd)
        if self._role == 'readonly':
            project_scope['readonly'] = True

        self._protocol = CodexProtocol(
            self._transport,
            self._config,
            project_scope,
            saved_session=saved_session_id,
        )
        self._on_event = on_event
        self._on_approval = on_approval
        self._initialized = False
        self._opened = False
        self._closed = False
        self._cancel_requested = False
        self._turn_seq = 0
        self._steer_seq = 0
        self._pending_approvals: dict[str, dict[str, Any]] = {}

    @property
    def session_id(self) -> str | None:
        return self._protocol.thread

    def _emit(self, kind: str, payload: dict[str, Any]) -> None:
        if self._on_event is not None:
            self._on_event(AgentEvent(kind=kind, payload=payload))

    def _wait_rpc(
        self,
        key: str,
        *,
        timeout: float = 30.0,
        deadline: float | None = None,
        check_cancel: Callable[[], None] | None = None,
    ) -> Any:
        until = time.monotonic() + timeout
        while True:
            if check_cancel is not None:
                check_cancel()
            if deadline is not None and time.time() >= deadline:
                raise TimeoutError('Codex RPC exceeded turn deadline')
            if time.monotonic() > until:
                raise TimeoutError('Codex RPC acknowledgement timeout')
            self._transport.poll(0.05)
            response = self._transport.take(key)
            if response is not None:
                return response
            if self._transport.closed:
                stderr_tail = bytes(getattr(self._transport, 'stderr', b'')).decode('utf-8', 'replace').strip()[-400:]
                detail = 'Codex stdout closed before RPC acknowledgement'
                if stderr_tail:
                    detail += ': ' + ' '.join(stderr_tail.splitlines()[-3:])[:320]
                raise ConnectionError(detail)

    def _developer_instructions(self) -> str:
        base = str(
            self._config.get('_developer_instructions')
            or self._config.get('developer_instructions')
            or self._config.get('system_prompt')
            or ''
        ).strip()
        if self._role == 'readonly':
            return f'{READONLY_SYSTEM_INSTRUCTIONS}\n\n{base}'.strip() if base else READONLY_SYSTEM_INSTRUCTIONS
        return base

    def start_or_resume(self, *, saved_session_id: str | None = None) -> str:
        if saved_session_id is not None:
            self._protocol.thread = saved_session_id
        resuming = bool(self._protocol.thread)
        if not self._initialized:
            handshake = self._wait_rpc(self._protocol.initialize(), timeout=40.0)
            cfg_key = self._protocol.initialized(handshake)
            cfg_resp = self._wait_rpc(cfg_key, timeout=30.0)
            self._protocol.verify_config(cfg_resp)
            self._initialized = True
        if not self._opened or saved_session_id is not None:
            open_key = self._protocol.open(self._developer_instructions())
            thread_id = self._protocol.opened(self._wait_rpc(open_key, timeout=30.0))
            self._opened = True
            self._emit(
                'session.started',
                {
                    'session_id': thread_id,
                    'agent': 'codex',
                    'resumed': resuming,
                    'role': self._role,
                },
            )
        assert self._protocol.thread is not None
        return self._protocol.thread

    def respond_approval(self, request_id: str, decision: dict[str, Any]) -> None:
        key = str(request_id)
        pending = self._pending_approvals.get(key)
        if pending is None:
            reject(f'Unknown or already resolved approval request: {request_id!r}', 'invalid_request')
        reply_body = CodexProtocol.answer(pending, decision)
        self._pending_approvals.pop(key, None)
        self._transport.send(dict(id=pending['rpc_id'], result=reply_body))

    def _dispatch_approval(self, payload: dict[str, Any]) -> None:
        req_id = payload['request_id']
        self._pending_approvals[req_id] = payload
        self._emit('approval.requested', payload)
        if req_id not in self._pending_approvals:
            return
        if self._on_approval is not None:
            decision = self._on_approval(payload)
            if decision is not None and req_id in self._pending_approvals:
                self.respond_approval(req_id, decision)
            return
        if payload['method'] == 'item/tool/requestUserInput' or self._config.get('manual_approval'):
            return
        auto_choice = {'allow': bool(payload['allow_once'])}
        self.respond_approval(req_id, auto_choice)

    def send_turn(
        self,
        prompt: str,
        *,
        deadline: float | None = None,
        check_cancel: Callable[[], None] | None = None,
    ) -> AgentTurnOutput:
        if not self._opened or self._protocol.thread is None:
            self.start_or_resume(saved_session_id=self._protocol.thread)
        assert self._protocol.thread is not None

        self._turn_seq += 1
        self._cancel_requested = False
        self._protocol.items.clear()
        self._protocol.turn = None
        self._pending_approvals.clear()
        self._transport.frame_count = 0
        self._transport.output_bytes = 0

        submission_id = f'turn-{self._turn_seq}'
        start_key = self._protocol.start(text(prompt, 512 * 1024), submission_id)
        started_resp = self._wait_rpc(start_key, timeout=30.0, deadline=deadline, check_cancel=check_cancel)
        self._protocol.started(started_resp)

        answer_blocks: dict[str, str] = {}
        changed_files: list[str] = []
        latest_usage: dict[str, Any] = {}
        completed = False
        turn_status = 'completed'
        turn_error: Any = None

        while not completed:
            if check_cancel is not None:
                try:
                    check_cancel()
                except BaseException:
                    self.cancel()
                    raise
            if deadline is not None and time.time() >= deadline:
                self.cancel()
                raise TimeoutError('Codex turn exceeded its deadline')

            self._transport.poll(0.05)
            while self._transport.events:
                raw_event = self._transport.pop()
                for kind, data in self._protocol.event(raw_event):
                    if kind == 'approval.requested':
                        if not self._cancel_requested:
                            self._dispatch_approval(data)
                        continue
                    if kind == 'message.delta':
                        if data.get('channel') == 'answer':
                            iid = data['item_id']
                            answer_blocks[iid] = answer_blocks.get(iid, '') + data['text']
                        self._emit(kind, data)
                        continue
                    if kind == 'message.completed':
                        if data.get('channel') == 'answer':
                            answer_blocks[data['item_id']] = data['text']
                        self._emit(kind, data)
                        continue
                    if kind == 'file.changed':
                        for p in data.get('paths', ()):
                            if p and p not in changed_files:
                                changed_files.append(p)
                        self._emit(kind, data)
                        continue
                    if kind == 'usage.observed':
                        latest_usage = dict(data)
                        self._emit(kind, data)
                        continue
                    if kind == 'turn.completed':
                        turn_status = data['status']
                        turn_error = data.get('error')
                        completed = True
                        self._emit(kind, data)
                        continue
                    self._emit(kind, data)

            # Drain auxiliary RPC acknowledgements (e.g. steer / interrupt)
            for rpc_key in list(self._transport.responses):
                try:
                    self._transport.take(rpc_key)
                except ForgeError:
                    pass

            if self._transport.closed and not completed:
                rc = self._process.poll() if hasattr(self._process, 'poll') else None
                stderr_tail = bytes(getattr(self._transport, 'stderr', b'')).decode('utf-8', 'replace').strip()[-400:]
                detail = 'Codex connection lost'
                if rc is not None:
                    detail += f' (exit={rc})'
                if stderr_tail:
                    detail += ': ' + ' '.join(stderr_tail.splitlines()[-3:])[:320]
                raise ConnectionError(detail)

        self._protocol.turn = None
        output_text = '\n'.join(part for part in answer_blocks.values() if part)
        interrupted = bool(self._cancel_requested or turn_status == 'interrupted')
        if turn_status == 'failed' and not interrupted:
            raise ForgeError(
                'Codex turn failed: ' + str(turn_error or 'unknown error')[:1024],
                code='operation_failed',
            )
        return AgentTurnOutput(
            session_id=self._protocol.thread,
            output_text=output_text,
            changed_files=tuple(changed_files),
            usage=latest_usage,
            interrupted=interrupted,
            raw_result={'status': turn_status, 'error': turn_error},
        )

    def steer(self, text_value: str) -> bool:
        if not self._protocol.thread or not self._protocol.turn or self._transport.closed:
            return False
        self._steer_seq += 1
        self._protocol.steer(text(text_value, 32768), f'steer-{self._steer_seq}')
        return True

    def cancel(self) -> None:
        self._cancel_requested = True
        if self._protocol.thread and self._protocol.turn and not self._transport.closed:
            try:
                self._protocol.interrupt()
            except Exception:
                pass

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._owns_transport:
            try:
                self._transport.close()
            except Exception:
                pass


class CodexExecDriver(AgentSessionDriver):
    """Single-turn JSONL driver for CLI `codex exec [resume <id>] --json ... -`."""

    def __init__(
        self,
        process: Any,
        launch_spec: AgentLaunchSpec,
        config: dict[str, Any],
        *,
        saved_session_id: str | None = None,
        on_event: Callable[[AgentEvent], None] | None = None,
    ) -> None:
        self._process = process
        self._launch_spec = launch_spec
        self._config = dict(config)
        self._session_id: str | None = saved_session_id
        self._resumed = bool(saved_session_id)
        self._on_event = on_event
        self._role: AgentRole = (
            'readonly' if launch_spec.env.get('DEMIFLOW_AGENT_ROLE') == 'readonly' else 'developer'
        )
        self._cancelled = False
        self._closed = False

    @property
    def session_id(self) -> str | None:
        return self._session_id

    def _emit(self, kind: str, payload: dict[str, Any]) -> None:
        if self._on_event is not None:
            self._on_event(AgentEvent(kind=kind, payload=payload))

    def start_or_resume(self, *, saved_session_id: str | None = None) -> str:
        if saved_session_id:
            self._session_id = str(saved_session_id)
            self._resumed = True
        return self._session_id or ''

    def send_turn(
        self,
        prompt: str,
        *,
        deadline: float | None = None,
        check_cancel: Callable[[], None] | None = None,
    ) -> AgentTurnOutput:
        import selectors

        dev_inst = str(
            self._config.get('_developer_instructions')
            or self._config.get('developer_instructions')
            or self._config.get('system_prompt')
            or ''
        ).strip()
        full_prompt = text(prompt, 512 * 1024)
        if dev_inst and not self._resumed:
            full_prompt = f'{dev_inst}\n\n{full_prompt}'
        if self._role == 'readonly':
            full_prompt = f'{READONLY_SYSTEM_INSTRUCTIONS}\n\n{full_prompt}'

        stdin = getattr(self._process, 'stdin', None)
        if stdin is not None:
            try:
                stdin.write(full_prompt.encode('utf-8'))
                stdin.flush()
            except BrokenPipeError:
                pass
            finally:
                try:
                    stdin.close()
                except OSError:
                    pass

        stdout = getattr(self._process, 'stdout', None)
        stderr = getattr(self._process, 'stderr', None)
        sel = selectors.DefaultSelector()
        if stdout is not None:
            os.set_blocking(stdout.fileno(), False)
            sel.register(stdout, selectors.EVENT_READ, 'out')
        if stderr is not None:
            os.set_blocking(stderr.fileno(), False)
            sel.register(stderr, selectors.EVENT_READ, 'err')

        out_buf = bytearray()
        err_buf = bytearray()
        answers: list[str] = []
        changed_files: list[str] = []
        usage: dict[str, Any] = {}
        completed = False
        failed_msg: str | None = None
        msg_seq = 0

        def _process_line(raw_line: bytes) -> None:
            nonlocal completed, failed_msg, msg_seq
            line = raw_line.strip()
            if not line:
                return
            frame = json.loads(line.decode('utf-8'))
            if not isinstance(frame, dict):
                raise ForgeError('Codex exec emitted non-object JSONL frame', code='operation_failed')
            ftype = frame.get('type')
            if ftype == 'thread.started':
                tid = frame.get('thread_id') or frame.get('session_id')
                if isinstance(tid, str) and tid:
                    self._session_id = tid
                    self._emit('session.started', {
                        'session_id': tid,
                        'agent': 'codex',
                        'resumed': self._resumed,
                        'role': self._role,
                    })
            elif ftype == 'turn.started':
                self._emit('item.updated', {'type': 'turn', 'status': 'started'})
            elif ftype in {'item.started', 'item.completed'}:
                item = frame.get('item') if isinstance(frame.get('item'), dict) else {}
                ikind = item.get('type')
                if ikind in {'agent_message', 'agentMessage', 'message'}:
                    if ftype == 'item.completed':
                        msg_seq += 1
                        txt = str(item.get('text', ''))
                        answers.append(txt)
                        self._emit('message.completed', {
                            'item_id': str(item.get('id') or f'msg-{msg_seq}'),
                            'text': txt,
                            'channel': 'answer',
                        })
                elif ikind in {'command_execution', 'commandExecution'}:
                    self._emit(
                        'tool.started' if ftype == 'item.started' else 'tool.completed',
                        {k: v for k, v in item.items() if k in {'id', 'type', 'command', 'status', 'exit_code', 'exitCode'}},
                    )
                elif ikind in {'file_change', 'fileChange'}:
                    changes = item.get('changes') if isinstance(item.get('changes'), list) else []
                    paths = [c.get('path', '') for c in changes if isinstance(c, dict) and c.get('path')]
                    for p in paths:
                        if p not in changed_files:
                            changed_files.append(p)
                    if ftype == 'item.completed':
                        self._emit('file.changed', {'paths': paths, 'changes': changes, 'status': 'completed'})
                else:
                    self._emit('item.updated', dict(item))
            elif ftype == 'turn.completed':
                if isinstance(frame.get('usage'), dict):
                    usage.update(frame['usage'])
                    self._emit('usage.observed', dict(usage))
                completed = True
                self._emit('turn.completed', {'status': 'completed'})
            elif ftype in {'turn.failed', 'error'}:
                err_obj = frame.get('error')
                failed_msg = str(err_obj.get('message') if isinstance(err_obj, dict) else (err_obj or frame.get('message') or 'Codex exec error'))[:1024]
                self._emit('error', {'error': failed_msg})

        try:
            while sel.get_map():
                if check_cancel is not None:
                    check_cancel()
                if deadline is not None and time.time() >= deadline:
                    self.cancel()
                    raise TimeoutError('Codex exec turn exceeded deadline')
                for key, _ in sel.select(timeout=0.05):
                    try:
                        chunk = os.read(key.fileobj.fileno(), 65536)  # type: ignore[union-attr]
                    except BlockingIOError:
                        continue
                    if not chunk:
                        sel.unregister(key.fileobj)
                        continue
                    if key.data == 'out':
                        out_buf.extend(chunk)
                        while b'\n' in out_buf:
                            raw_line, _, rest = out_buf.partition(b'\n')
                            out_buf = bytearray(rest)
                            _process_line(bytes(raw_line))
                    else:
                        if len(err_buf) < 256 * 1024:
                            err_buf.extend(chunk[:256 * 1024 - len(err_buf)])
            if out_buf.strip():
                _process_line(bytes(out_buf))
        finally:
            sel.close()

        rc = self._process.wait(timeout=5) if hasattr(self._process, 'wait') else 0
        if self._cancelled:
            return AgentTurnOutput(
                session_id=self._session_id,
                output_text='\n'.join(answers),
                changed_files=tuple(changed_files),
                usage=usage,
                interrupted=True,
                raw_result={'status': 'interrupted', 'returncode': rc},
            )
        if failed_msg or rc != 0 or not completed or not self._session_id:
            err_tail = err_buf.decode('utf-8', 'replace').strip()[-400:]
            detail = failed_msg or err_tail or f'Codex exec exited with status {rc} before turn completion'
            raise ForgeError(detail, code='operation_failed')
        return AgentTurnOutput(
            session_id=self._session_id,
            output_text='\n'.join(answers),
            changed_files=tuple(changed_files),
            usage=usage,
            interrupted=False,
            raw_result={'status': 'completed', 'returncode': rc},
        )

    def cancel(self) -> None:
        self._cancelled = True
        if hasattr(self._process, 'terminate'):
            try:
                self._process.terminate()
            except Exception:
                pass

    def close(self) -> None:
        self._closed = True


class CodexAdapter(AgentAdapter):
    """Pluggable `AgentAdapter` for OpenAI Codex CLI (`app-server` and CLI `exec --json`)."""

    name = 'codex'
    capabilities = AgentCapabilities(
        supports_resume=True,
        supports_compact=True,
        supports_pre_tool_approval=True,
        supports_steer=True,
        uses_rpc_model_broker=False,
    )

    def default_private_read_paths(self, config: dict[str, Any] | None = None) -> tuple[Path, ...]:
        paths: list[Path] = [(Path.home() / '.codex').absolute()]
        codex_home = os.environ.get('CODEX_HOME')
        if codex_home and Path(codex_home).is_absolute():
            extra = Path(codex_home).absolute()
            if extra not in paths:
                paths.append(extra)
        return tuple(paths)

    def runtime_paths(self, config: dict[str, Any]) -> tuple[Path, ...]:
        paths: list[Path] = []
        raw_exe = config.get('executable')
        if isinstance(raw_exe, str) and raw_exe:
            exe = Path(raw_exe).resolve()
            if exe.exists():
                if exe.name == 'bin.js' or exe.suffix == '.js':
                    pkg = exe.parent.parent
                    if pkg != Path('/'):
                        paths.append(pkg)
                    for modules in (pkg / 'node_modules/@openai', pkg.parent):
                        if modules.is_dir():
                            for vendor_pkg in modules.glob('codex-linux-*'):
                                resolved_vendor = vendor_pkg.resolve()
                                if resolved_vendor not in paths:
                                    paths.append(resolved_vendor)
                else:
                    paths.append(exe)
        raw_node = config.get('node')
        if isinstance(raw_node, str) and raw_node:
            node = Path(raw_node).resolve()
            if node.exists() and node not in paths:
                paths.append(node)
        return tuple(paths)

    @staticmethod
    def _is_exec_mode(config: dict[str, Any]) -> bool:
        return config.get('protocol') == 'exec' or not config.get('version')

    def validate_installation(self, config: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(config, dict):
            reject('Codex configuration must be a mapping', 'invalid_request')
        if not isinstance(config.get('executable'), str) or not config['executable'].strip():
            reject('Codex configuration requires non-empty executable', 'invalid_request')
        exe = Path(config['executable'])
        if not exe.is_absolute() or not exe.is_file():
            reject('Codex executable must be an installed absolute path', 'inspection_incomplete')
        exec_mode = self._is_exec_mode(config)
        if not exec_mode:
            for key in ('version', 'model'):
                if not isinstance(config.get(key), str) or not config[key].strip():
                    reject(f'Codex configuration requires non-empty {key}', 'invalid_request')
        if config.get('version') is not None:
            if not isinstance(config['version'], str) or not is_qualified(self.name, config['version']):
                reject('Codex version has not been qualified', 'inspection_incomplete')
        if config.get('model') is not None:
            if not isinstance(config['model'], str) or not config['model'].strip():
                reject('Codex configuration requires non-empty model', 'invalid_request')
            text(config['model'], 128)
        effort = config.get('effort', 'xhigh')
        if effort not in {'low', 'medium', 'high', 'xhigh'}:
            reject('Unsupported Codex reasoning effort', 'invalid_request')
        if config.get('node'):
            node = Path(config['node'])
            if not node.is_absolute() or not node.is_file():
                reject('Configured Codex node executable must be an installed absolute path', 'inspection_incomplete')
        return {
            'agent': self.name,
            'executable': str(exe.resolve()),
            'version': config.get('version', ''),
            'model': config.get('model', ''),
        }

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
    ) -> AgentLaunchSpec:
        if role not in ('developer', 'readonly'):
            reject('Unsupported agent role', 'invalid_request')
        cwd = Path(cwd)
        for parent in (cwd, *cwd.parents):
            if (parent / '.codex/config.toml').exists():
                reject('Project Codex configuration requires a reviewed isolated profile')
        if not isinstance(config.get('executable'), str) or not config['executable']:
            reject('Codex configuration requires executable', 'invalid_request')
        exec_mode = self._is_exec_mode(config)
        if not exec_mode or config.get('model'):
            text(config.get('model'), 128)
        if 'version' in config and config['version'] is not None and not is_qualified(self.name, config['version']):
            reject('Codex version has not been qualified', 'inspection_incomplete')

        boundary, clean_cfg = _extract_boundary(config, model_boundary)
        home = Path(home)
        home.mkdir(parents=True, mode=0o700, exist_ok=True)
        codex_home = home / 'codex'
        codex_home.mkdir(mode=0o700, exist_ok=True)
        (home / 'tmp').mkdir(mode=0o700, exist_ok=True)
        (home / 'tool-home').mkdir(mode=0o700, exist_ok=True)

        env: dict[str, str] = dict(
            PATH=str(Path(clean_cfg['executable']).parent) + ':/usr/local/bin:/usr/bin:/bin',
            HOME=str(home),
            CODEX_HOME=str(codex_home),
            TMPDIR=str(home / 'tmp'),
            LANG='C.UTF-8',
            TOKIO_WORKER_THREADS='2',
            RAYON_NUM_THREADS='2',
            OMP_NUM_THREADS='2',
            OPENBLAS_NUM_THREADS='2',
            DEMIFLOW_AGENT_ROLE=role,
        )
        if role == 'readonly':
            env['DEMIFLOW_READONLY'] = '1'
        if boundary is None:
            env.update(proxy_environment(clean_cfg))
        if clean_cfg.get('node'):
            env['PATH'] = str(Path(clean_cfg['node']).parent) + ':' + env['PATH']

        shell_env: dict[str, str] = {
            'PATH': '/usr/bin:/bin',
            'HOME': str(home / 'tool-home'),
            'TMPDIR': str(home / 'tmp'),
            'DEMIFLOW_AGENT_ROLE': role,
        }
        if role == 'readonly':
            shell_env['DEMIFLOW_READONLY'] = '1'

        eff_python = project_python or (
            Path(clean_cfg['_project_python']) if clean_cfg.get('_project_python') else None
        )
        if eff_python is not None:
            py_path = Path(eff_python)
            shell_env.update(
                PATH=str(py_path.parent) + ':' + shell_env['PATH'],
                DEMIFLOW_PROJECT_PYTHON=str(py_path),
            )

        eff_shim = shim_bin or (Path(clean_cfg['_shim_bin']) if clean_cfg.get('_shim_bin') else None)
        if eff_shim is not None:
            shell_env.update(PATH=str(Path(eff_shim)) + ':' + shell_env['PATH'])

        values: dict[str, Any] = {
            'model_reasoning_effort': clean_cfg.get('effort', 'xhigh'),
            'approval_policy': 'never' if exec_mode else 'on-request',
            'approvals_reviewer': 'user',
            'sandbox_mode': 'danger-full-access',
            'web_search': 'disabled',
            'shell_environment_policy.inherit': 'none',
            'shell_environment_policy.set': shell_env,
            'features.apps': False,
            'features.hooks': False,
            'features.multi_agent': False,
            'features.multi_agent_v2': False,
            'features.remote_control': False,
            'features.memories': False,
            'features.js_repl': False,
            'features.remote_plugin': False,
            'features.tool_suggest': False,
            'features.auth_elicitation': False,
            'check_for_update_on_startup': False,
            'mcp_servers': {},
            'plugins': {},
        }
        if clean_cfg.get('model'):
            values = {'model': clean_cfg['model'], **values}

        if clean_cfg.get('base_url') or boundary is not None:
            values['model_provider'] = 'devchat'
            values.update({
                'model_providers.devchat.name': 'Configured development provider',
                'model_providers.devchat.base_url': (
                    'http://__DEMIFLOW_MODEL_ENDPOINT__/v1' if boundary is not None else clean_cfg['base_url']
                ),
                'model_providers.devchat.wire_api': 'responses',
                'model_providers.devchat.requires_openai_auth': False,
            })
            if boundary is not None:
                env['DEMIFLOW_MODEL_TOKEN'] = boundary['token']
                values['model_providers.devchat.env_key'] = 'DEMIFLOW_MODEL_TOKEN'
                values['model_providers.devchat.supports_websockets'] = False
            elif clean_cfg.get('credential_env'):
                cred_name = clean_cfg['credential_env']
                if cred_name not in os.environ:
                    reject('Configured Codex model credential is unavailable', 'inspection_incomplete')
                env[cred_name] = os.environ[cred_name]
                values['model_providers.devchat.env_key'] = cred_name
        elif clean_cfg.get('credential_env'):
            cred_name = clean_cfg['credential_env']
            if cred_name not in os.environ:
                reject('Configured Codex model credential is unavailable', 'inspection_incomplete')
            env['OPENAI_API_KEY'] = os.environ[cred_name]

        if exec_mode:
            command = [clean_cfg['executable'], 'exec']
            if clean_cfg.get('_resume_session_id'):
                command += ['resume', str(clean_cfg['_resume_session_id'])]
            command += ['--json', '--skip-git-repo-check', '--sandbox', 'danger-full-access']
            for key, value in values.items():
                command += ['-c', f'{key}={_toml_literal(value)}']
            command.append('-')
        else:
            command = [clean_cfg['executable'], 'app-server', '--listen', 'stdio://']
            for key, value in values.items():
                command += ['-c', f'{key}={_toml_literal(value)}']

        return AgentLaunchSpec(
            agent_name=self.name,
            command=command,
            env=env,
            cwd=cwd,
            private_home=home,
            private_read_paths=self.default_private_read_paths(clean_cfg),
            runtime_paths=self.runtime_paths(clean_cfg),
            model=str(clean_cfg.get('model') or ''),
            version=str(clean_cfg.get('version') or ''),
        )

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
        if len(launch_spec.command) >= 2 and launch_spec.command[1] == 'exec':
            return CodexExecDriver(
                process,
                launch_spec,
                config,
                saved_session_id=saved_session_id,
                on_event=on_event,
            )
        return CodexSessionDriver(
            process,
            launch_spec,
            config,
            saved_session_id=saved_session_id,
            on_event=on_event,
            on_approval=on_approval,
        )

    def run_compaction(
        self,
        config: dict[str, Any],
        *,
        home: Path,
        cwd: Path,
        session_id: str,
        launch_fn: Callable[..., Any],
    ) -> dict[str, Any]:
        sid = text(session_id, 256)
        launch_spec = self.prepare_launch(config, home=Path(home), cwd=Path(cwd), role='readonly')
        process = _invoke_launch_fn(launch_fn, launch_spec)
        limits = config.get('_limits') or _TransportLimits()
        transport = Transport(process, limits, acp=False)
        eff_cfg = dict(config)
        if launch_spec.env.get('DEMIFLOW_MODEL_TOKEN') and '_boundary' not in eff_cfg:
            eff_cfg['_boundary'] = {'token': launch_spec.env['DEMIFLOW_MODEL_TOKEN']}
        protocol = CodexCompactProtocol(transport, eff_cfg, {'root': str(cwd), 'readonly': True}, saved_session=sid)

        def _wait(key: str, timeout: float = 30.0) -> Any:
            until = time.monotonic() + timeout
            while True:
                if time.monotonic() > until:
                    raise TimeoutError('Codex compaction RPC acknowledgement timeout')
                transport.poll(0.05)
                resp = transport.take(key)
                if resp is not None:
                    return resp
                if transport.closed:
                    raise ConnectionError('Codex compaction process closed before acknowledgement')

        try:
            handshake = _wait(protocol.initialize(), timeout=40.0)
            cfg_key = protocol.initialized(handshake)
            protocol.verify_config(_wait(cfg_key, timeout=30.0))
            protocol.opened(_wait(protocol.open(), timeout=30.0))
            protocol.started(_wait(protocol.start(), timeout=30.0))

            deadline = time.monotonic() + float(config.get('_request_seconds', 180.0))
            completed = False
            while not completed:
                if time.monotonic() > deadline:
                    raise TimeoutError('Codex compaction timed out')
                transport.poll(0.05)
                while transport.events:
                    for kind, data in protocol.event(transport.pop()):
                        if kind == 'turn.completed':
                            if data['status'] != 'completed':
                                reject('Codex compaction turn failed: ' + str(data.get('error') or data['status']))
                            completed = True
                if transport.closed and not completed:
                    raise ConnectionError('Codex compaction connection lost before completion')
            if protocol.compaction_result is None:
                reject('Provider did not confirm a context compaction item')
            return protocol.compaction_result
        finally:
            try:
                transport.close()
            except Exception:
                pass
            if hasattr(process, 'poll') and process.poll() is None:
                try:
                    process.terminate()
                    process.wait(timeout=3)
                except Exception:
                    try:
                        process.kill()
                        process.wait(timeout=2)
                    except Exception:
                        pass

    def is_internal_helper_symlink(
        self,
        relative: Path,
        target: Path,
        executable: str | None,
    ) -> bool:
        return is_internal_helper_symlink(relative, target, executable)


__all__ = [
    'CodexAdapter',
    'CodexCompactProtocol',
    'CodexProtocol',
    'CodexSessionDriver',
    'READONLY_SYSTEM_INSTRUCTIONS',
    'is_internal_helper_symlink',
    'native_helper_link',
]
