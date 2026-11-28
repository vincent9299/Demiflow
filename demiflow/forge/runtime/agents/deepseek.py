"""DeepSeek Harness 0.2.1-rc.2 ACP adapter (`runtime.agents.deepseek`).

Encapsulates DeepSeek Harness ACP protocol driving, native streaming & metric
projection (`assets/deepseek_stream.cjs`), RPC model broker launch
(`assets/deepseek_model_broker.cjs`), sandboxed model proxy injection
(`assets/deepseek_model_proxy.cjs`), and native session compaction
(`assets/deepseek_compact.cjs`) for both `developer` and `readonly` roles.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import math
import os
from pathlib import Path
import time
from typing import Any, Callable

from demiflow.forge.io import read_file
from demiflow.forge.schema import ForgeError, reject, text
from demiflow.forge.wire import Transport, wire

from .contracts import (
    AgentAdapter,
    AgentCapabilities,
    AgentEvent,
    AgentLaunchSpec,
    AgentRole,
    AgentSessionDriver,
    AgentSettings,
    AgentTurnOutput,
)
from .versions import is_qualified

ASSETS_DIR: Path = Path(__file__).resolve().parent / 'assets'


def asset_path(name: str) -> Path:
    """Resolve a bundled runtime asset under `demiflow/forge/runtime/agents/assets/`."""
    if not isinstance(name, str) or not name or '/' in name or '\\' in name or name in {'.', '..'}:
        reject('Invalid agent runtime asset name', 'invalid_request')
    path = ASSETS_DIR / name
    if not path.is_file():
        reject(f'Missing agent runtime asset: {name}', 'inspection_incomplete')
    return path


METRIC_FORMAT = 'demiflow_native_metrics_v1'

READONLY_SYSTEM_INSTRUCTIONS = (
    '[READ-ONLY REVIEW MODE] You are running in read-only inspection/review mode. '
    'Use file reading, search, and read-only `demiflow forge context` commands to verify '
    'evidence on demand. Do not create, modify, or delete any files.'
)

DISABLED_PLUGINS = (
    'plugin-manager', 'tool-plugin-manager', 'config-editor', 'settings', 'hmr',
    'session-title-llm', 'goal', 'goal-round-driver', 'command-goal', 'tool-goal',
    'subagent', 'subagent-spawn-in-process', 'subagent-fork-in-process',
    'tool-subagent-control', 'tool-subagent-list-agents', 'tool-subagent', 'tool-subagent-fork',
    'workflow-ptc', 'tool-workflow', 'tool-jobs', 'tool-web', 'web-search-deepseek',
    'web-deepseek-api', 'web-fetch-http', 'deepseek-account', 'llm-deepseek-account',
    'credentials', 'authorization', 'tool-working-directory', 'tool-skill', 'skill-filesystem',
    'session-telemetry-otel',
)


@dataclass(frozen=True)
class _TransportLimits:
    frame_bytes: int = 1024 * 1024
    output_bytes: int = 16 * 1024 * 1024
    stderr_bytes: int = 256 * 1024


def _valid_metric_number(value: Any, *, count: bool = False) -> bool:
    return (
        (type(value) is int if count else type(value) in (int, float))
        and 0 <= value <= 2**53 - 1
        and math.isfinite(value)
    )


def validate_metric(value: Any) -> dict[str, Any]:
    """Validate fixed `demiflow_native_metrics_v1` numeric projection frames."""
    common = {'format', 'kind', 'event_sequence', 'native_turn'}
    fields = {
        'step_started': {'native_step'},
        'step_ended': {'native_step'},
        'retry_started': {'native_step'},
        'turn_ended': set(),
        'tool': {'call_id', 'duration_ms'},
        'model': {'native_step', 'attempt_id', 'message_id', 'usage', 'timing'},
        'attempt': {'native_step', 'attempt_id', 'usage'},
    }
    if (
        type(value) is not dict
        or value.get('format') != METRIC_FORMAT
        or value.get('kind') not in fields
        or set(value) != common | fields[value['kind']]
    ):
        reject('Invalid native metric fields', 'invalid_request')
    for key in ('event_sequence', 'native_turn', 'native_step'):
        if key in value and not _valid_metric_number(value[key], count=True):
            reject('Invalid native metric identity', 'invalid_request')
    for key in ('call_id', 'attempt_id', 'message_id'):
        if key in value and (type(value[key]) is not str or not value[key] or len(value[key].encode()) > 256):
            reject('Invalid native metric identity', 'invalid_request')
    if value['kind'] == 'tool' and not _valid_metric_number(value['duration_ms']):
        reject('Invalid native tool duration', 'invalid_request')
    if value['kind'] in {'model', 'attempt'}:
        usage = value['usage']
        required = {'inputTokens', 'outputTokens'}
        optional = {'totalTokens', 'cacheReadTokens', 'cacheWriteTokens'}
        if usage is not None and (
            type(usage) is not dict
            or not required <= usage.keys()
            or usage.keys() - required - optional
            or any(not _valid_metric_number(v, count=True) for v in usage.values())
        ):
            reject('Invalid native token usage', 'invalid_request')
        timing = value.get('timing', {})
        if (
            type(timing) is not dict
            or timing.keys() - {'llm_ms', 'ttft_ms', 'decode_ms'}
            or any(not _valid_metric_number(v) for v in timing.values())
        ):
            reject('Invalid native model timing', 'invalid_request')
    return value


def _extract_boundary(
    config: dict[str, Any],
    model_boundary: dict[str, Any] | None,
) -> tuple[dict[str, Any] | None, dict[str, Any], float | None]:
    if model_boundary is not None:
        if (
            not isinstance(model_boundary, dict)
            or not isinstance(model_boundary.get('token'), str)
            or len(model_boundary['token']) != 64
            or set(model_boundary) - {'token', 'request_seconds'}
        ):
            reject('Invalid fixed model channel')
        sanitized = {
            k: v for k, v in config.items()
            if k not in {'native_credentials', 'credential_env', 'base_url', 'inherit_proxy'}
        }
        req_secs = model_boundary.get('request_seconds')
        return {'token': model_boundary['token']}, sanitized, float(req_secs) if req_secs is not None else None
    boundary = config.get('_boundary')
    if boundary is not None:
        if (
            type(boundary) is not dict
            or set(boundary) != {'token'}
            or type(boundary['token']) is not str
            or len(boundary['token']) != 64
        ):
            reject('Invalid fixed model channel')
        if any(config.get(k) for k in ('native_credentials', 'credential_env', 'base_url', 'inherit_proxy')):
            reject('Restricted CLI configuration must not carry upstream authentication or endpoints')
    return boundary, dict(config), None


def _build_deepseek_launch(
    config: dict[str, Any],
    home: Path,
    root: Path | str,
    *,
    role: AgentRole = 'developer',
    project_python: Path | None = None,
    shim_bin: Path | None = None,
    model_boundary: dict[str, Any] | None = None,
    proxy_environment: dict[str, str] | None = None,
) -> tuple[list[str], dict[str, str]]:
    home = Path(home)
    root_str = str(root)
    dsh_home = home / 'dsh'

    if config.get('_compaction') and config.get('_model_broker'):
        reject('A provider process cannot combine compaction and model brokerage')

    boundary, clean_cfg, boundary_req_secs = _extract_boundary(config, model_boundary)

    if clean_cfg.get('_model_broker'):
        profile_name = 'devchat-model-broker'
    elif clean_cfg.get('_compaction'):
        profile_name = 'devchat-compact'
    elif role == 'readonly':
        profile_name = 'forge-readonly'
    else:
        profile_name = 'devchat'

    profile = dsh_home / 'profiles' / profile_name
    profile.mkdir(parents=True, mode=0o700, exist_ok=True)
    (home / 'tmp').mkdir(parents=True, mode=0o700, exist_ok=True)

    executable = Path(clean_cfg['executable']).resolve()
    package = executable.parent.parent if executable.name == 'bin.js' else None
    if package is not None:
        pkg_version = json.loads(read_file(package / 'package.json', 65536))['version']
        if 'version' in clean_cfg and pkg_version != clean_cfg['version']:
            reject('Harness package version differs from qualified version')

    manifest = {
        'name': 'demiflow-forge-acp',
        'private': True,
        'dsh': {'profile': {'bundles': ['@deepseek-ai/dsh-base', '@deepseek-ai/dsh-acp-app']}},
    }
    (profile / 'package.json').write_bytes(wire(manifest))

    enabled = {'credentials'} if clean_cfg.get('native_credentials') else set()
    route = clean_cfg.get('model_provider', 'deepseek-official')
    if route not in {'deepseek-official', 'deepseek-account'}:
        reject('Unsupported DeepSeek authentication route')
    if route == 'deepseek-account':
        if not clean_cfg.get('native_credentials') and not boundary:
            reject('DeepSeek account route requires an explicit native credential reference')
        if not boundary:
            enabled.update({'deepseek-account', 'llm-deepseek-account', 'authorization'})

    overlay: list[dict[str, Any]] = [
        {'id': name, 'disabled': True} for name in DISABLED_PLUGINS if name not in enabled
    ]
    req_seconds = (
        boundary_req_secs
        if boundary_req_secs is not None
        else clean_cfg.get('_request_seconds', 180)
    )
    model_time = (
        {'streamIdleTimeoutMs': req_seconds * 1000}
        if clean_cfg.get('_model_broker') and '_request_seconds' in clean_cfg
        else {}
    )
    if clean_cfg.get('native_credentials'):
        overlay.append(dict(id='credentials', config=dict(path=clean_cfg['native_credentials'], watch=False)))
    if route == 'deepseek-account' and model_time:
        overlay.append(
            dict(
                id='llm-deepseek-account',
                config=dict(reasoningEffort=clean_cfg.get('effort', 'high'), **model_time),
            )
        )
    overlay += [
        dict(id='acp', config=dict(provider=route, model=clean_cfg['model'], sessionListPageSize=20)),
        dict(id='sandbox-policy', config=dict(mode='danger-full-access', workspaceRoot=root_str)),
        dict(id='approval', config=dict(policy='ask')),
        dict(
            id='permission',
            config=dict(
                defaultPreset='trusted-local',
                presets={'trusted-local': dict(sandbox='danger-full-access', approval='ask')},
            ),
        ),
        dict(
            id='llm-deepseek',
            config=dict(
                reasoningEffort=clean_cfg.get('effort', 'high'),
                apiKeyEnv='DEEPSEEK_API_KEY',
                **model_time,
                **({'baseURL': clean_cfg['base_url']} if clean_cfg.get('base_url') else {}),
            ),
        ),
    ]

    if clean_cfg.get('_compaction'):
        overlay = [row for row in overlay if row.get('id') != 'acp']
        overlay += [
            dict(id='acp', disabled=True),
            dict(
                insert=[
                    dict(
                        id='demiflow-compaction',
                        name=str(asset_path('deepseek_compact.cjs')),
                        config=dict(cwd=root_str, provider=route, model=clean_cfg['model']),
                    )
                ]
            ),
        ]

    if clean_cfg.get('_model_broker'):
        overlay = [row for row in overlay if row.get('id') != 'acp']
        overlay += [
            dict(id='acp', disabled=True),
            dict(id='llm-retry', disabled=True),
            dict(
                insert=[
                    dict(
                        id='demiflow-model-broker',
                        name=str(asset_path('deepseek_model_broker.cjs')),
                        config=dict(
                            provider=route,
                            model=clean_cfg['model'],
                            reasoningEffort=clean_cfg.get('effort', 'high'),
                            requestSeconds=req_seconds,
                        ),
                    )
                ]
            ),
        ]

    if not any(clean_cfg.get(key) for key in ('_compaction', '_review', '_model_broker')):
        next(row for row in overlay if row.get('id') == 'acp')['inject'] = [
            'acpAppStartup',
            'demiflowAssistantStreamReady',
        ]
        overlay.append(
            dict(
                insert=[
                    dict(
                        id='demiflow-assistant-stream',
                        name=str(asset_path('deepseek_stream.cjs')),
                        config=dict(
                            cwd=root_str,
                            llmModule=(
                                str(package / 'node_modules/@deepseek-ai/dsh-llm/lib/index.js')
                                if package
                                else None
                            ),
                        ),
                    )
                ]
            )
        )

    if boundary is not None:
        if package is None:
            reject('Restricted model transport requires the pinned installed Harness')
        overlay += [
            dict(id='llm-deepseek', disabled=True),
            dict(
                insert=[
                    dict(
                        id='demiflow-model-proxy',
                        name=str(asset_path('deepseek_model_proxy.cjs')),
                        config=dict(
                            provider=route,
                            model=clean_cfg['model'],
                            token=boundary['token'],
                            reasoningEffort=clean_cfg.get('effort', 'high'),
                            requestSeconds=req_seconds,
                            llmModule=str(package / 'node_modules/@deepseek-ai/dsh-llm/lib/index.js'),
                        ),
                    )
                ]
            ),
        ]

    (profile / 'cordis.patch.yml').write_bytes(wire(overlay, 65536))

    env: dict[str, str] = dict(
        PATH=str(Path(clean_cfg.get('node', clean_cfg['executable'])).parent) + ':/usr/bin:/bin',
        HOME=str(home),
        DSH_HOME=str(dsh_home),
        TMPDIR=str(home / 'tmp'),
        LANG='C.UTF-8',
        DSH_PERMISSION_MODE='danger-full-access',
        OMP_NUM_THREADS='2',
        OPENBLAS_NUM_THREADS='2',
        DEMIFLOW_AGENT_ROLE=role,
    )
    if role == 'readonly':
        env['DEMIFLOW_READONLY'] = '1'

    if clean_cfg.get('credential_env'):
        cred_key = clean_cfg['credential_env']
        if cred_key not in os.environ:
            reject('Configured DeepSeek model credential is unavailable', 'inspection_incomplete')
        env['DEEPSEEK_API_KEY'] = os.environ[cred_key]

    eff_python = project_python or (
        Path(clean_cfg['_project_python']) if clean_cfg.get('_project_python') else None
    )
    if eff_python is not None:
        py_path = Path(eff_python)
        env['PATH'] = str(py_path.parent) + ':' + env['PATH']
        env['DEMIFLOW_PROJECT_PYTHON'] = str(py_path)

    eff_shim = shim_bin or (Path(clean_cfg['_shim_bin']) if clean_cfg.get('_shim_bin') else None)
    if eff_shim is not None:
        env['PATH'] = str(Path(eff_shim)) + ':' + env['PATH']

    if boundary is None:
        env.update(proxy_environment or {})
        if clean_cfg.get('inherit_proxy'):
            env['NODE_USE_ENV_PROXY'] = '1'

    command = [clean_cfg['executable'], '--profile', profile_name]
    if package is not None:
        node = clean_cfg.get('node')
        if not node or not Path(node).is_file():
            reject('Pinned Harness requires its installed Node executable')
        command = [
            str(node),
            '--require',
            str(asset_path('deepseek_stdio.cjs')),
            str(executable),
            '--profile',
            profile_name,
        ]
    return command, env


class DeepSeekProtocol:
    """Pure ACP JSON-RPC 2.0 state machine for DeepSeek Harness `0.2.1-rc.2`."""

    name = 'deepseek'
    acp = True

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
        self.prompt = ''
        self.prompt_key: str | None = None
        self.prompt_sent = False
        self.items: dict[str, dict[str, Any]] = {}
        self.acknowledged = False
        self.message_scope: str | None = None
        self.message_block = 0
        self.message_kind: tuple[str, str | None] | None = None
        self.stream_attempt: str | None = None
        self.stream_blocks: dict[int, str] = {}
        self.stream_count = 0
        self.stream_messages: set[str] = set()
        self.metrics_sequence = -1
        self._started_tools: set[str] = set()
        self._completed_tools: set[str] = set()

    def initialize(self) -> str:
        return self.transport.request(
            'initialize',
            dict(
                protocolVersion=1,
                clientCapabilities={},
                clientInfo=dict(name='demiflow-forge', version='1'),
            ),
        )

    def initialized(self, result: dict[str, Any]) -> None:
        if result.get('protocolVersion') != 1 or result.get('agentInfo', {}).get('name') != 'deepseek-harness-acp':
            reject('Unsupported Harness ACP handshake')
        capabilities = result.get('agentCapabilities', {}).get('sessionCapabilities', {})
        if any(k not in capabilities for k in ('resume', 'close')):
            reject('Harness lacks required lifecycle capability')
        return None

    def verify_config(self, result: dict[str, Any] | None = None) -> dict[str, Any]:
        return dict(
            profile='private_fixed_acp',
            filesystem='host_permissions',
            input_requests='unsupported',
            history_replay='unsupported',
        )

    def open(self, system_prompt: str = '') -> str:
        # Inject system/skill instructions only on a fresh session; resumed sessions retain theirs.
        self.prompt = '' if self.thread else system_prompt
        self.prompt_sent = bool(self.thread)
        self.acknowledged = False
        params: dict[str, Any] = dict(cwd=self.project['root'], mcpServers=[])
        if self.thread:
            params['sessionId'] = self.thread
        return self.transport.request('session/resume' if self.thread else 'session/new', params)

    def opened(self, result: dict[str, Any]) -> str:
        self.thread = result.get('sessionId', self.thread)
        if not self.thread:
            reject('ACP did not bind a session identity')
        model = next(
            (o.get('currentValue') for o in result.get('configOptions', []) if o.get('id') == 'model'),
            None,
        )
        expected = json.dumps(
            [self.config.get('model_provider', 'deepseek-official'), self.config['model']],
            separators=(',', ':'),
        )
        if model != expected:
            reject('ACP effective model differs from configured model')
        return self.thread

    def start(self, message: str, submission: str) -> str:
        scope = hashlib.sha256(wire([self.thread, text(submission, 512)])).hexdigest()[:32]
        if self.prompt and not self.prompt_sent:
            body = self.prompt + '\n\n' + message
            self.prompt_sent = True
        else:
            body = message
        self.prompt_key = self.transport.request(
            'session/prompt',
            dict(sessionId=self.thread, prompt=[dict(type='text', text=body)]),
        )
        self.turn = 'acp-interval:' + self.prompt_key
        self.message_scope = scope
        self.message_block = 0
        self.message_kind = None
        self.stream_attempt = None
        self.stream_blocks = {}
        self.stream_count = 0
        self.stream_messages.clear()
        self.metrics_sequence = -1
        self._started_tools.clear()
        self._completed_tools.clear()
        return self.prompt_key

    def interrupt(self) -> None:
        self.transport.send(dict(method='session/cancel', params=dict(sessionId=self.thread)))

    def close_request(self) -> str:
        return self.transport.request('session/close', dict(sessionId=self.thread))

    def completion(self, response: dict[str, Any]) -> dict[str, Any]:
        stop = response.get('stopReason')
        status = (
            'cancelled'
            if stop == 'cancelled'
            else 'completed'
            if stop in {'end_turn', 'stop_sequence'}
            else 'failed'
        )
        return dict(status=status, stop_reason=stop)

    def event(self, event: dict[str, Any]) -> list[tuple[str, dict[str, Any]]]:
        method, params = event.get('method'), event.get('params', {})
        if params.get('sessionId') != self.thread:
            reject('ACP session identity mismatch')
        if method == 'session/request_permission':
            call = params.get('toolCall', {})
            item = self.items.get(call.get('toolCallId'))
            # A bare toolCallId without observed rawInput is not meaningful permission context.
            allowed = bool(item and item.get('rawInput'))
            if allowed and self.project.get('readonly') and item.get('kind') in {'edit', 'delete', 'move'}:
                allowed = False
            return [(
                'approval.requested',
                dict(
                    request_id=str(event['id']),
                    rpc_id=event['id'],
                    method=method,
                    kind='tool',
                    tool=dict(title=item.get('title') or item.get('kind'), arguments=item.get('rawInput')) if item else None,
                    params=dict(params, known_tool=item),
                    allow_once=allowed,
                ),
            )]
        if 'id' in event:
            reject('Unsupported ACP server request')
        if method == 'demiflow/steer-result':
            if params.get('promptId') != self.prompt_key or params.get('status') not in ('accepted', 'missed', 'unknown'):
                reject('Invalid steering acknowledgement')
            return [('item.updated', dict(type='steer.result', submission=params['submission'], status=params['status']))]
        if method == 'demiflow/metrics':
            if not self.message_scope or set(params) != {'sessionId', 'metrics'}:
                reject('Invalid native metric scope')
            metric = validate_metric(params['metrics'])
            if metric['event_sequence'] <= self.metrics_sequence:
                return []
            self.metrics_sequence = metric['event_sequence']
            return [('usage.observed', metric)]
        if method == 'demiflow/assistant-stream':
            return self._stream(params)
        if method != 'session/update':
            return []
        update = params.get('update', {})
        kind = update.get('sessionUpdate')
        if kind in {'agent_message_chunk', 'agent_thought_chunk'}:
            if type(update.get('messageId')) is str and update['messageId'] in self.stream_messages:
                return []
            content = update.get('content', {})
            if content.get('type') != 'text':
                reject('Only text development messages are supported')
            if type(content.get('text')) is not str:
                reject('Invalid ACP message text')
            message_id = update.get('messageId')
            if message_id is not None:
                text(message_id, 512)
            marker = (kind, message_id)
            if marker != self.message_kind:
                self.message_block += 1
                self.message_kind = marker
            channel = 'process' if kind == 'agent_thought_chunk' else 'answer'
            return [(
                'message.delta',
                dict(
                    item_id=f'acp:{self.message_scope}:{self.message_block}',
                    text=content['text'],
                    channel=channel,
                ),
            )]
        if kind in {'tool_call', 'tool_call_update'}:
            self.message_kind = None
            key = update['toolCallId']
            if len(self.items) >= 512 and key not in self.items:
                self.items.pop(next(iter(self.items)))
            item = {**self.items.get(key, {}), **update}

            def _clip(value: Any, max_str: int = 2048, depth: int = 0) -> Any:
                if depth > 6:
                    return '…'
                if isinstance(value, str):
                    if len(value) > max_str:
                        return value[:max_str] + f'… ({len(value)} chars)'
                    return value
                if isinstance(value, list):
                    return [_clip(v, max_str, depth + 1) for v in value[:32]]
                if isinstance(value, dict):
                    return {str(k)[:128]: _clip(v, max_str, depth + 1) for k, v in list(value.items())[:32]}
                return value

            remembered = {
                k: _clip(v, 1024)
                for k, v in item.items()
                if k in {'toolCallId', 'title', 'rawInput', 'kind', 'locations'}
            }
            try:
                wire(remembered, 16384)
            except Exception:
                remembered = {
                    k: _clip(v, 256)
                    for k, v in item.items()
                    if k in {'toolCallId', 'title', 'kind'}
                }
            self.items[key] = remembered
            payload = dict(
                id=key,
                type='tool',
                **{
                    k: _clip(v, 4096)
                    for k, v in item.items()
                    if k in {'title', 'status', 'rawInput', 'locations', 'content', 'kind'}
                },
            )
            try:
                wire(payload, 49152)
            except Exception:
                payload = dict(
                    id=key,
                    type='tool',
                    title=_clip(item.get('title'), 256),
                    status=item.get('status'),
                    rawInput=_clip(item.get('rawInput'), 512),
                )
            events: list[tuple[str, dict[str, Any]]] = []
            if key not in self._started_tools:
                self._started_tools.add(key)
                events.append(('tool.started', payload))
            events.append(('item.updated', payload))
            if item.get('status') in {'completed', 'failed'} and key not in self._completed_tools:
                self._completed_tools.add(key)
                events.append(('tool.completed', payload))
                if item.get('status') == 'completed' and item.get('kind') in {'edit', 'write', 'delete', 'move'}:
                    locs = item.get('locations') or []
                    paths = [
                        loc.get('path', '')
                        for loc in locs
                        if isinstance(loc, dict) and isinstance(loc.get('path'), str) and loc.get('path')
                    ]
                    if paths:
                        events.append(('file.changed', dict(id=key, paths=paths, status='completed')))
            return events
        if kind == 'usage_update':
            return [('usage.observed', {k: v for k, v in update.items() if k != 'sessionUpdate'})]
        return []

    def _stream(self, params: dict[str, Any]) -> list[tuple[str, dict[str, Any]]]:
        """Normalize fixed `deepseek_stream.cjs` public text projection frames."""
        phase = params.get('phase')
        if phase == 'error':
            reject('Native public stream exceeded its protocol or resource boundary', 'resource_limit')
        if not self.message_scope:
            reject('Native stream arrived outside a submitted prompt')
        attempt = text(params.get('attemptId'), 256)
        if phase == 'start':
            if set(params) != {'sessionId', 'phase', 'attemptId'} or self.stream_attempt is not None:
                reject('Invalid native assistant attempt boundary')
            self.stream_count += 1
            self.stream_attempt = attempt
            self.stream_blocks = {}
            return []
        if attempt != self.stream_attempt:
            reject('Native assistant attempt identity mismatch')
        if phase == 'settled':
            if set(params) - {'sessionId', 'phase', 'attemptId', 'messageId', 'status'} or params.get('status') not in {
                'complete',
                'incomplete',
            }:
                reject('Invalid native assistant settlement')
            if 'messageId' in params:
                self.stream_messages.add(text(params['messageId'], 256))
                if len(self.stream_messages) > 1024:
                    self.stream_messages.pop()
            self.stream_attempt = None
            self.stream_blocks = {}
            return []
        expected = {'sessionId', 'phase', 'attemptId', 'blockIndex', 'channel', 'text'}
        if phase == 'completed':
            expected |= {'status', 'interrupted'}
        if phase not in {'delta', 'completed'} or set(params) != expected:
            reject('Unknown native public stream projection')
        index = params['blockIndex']
        channel = params['channel']
        content = params['text']
        if (
            type(index) is not int
            or not 0 <= index < 65536
            or channel not in {'answer', 'process'}
            or type(content) is not str
            or len(content.encode()) > 128 * 1024
        ):
            reject('Invalid native public text block')
        if index in self.stream_blocks and self.stream_blocks[index] != channel:
            reject('Native assistant block channel changed')
        self.stream_blocks[index] = channel
        if len(self.stream_blocks) > 64:
            reject('Native assistant block budget exceeded', 'resource_limit')
        data: dict[str, Any] = dict(
            item_id=f'dsh:{self.message_scope}:{attempt}:{index}',
            text=content,
            channel=channel,
        )
        if phase == 'completed':
            if (
                params['status'] not in {'streaming', 'complete', 'incomplete'}
                or type(params['interrupted']) is not bool
                or params['interrupted'] != (params['status'] == 'incomplete')
            ):
                reject('Invalid native assistant completion state')
            data.update(status=params['status'], interrupted=params['interrupted'])
        return [('message.delta' if phase == 'delta' else 'message.completed', data)]

    @staticmethod
    def answer(request: dict[str, Any], decision: Any) -> dict[str, Any]:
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
            reject('ACP expects an explicit permission decision')
        if normalized == 'allow_once' and not request['allow_once']:
            reject('ACP tool arguments are not known or violate role; permission denied')
        options = request['params'].get('options', [])
        kind = 'allow_once' if normalized == 'allow_once' else 'reject_once'
        choice = next((o for o in options if o.get('kind') == kind), None)
        if choice is None:
            return dict(outcome=dict(outcome='cancelled'))
        return dict(outcome=dict(outcome='selected', optionId=choice['optionId']))


class DeepSeekCompactProtocol(DeepSeekProtocol):
    """Native DeepSeek Harness compaction service protocol (`deepseek_compact.cjs`)."""

    def __init__(
        self,
        transport: Any,
        config: dict[str, Any],
        project: dict[str, Any],
        saved_session: str | None = None,
    ) -> None:
        super().__init__(transport, config, project, saved_session)
        self.compaction_result: dict[str, Any] | None = None

    def initialized(self, result: dict[str, Any]) -> None:
        if (
            result.get('protocolVersion') != 1
            or result.get('agentInfo', {}).get('name') != 'demiflow-deepseek-compaction'
        ):
            reject('Unsupported native compaction handshake')
        return None

    def open(self, system_prompt: str = '') -> str:
        if not self.thread:
            reject('Compaction requires an existing provider session')
        return self.transport.request('session/resume', dict(sessionId=self.thread, cwd=self.project['root']))

    def start(self, message: str = '', submission: str = '') -> str:
        self.prompt_key = self.transport.request('session/compact', dict(sessionId=self.thread))
        self.turn = 'acp-interval:' + self.prompt_key
        return self.prompt_key

    def completion(self, response: dict[str, Any]) -> dict[str, Any]:
        if response.get('status') not in {'compacted', 'noop'}:
            reject('Native compaction was not confirmed')
        wire(response, 4096)
        self.compaction_result = dict(
            response,
            agent='deepseek',
            provider='deepseek',
            session_id=self.thread,
        )
        return dict(status='completed')


_TURN_ACTIVITY = frozenset({'message.delta', 'message.completed', 'item.updated', 'tool.started', 'tool.completed', 'file.changed'})


class DeepSeekSessionDriver(AgentSessionDriver):
    """`AgentSessionDriver` wrapping `DeepSeekProtocol` over an ACP `Transport`."""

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
        self._role: AgentRole = (
            'readonly' if launch_spec.env.get('DEMIFLOW_AGENT_ROLE') == 'readonly' else 'developer'
        )
        limits = config.get('_limits') or _TransportLimits()
        if hasattr(process, 'request') and hasattr(process, 'send') and hasattr(process, 'poll'):
            self._transport = process
            self._owns_transport = False
        else:
            self._transport = Transport(process, limits, acp=True)
            self._owns_transport = True

        project_scope = dict(config.get('_project_scope') or {})
        project_scope['root'] = str(launch_spec.cwd)
        if self._role == 'readonly':
            project_scope['readonly'] = True

        self._protocol = DeepSeekProtocol(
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
                raise TimeoutError('DeepSeek ACP RPC exceeded turn deadline')
            if time.monotonic() > until:
                raise TimeoutError('DeepSeek ACP RPC acknowledgement timeout')
            self._transport.poll(0.05)
            response = self._transport.take(key)
            if response is not None:
                return response
            if self._transport.closed:
                stderr_tail = bytes(getattr(self._transport, 'stderr', b'')).decode('utf-8', 'replace').strip()[-400:]
                detail = 'DeepSeek ACP stdout closed before acknowledgement'
                if stderr_tail:
                    detail += ': ' + ' '.join(stderr_tail.splitlines()[-3:])[:320]
                raise ConnectionError(detail)

    def _initial_system_prompt(self) -> str:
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
            self._protocol.initialized(handshake)
            self._protocol.verify_config({})
            self._initialized = True
        if not self._opened or saved_session_id is not None:
            open_key = self._protocol.open(self._initial_system_prompt())
            session_id = self._protocol.opened(self._wait_rpc(open_key, timeout=30.0))
            self._opened = True
            self._emit(
                'session.started',
                {
                    'session_id': session_id,
                    'agent': 'deepseek',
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
            reject(f'Unknown or already resolved ACP permission request: {request_id!r}', 'invalid_request')
        reply_body = DeepSeekProtocol.answer(pending, decision)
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
        if self._config.get('manual_approval'):
            return
        self.respond_approval(req_id, {'allow': bool(payload['allow_once'])})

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

        answer_blocks: dict[str, str] = {}
        block_interrupted: dict[str, bool] = {}
        changed_files: list[str] = []
        latest_usage: dict[str, Any] = {}
        completed = False
        accepted = False
        outcome: dict[str, Any] = {'status': 'failed'}

        while not completed:
            if check_cancel is not None:
                try:
                    check_cancel()
                except BaseException:
                    self.cancel()
                    raise
            if deadline is not None and time.time() >= deadline:
                self.cancel()
                raise TimeoutError('DeepSeek turn exceeded its deadline')

            self._transport.poll(0.05)
            while self._transport.events:
                raw_event = self._transport.pop()
                for kind, data in self._protocol.event(raw_event):
                    if not accepted and kind in _TURN_ACTIVITY:
                        # The prompt's first message or tool activity is the provider's acceptance of the turn.
                        accepted = True
                        self._emit('turn.started', {'turn_id': self._protocol.turn})
                    if kind == 'approval.requested':
                        if not self._cancel_requested:
                            self._dispatch_approval(data)
                        continue
                    if kind == 'message.delta':
                        if data.get('channel') == 'answer':
                            iid = data['item_id']
                            answer_blocks[iid] = answer_blocks.get(iid, '') + data['text']
                            block_interrupted.setdefault(iid, False)
                        self._emit(kind, data)
                        continue
                    if kind == 'message.completed':
                        if data.get('channel') == 'answer':
                            iid = data['item_id']
                            answer_blocks[iid] = data['text']
                            block_interrupted[iid] = bool(data.get('interrupted', False))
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
                    self._emit(kind, data)

            if start_key in self._transport.responses:
                resp = self._transport.take(start_key)
                outcome = self._protocol.completion(resp)
                completed = True
                break

            if self._transport.closed and not completed:
                rc = self._process.poll() if hasattr(self._process, 'poll') else None
                stderr_tail = bytes(getattr(self._transport, 'stderr', b'')).decode('utf-8', 'replace').strip()[-400:]
                detail = 'DeepSeek ACP connection lost'
                if rc is not None:
                    detail += f' (exit={rc})'
                if stderr_tail:
                    detail += ': ' + ' '.join(stderr_tail.splitlines()[-3:])[:320]
                raise ConnectionError(detail)

        status = outcome['status']
        interrupted = bool(self._cancel_requested or status == 'cancelled')
        mapped_status = 'interrupted' if interrupted else status
        self._emit(
            'turn.completed',
            {
                'session_id': self._protocol.thread,
                'status': mapped_status,
                'stop_reason': outcome.get('stop_reason'),
            },
        )
        self._protocol.turn = None

        if not interrupted:
            settled = [txt for iid, txt in answer_blocks.items() if txt and not block_interrupted.get(iid, False)]
            output_text = '\n'.join(settled) if settled else '\n'.join(txt for txt in answer_blocks.values() if txt)
        else:
            output_text = '\n'.join(txt for txt in answer_blocks.values() if txt)

        if status == 'failed' and not interrupted:
            raise ForgeError(
                f"DeepSeek turn ended abnormally (stopReason={outcome.get('stop_reason')!r})",
                code='operation_failed',
            )

        return AgentTurnOutput(
            session_id=self._protocol.thread,
            output_text=output_text,
            changed_files=tuple(changed_files),
            usage=latest_usage,
            interrupted=interrupted,
            raw_result=outcome,
        )

    def cancel(self) -> None:
        self._cancel_requested = True
        if self._protocol.thread and not self._transport.closed:
            try:
                self._protocol.interrupt()
            except Exception:
                pass

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._protocol.thread and self._opened and not self._transport.closed:
            try:
                close_key = self._protocol.close_request()
                until = time.monotonic() + 2.0
                while time.monotonic() < until and close_key not in self._transport.responses and not self._transport.closed:
                    self._transport.poll(0.05)
                if close_key in self._transport.responses:
                    self._transport.take(close_key)
            except Exception:
                pass
        if self._owns_transport:
            try:
                self._transport.close()
            except Exception:
                pass


class DeepSeekAdapter(AgentAdapter):
    """Pluggable `AgentAdapter` for DeepSeek Harness (`0.2.1-rc.2` ACP)."""

    name = 'deepseek'
    capabilities = AgentCapabilities(
        supports_resume=True,
        supports_compact=True,
        supports_pre_tool_approval=False,
        supports_steer=False,
        uses_rpc_model_broker=True,
    )
    settings = AgentSettings(
        label='DeepSeek',
        efforts=('off', 'low', 'high', 'max'),
        default_base_url='https://api.deepseek.com',
        api_key_route='deepseek-official',
    )

    def default_private_read_paths(self, config: dict[str, Any] | None = None) -> tuple[Path, ...]:
        dsh_home = Path(os.environ.get('DSH_HOME') or (Path.home() / '.dsh')).absolute()
        paths: list[Path] = [dsh_home / '.credentials.yaml', dsh_home / 'profiles']
        if config and config.get('native_credentials'):
            cred = Path(config['native_credentials']).absolute()
            if cred not in paths:
                paths.append(cred)
        return tuple(paths)

    def runtime_paths(self, config: dict[str, Any]) -> tuple[Path, ...]:
        paths: list[Path] = [ASSETS_DIR]
        raw_exe = config.get('executable')
        if isinstance(raw_exe, str) and raw_exe:
            exe = Path(raw_exe).resolve()
            if exe.exists():
                pkg = exe.parent.parent if exe.name == 'bin.js' or exe.suffix == '.js' else exe
                if pkg != Path('/') and pkg not in paths:
                    paths.append(pkg)
        raw_node = config.get('node')
        if isinstance(raw_node, str) and raw_node:
            node = Path(raw_node).resolve()
            if node.exists():
                if node not in paths:
                    paths.append(node)
                if node.parent != Path('/') and node.parent not in paths:
                    paths.append(node.parent)
        return tuple(paths)

    def validate_installation(self, config: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(config, dict):
            reject('DeepSeek configuration must be a mapping', 'invalid_request')
        for key in ('executable', 'version', 'model'):
            if not isinstance(config.get(key), str) or not config[key].strip():
                reject(f'DeepSeek configuration requires non-empty {key}', 'invalid_request')
        exe = Path(config['executable'])
        if not exe.is_absolute() or not exe.is_file():
            reject('DeepSeek executable must be an installed absolute path', 'inspection_incomplete')
        if not is_qualified(self.name, config['version']):
            reject('DeepSeek version has not been qualified', 'inspection_incomplete')
        text(config['model'], 128)
        route = config.get('model_provider', 'deepseek-official')
        if route not in {'deepseek-official', 'deepseek-account'}:
            reject('Unsupported DeepSeek authentication route', 'invalid_request')
        effort = config.get('effort', 'high')
        if effort not in self.settings.efforts:
            reject('Unsupported DeepSeek reasoning effort', 'invalid_request')

        resolved_exe = exe.resolve()
        if resolved_exe.name == 'bin.js':
            node = config.get('node')
            if not isinstance(node, str) or not Path(node).is_absolute() or not Path(node).is_file():
                reject('Pinned DeepSeek Harness requires an installed absolute Node executable', 'inspection_incomplete')
            pkg_json = json.loads(read_file(resolved_exe.parent.parent / 'package.json', 65536))
            if pkg_json.get('version') != config['version']:
                reject('Harness package version differs from qualified version', 'inspection_incomplete')

        if config.get('native_credentials'):
            if config.get('credential_env'):
                reject('Native credentials require one explicit DeepSeek authentication source', 'invalid_request')
            cred = Path(text(config['native_credentials'], 2048))
            if not cred.is_absolute() or cred != cred.resolve(strict=True):
                reject('Native credential reference must be a physical absolute path', 'invalid_request')
            info = cred.stat()
            if not cred.is_file() or info.st_mode & 0o077 or info.st_size > 65536:
                reject('Native credential reference must be a private bounded file', 'invalid_request')

        return {
            'agent': self.name,
            'executable': str(resolved_exe),
            'version': config['version'],
            'model': config['model'],
            'model_provider': route,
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
        proxy_environment: dict[str, str] | None = None,
    ) -> AgentLaunchSpec:
        if role not in ('developer', 'readonly'):
            reject('Unsupported agent role', 'invalid_request')
        if not isinstance(config.get('executable'), str) or not config['executable']:
            reject('DeepSeek configuration requires executable', 'invalid_request')
        text(config.get('model'), 128)
        if 'version' in config and config['version'] is not None and not is_qualified(self.name, config['version']):
            reject('DeepSeek version has not been qualified', 'inspection_incomplete')

        home = Path(home)
        cwd = Path(cwd)
        command, env = _build_deepseek_launch(
            config,
            home,
            cwd,
            role=role,
            project_python=project_python,
            shim_bin=shim_bin,
            model_boundary=model_boundary,
            proxy_environment=proxy_environment,
        )
        _, clean_cfg, _ = _extract_boundary(config, model_boundary)
        return AgentLaunchSpec(
            agent_name=self.name,
            command=command,
            env=env,
            cwd=cwd,
            private_home=home,
            private_read_paths=self.default_private_read_paths(clean_cfg),
            runtime_paths=self.runtime_paths(clean_cfg),
            model=clean_cfg['model'],
            version=str(clean_cfg.get('version', '')),
        )

    def launch_model_broker(
        self,
        config: dict[str, Any],
        home: Path,
        root: Path,
        *,
        proxy_environment: dict[str, str] | None = None,
    ) -> tuple[list[str], dict[str, str]]:
        """Launch the RPC model broker process (`deepseek_model_broker.cjs`) behind the fixed model channel."""
        broker_cfg = dict(config, _model_broker=True)
        return _build_deepseek_launch(broker_cfg, Path(home), Path(root), role='developer',
                                      proxy_environment=proxy_environment)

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
        return DeepSeekSessionDriver(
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
        proxy_environment: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        sid = text(session_id, 256)
        compact_cfg = dict(config, _compaction=True)
        launch_spec = self.prepare_launch(compact_cfg, home=Path(home), cwd=Path(cwd), role='readonly',
                                          proxy_environment=proxy_environment)
        process = launch_fn(launch_spec.command, launch_spec.env, launch_spec.cwd)
        limits = config.get('_limits') or _TransportLimits()
        transport = Transport(process, limits, acp=True)
        protocol = DeepSeekCompactProtocol(transport, compact_cfg, {'root': str(cwd), 'readonly': True}, saved_session=sid)

        def _wait(key: str, timeout: float = 30.0) -> Any:
            until = time.monotonic() + timeout
            while True:
                if time.monotonic() > until:
                    raise TimeoutError('DeepSeek compaction RPC acknowledgement timeout')
                transport.poll(0.05)
                resp = transport.take(key)
                if resp is not None:
                    return resp
                if transport.closed:
                    raise ConnectionError('DeepSeek compaction process closed before acknowledgement')

        try:
            handshake = _wait(protocol.initialize(), timeout=40.0)
            protocol.initialized(handshake)
            protocol.opened(_wait(protocol.open(), timeout=30.0))
            start_key = protocol.start()

            deadline = time.monotonic() + float(config.get('_request_seconds', 180.0))
            while start_key not in transport.responses:
                if time.monotonic() > deadline:
                    raise TimeoutError('DeepSeek compaction timed out')
                transport.poll(0.05)
                while transport.events:
                    protocol.event(transport.pop())
                if transport.closed and start_key not in transport.responses:
                    raise ConnectionError('DeepSeek compaction connection lost before completion')

            protocol.completion(transport.take(start_key))
            try:
                close_key = protocol.close_request()
                _wait(close_key, timeout=2.0)
            except Exception:
                pass
            if protocol.compaction_result is None:
                reject('Native compaction was not confirmed')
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


__all__ = [
    'ASSETS_DIR',
    'DISABLED_PLUGINS',
    'DeepSeekAdapter',
    'DeepSeekCompactProtocol',
    'DeepSeekProtocol',
    'DeepSeekSessionDriver',
    'METRIC_FORMAT',
    'READONLY_SYSTEM_INSTRUCTIONS',
    'asset_path',
    'validate_metric',
]
