"""Development invariants with small resource budgets and protocol fixtures."""
from __future__ import annotations

import ctypes
import json
import os
from pathlib import Path
import select
import signal
import socket
import subprocess
import sys
import threading
import time
from typing import Any


def _subreaper_shim_main() -> None:
    """Dedicated subreaper wrapper used only in Stage-1 standalone tests when `runtime.session` is unmerged."""
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from demiflow.resources.process_observation import drain_owned, signal_owned

    parent_watch_fd = int(sys.argv[1])
    cmd = sys.argv[2:]
    ctypes.CDLL(None, use_errno=True).prctl(36, 1, 0, 0, 0)
    os.set_blocking(parent_watch_fd, False)
    child = subprocess.Popen(
        cmd,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        start_new_session=True,
    )

    stopping = [False]

    def _on_sig(*_a):
        stopping[0] = True

    signal.signal(signal.SIGTERM, _on_sig)
    signal.signal(signal.SIGINT, _on_sig)

    def _pump_stdin():
        try:
            while not stopping[0]:
                data = os.read(0, 16384)
                if not data:
                    if child.stdin:
                        child.stdin.close()
                    break
                if child.stdin:
                    child.stdin.write(data)
                    child.stdin.flush()
        except OSError:
            pass

    threading.Thread(target=_pump_stdin, daemon=True).start()

    try:
        fds = [f for f in (child.stdout, child.stderr, parent_watch_fd) if f is not None]
        while fds and not stopping[0]:
            ready, _, _ = select.select(fds, [], [], 0.05)
            for item in ready:
                if item == parent_watch_fd:
                    try:
                        b = os.read(parent_watch_fd, 64)
                    except BlockingIOError:
                        continue
                    except OSError:
                        b = b''
                    if b == b'':
                        stopping[0] = True
                        break
                    continue
                fd_num = item.fileno()
                chunk = os.read(fd_num, 16384)
                if not chunk:
                    fds.remove(item)
                    continue
                target_out = 1 if item is child.stdout else 2
                os.write(target_out, chunk)
            if child.poll() is not None and not ready:
                for stream, out_fd in ((child.stdout, 1), (child.stderr, 2)):
                    if stream in fds:
                        while True:
                            rem = os.read(stream.fileno(), 16384)
                            if not rem:
                                break
                            os.write(out_fd, rem)
                break
    finally:
        rc = child.poll()
        signal_owned(os.getpid(), signal.SIGKILL)
        drain_owned(child, timeout_s=5)
        sys.exit(0 if (rc == 0 and not stopping[0]) else (rc if rc is not None and rc != 0 else 1))


if __name__ == '__main__' and len(sys.argv) >= 3 and sys.argv[1].isdigit():
    _subreaper_shim_main()


import pytest

from demiflow.forge.runtime.sandbox.transport import decode
from demiflow.forge.schema import ForgeError
from demiflow.workbench.conversations.common import root_identity
from demiflow.workbench.conversations.policy import Deployment, Limits
from demiflow.workbench.conversations.service import Service, connect
from demiflow.workbench.conversations.store import Store, finished


def install_stage1_runtime_if_needed() -> None:
    """Attach Stage-1 `runtime.session` facade helpers ONLY when `runtime.session.open_session` is unmerged."""
    from demiflow.forge.runtime import session as session_pkg
    from demiflow.forge.runtime.session.contracts import (
        AgentEvent,
        ManagedSession,
        SessionCallbacks,
        SessionOptions,
        TurnResult,
    )

    if getattr(session_pkg.open_session, '__module__', '') != 'demiflow.forge.runtime.session':
        return

    fixture_specs: dict[str, dict[str, Any]] = {
        'codex': {
            'version': '0.164.0',
            'capabilities': {
                'supports_resume': True,
                'supports_compact': True,
                'supports_pre_tool_approval': True,
                'supports_steer': True,
                'uses_rpc_model_broker': False,
            },
        },
        'deepseek': {
            'version': '0.2.1-rc.2',
            'capabilities': {
                'supports_resume': True,
                'supports_compact': True,
                'supports_pre_tool_approval': False,
                'supports_steer': False,
                'uses_rpc_model_broker': True,
            },
        },
    }

    def _list_session_agents() -> tuple[str, ...]:
        return tuple(sorted(fixture_specs))

    def _resolve_session_agent(providers_config: dict[str, dict[str, Any]] | None = None) -> str:
        if providers_config:
            for name in providers_config:
                if name in fixture_specs:
                    return name
        return next(iter(fixture_specs))

    def _validate_session_agent(name: str, config: dict[str, Any]) -> dict[str, Any]:
        spec = fixture_specs.get(name)
        if spec is None:
            raise ForgeError(f'Unknown Coding Agent adapter: {name!r}', code='invalid_request')
        exe = Path(str(config.get('executable') or ''))
        if not exe.is_absolute() or not exe.is_file():
            raise ForgeError('Provider executable must be an installed absolute path')
        ver = config.get('version')
        if ver is not None and ver != spec['version']:
            raise ForgeError('Provider version has not been qualified')
        return {'executable': str(exe), 'version': ver or spec['version']}

    def _session_agent_capabilities(name: str) -> dict[str, Any] | None:
        spec = fixture_specs.get(name)
        return dict(spec['capabilities']) if spec else None

    class _Stage1ManagedSession(ManagedSession):
        def __init__(self, options: SessionOptions, callbacks: SessionCallbacks | None = None):
            self._options = options
            self._callbacks = callbacks
            self._bridge_handlers = dict(options.bridge_handlers or {})
            self._agent = options.agent or _resolve_session_agent(options.providers_config)
            self._session_id: str | None = options.resume_session_id
            self._turn_id: str | None = None
            self._closed = False
            self._cancelled = False
            self._rpc_seq = 0
            self._lock = threading.Lock()
            self._pending_responses: dict[Any, dict[str, Any]] = {}
            self._events: list[dict[str, Any]] = []
            self._rx_wakeup = threading.Event()
            self._parent_sock: socket.socket | None = None
            self._process: subprocess.Popen[bytes] | None = None
            self._one_shot_cli = False

            cfg = dict(options.agent_config or (options.providers_config or {}).get(self._agent) or {})
            self._cfg = cfg
            self._model = str(cfg.get('model') or 'fixture')
            exe = str(cfg['executable'])
            home_dir = Path(
                cfg.get('_session_home')
                or (options.author_sandbox_spec.private_home if options.author_sandbox_spec is not None else None)
                or (Path(options.project_root).parent / f'.stage1-home-{os.getpid()}-{id(self)}')
            )
            home_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
            self._home_dir = home_dir

            # Check if this is a one-shot CLI reviewer/author script (`cli_project`) vs persistent RPC fixture.
            exe_text = ''
            try:
                exe_text = Path(exe).read_text(encoding='utf-8', errors='ignore')[:4096]
            except OSError:
                pass
            if options.role == 'readonly' or ('sys.stdin.read()' in exe_text and 'for line in sys.stdin' not in exe_text):
                self._one_shot_cli = True
                return

            if self._agent == 'codex':
                inner_cmd = [exe, 'app-server', '--listen', 'stdio://']
            else:
                inner_cmd = [exe, '--profile', 'devchat']

            env = dict(os.environ)
            env.update(options.extra_env or {})
            env['HOME'] = str(home_dir)
            parent_sock, child_sock = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
            self._parent_sock = parent_sock
            try:
                if options.mode == 'restricted' and options.author_sandbox_spec is not None:
                    from demiflow.forge.runtime.sandbox import launch_sandbox
                    self._process = launch_sandbox(
                        inner_cmd,
                        spec=options.author_sandbox_spec,
                        env=env,
                        cwd=str(options.project_root),
                        stdin=subprocess.PIPE,
                    )
                else:
                    shim_cmd = [
                        sys.executable, '-I', '-B', str(Path(__file__).resolve()),
                        str(child_sock.fileno()), *inner_cmd,
                    ]
                    self._process = subprocess.Popen(
                        shim_cmd,
                        cwd=str(options.project_root),
                        env={**env, 'PYTHONPATH': str(Path(__file__).resolve().parents[1])},
                        stdin=subprocess.PIPE,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE,
                        pass_fds=(child_sock.fileno(),),
                        start_new_session=True,
                    )
            finally:
                child_sock.close()

            threading.Thread(target=self._reader_loop, daemon=True).start()
            self._handshake()

        @property
        def supervisor_pid(self) -> int | None:
            return self._process.pid if self._process is not None else None

        @property
        def process(self):
            return self._process

        @property
        def session_id(self) -> str | None:
            return self._session_id

        @property
        def agent_name(self) -> str:
            return self._agent

        @property
        def sandbox_spec(self) -> Any:
            return self._options.author_sandbox_spec

        @property
        def compatibility_fingerprint(self) -> str:
            return f'{self._options.project_root}:{self._options.role}:{self._options.mode}:{self._agent}:{self._options.project_python}'

        def _reader_loop(self) -> None:
            proc = self._process
            if proc is None or proc.stdout is None:
                return
            try:
                for raw in proc.stdout:
                    line = raw.decode('utf-8', 'replace').strip()
                    if not line:
                        continue
                    try:
                        msg = json.loads(line)
                    except ValueError:
                        continue
                    with self._lock:
                        if 'id' in msg and ('result' in msg or 'error' in msg) and 'method' not in msg:
                            self._pending_responses[msg['id']] = msg
                        else:
                            self._events.append(msg)
                    self._rx_wakeup.set()
            except Exception:
                pass
            finally:
                self._rx_wakeup.set()

        def _send_json(self, obj: dict[str, Any]) -> None:
            proc = self._process
            if proc is None or proc.stdin is None or proc.poll() is not None:
                raise ConnectionError('Provider connection lost')
            data = (json.dumps(obj, ensure_ascii=False) + '\n').encode('utf-8')
            proc.stdin.write(data)
            proc.stdin.flush()

        def _call_rpc(self, method: str, params: dict[str, Any], timeout: float = 15.0) -> dict[str, Any]:
            with self._lock:
                self._rpc_seq += 1
                req_id = self._rpc_seq
            self._send_json({'jsonrpc': '2.0', 'id': req_id, 'method': method, 'params': params})
            until = time.monotonic() + timeout
            while time.monotonic() < until:
                if self._cancelled:
                    raise InterruptedError('stop_requested')
                with self._lock:
                    if req_id in self._pending_responses:
                        resp = self._pending_responses.pop(req_id)
                        if 'error' in resp:
                            raise ForgeError(str(resp['error']), code='operation_failed')
                        return resp.get('result') or {}
                if self._process is not None and self._process.poll() is not None:
                    raise ConnectionError(f'Provider connection lost (exit={self._process.returncode})')
                self._rx_wakeup.wait(0.02)
                self._rx_wakeup.clear()
            raise TimeoutError(f'RPC timeout waiting for {method}')

        def _handshake(self) -> None:
            if self._agent == 'codex':
                self._call_rpc('initialize', {'clientInfo': {'name': 'demiflow', 'version': '1'}, 'capabilities': {'experimentalApi': True}})
                self._call_rpc('config/read', {})
            else:
                self._call_rpc('initialize', {'protocolVersion': 1, 'clientCapabilities': {}})

        def _ensure_thread_opened(self, instructions: str = '', callbacks: SessionCallbacks | None = None) -> str:
            cb = callbacks or self._callbacks
            if self._agent == 'codex':
                if self._session_id is None:
                    res = self._call_rpc('thread/start', {
                        'cwd': str(self._options.project_root),
                        'model': self._model,
                        'developerInstructions': instructions,
                    })
                    self._session_id = (res.get('thread') or {}).get('id') or 'thread-fixture'
                else:
                    res = self._call_rpc('thread/resume', {
                        'threadId': self._session_id,
                        'cwd': str(self._options.project_root),
                        'model': self._model,
                        'developerInstructions': instructions,
                    })
                    self._session_id = (res.get('thread') or {}).get('id') or self._session_id
            else:
                method = 'session/resume' if self._session_id else 'session/new'
                params: dict[str, Any] = {'cwd': str(self._options.project_root), 'mcpServers': []}
                if self._session_id:
                    params['sessionId'] = self._session_id
                res = self._call_rpc(method, params)
                had_prior = bool(self._session_id)
                self._session_id = res.get('sessionId') or self._session_id or 'acp-fixture'
                if cb and cb.on_event:
                    cb.on_event(AgentEvent('session.started', {
                        'session_id': self._session_id,
                        **({'history_gap': 'ACP resume does not replay provider transcript'} if had_prior else {}),
                    }))
                return self._session_id
            if cb and cb.on_event:
                cb.on_event(AgentEvent('session.started', {'session_id': self._session_id}))
            return self._session_id

        def _run_one_shot(self, prompt: str, callbacks: SessionCallbacks | None, timeout_seconds: float | None) -> TurnResult:
            cb = callbacks or self._callbacks
            cfg = self._cfg
            exe = str(cfg['executable'])
            env = dict(os.environ)
            env.update(self._options.extra_env or {})
            if cfg.get('credential_env') and cfg['credential_env'] in os.environ:
                env[cfg['credential_env']] = os.environ[cfg['credential_env']]
            if self._agent == 'deepseek':
                node = cfg.get('node')
                cmd = ([str(node), exe] if node else [exe]) + ['--profile', cfg.get('profile') or 'headless', '--json']
                if self._session_id:
                    cmd += ['--session-id', self._session_id]
                cmd += ['-']
            else:
                cmd = [exe, 'exec']
                if cfg.get('profile'):
                    cmd += ['--profile', str(cfg['profile'])]
                if cfg.get('model'):
                    cmd += ['--model', str(cfg['model'])]
                if self._session_id:
                    cmd += ['resume', self._session_id]
                cmd += ['--json', '--skip-git-repo-check', '-']

            proc = subprocess.Popen(
                cmd,
                cwd=str(self._options.project_root),
                env=env,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                start_new_session=True,
            )
            out_text = ''
            started = False
            completed = False
            final_seen = False
            try:
                stdout_data, _ = proc.communicate(input=prompt, timeout=timeout_seconds or 60.0)
                for raw in stdout_data.splitlines():
                    line = raw.strip()
                    if not line or line.startswith('[llm-deepseek-account]'):
                        continue
                    ev = json.loads(line)
                    kind = ev.get('type')
                    if kind in ('thread.started', 'session'):
                        sid = ev.get('thread_id') if kind == 'thread.started' else ev.get('sessionId')
                        self._session_id = sid
                        if cb and cb.on_event:
                            cb.on_event(AgentEvent('session.started', {'session_id': sid}))
                    elif kind == 'turn.started':
                        started = True
                    elif kind in ('item.started', 'item.completed', 'turn.completed'):
                        if kind == 'item.completed' and not started and isinstance(ev.get('item'), dict) and ev['item'].get('type') == 'error':
                            continue
                        item = ev.get('item') or {}
                        if item.get('type') == 'agent_message' and item.get('text'):
                            out_text = item['text']
                        if cb and cb.on_event:
                            cb.on_event(AgentEvent('message.completed' if item.get('text') else 'item.updated', {'item_id': 'm1', 'text': out_text}))
                        if kind == 'turn.completed':
                            completed = True
                    elif kind == 'status' and ev.get('phase') == 'turn_end':
                        if (ev.get('reason') or {}).get('kind') == 'completed':
                            completed = True
                            if cb and cb.on_event:
                                cb.on_event(AgentEvent('turn.completed', {}))
                    elif kind == 'final':
                        out_text = ev.get('text', '')
                        final_seen = True
                if proc.returncode != 0 or not completed or not self._session_id or (self._agent == 'deepseek' and not final_seen):
                    raise ForgeError('Native author ended without a complete receipt', code='inspection_incomplete')
                return TurnResult(
                    session_id=self._session_id,
                    agent_name=self._agent,
                    model=self._model,
                    output_text=out_text,
                    interrupted=False,
                    cleanup='complete',
                )
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=5)

        def send_turn(self, prompt: str, *, callbacks: SessionCallbacks | None = None, timeout_seconds: float | None = None) -> TurnResult:
            if self._one_shot_cli:
                return self._run_one_shot(prompt, callbacks, timeout_seconds)
            cb = callbacks or self._callbacks
            self._cancelled = False
            instructions = ''
            user_prompt = prompt
            if '\n\n当前请求：\n' in prompt:
                instructions, user_prompt = prompt.split('\n\n当前请求：\n', 1)
            sid = self._ensure_thread_opened(instructions=instructions, callbacks=cb)
            output_chunks: list[str] = []
            deadline = time.monotonic() + (timeout_seconds or self._options.turn_timeout_seconds or 1800.0)

            if self._agent == 'codex':
                res = self._call_rpc('turn/start', {'threadId': sid, 'input': [{'type': 'text', 'text': user_prompt}]})
                self._turn_id = (res.get('turn') or {}).get('id') or 'turn-fixture'
                while time.monotonic() < deadline:
                    if cb and cb.check_cancel:
                        cb.check_cancel()
                    with self._lock:
                        batch = list(self._events)
                        self._events.clear()
                    for msg in batch:
                        method = msg.get('method')
                        params = msg.get('params') or {}
                        if method == 'item/agentMessage/delta':
                            txt = params.get('delta', '')
                            output_chunks.append(txt)
                            if cb and cb.on_event:
                                cb.on_event(AgentEvent('message.delta', {'item_id': params.get('itemId', 'answer'), 'text': txt}))
                        elif method == 'item/reasoning/summaryTextDelta':
                            if cb and cb.on_event:
                                cb.on_event(AgentEvent('message.delta', {'item_id': params.get('itemId', 'reason'), 'channel': 'summary', 'text': params.get('delta', '')}))
                        elif method == 'item/started':
                            item = params.get('item') or {}
                            if cb and cb.on_event:
                                cb.on_event(AgentEvent('item.updated', {'id': item.get('id', 'tool'), 'type': item.get('type', 'tool'), 'command': item.get('command'), 'status': 'running'}))
                        elif method == 'item/commandExecution/outputDelta':
                            if cb and cb.on_event:
                                cb.on_event(AgentEvent('output.delta', {'item_id': params.get('itemId', 'tool'), 'text': params.get('delta', '')}))
                        elif method == 'item/completed':
                            item = params.get('item') or {}
                            itype = item.get('type')
                            if itype == 'agentMessage':
                                txt = item.get('text', '')
                                output_chunks = [txt]
                                if cb and cb.on_event:
                                    cb.on_event(AgentEvent('message.completed', {'item_id': item.get('id', 'answer'), 'text': txt}))
                            elif itype == 'reasoning':
                                sum_txt = '\n\n'.join(item.get('summary') or ())
                                if cb and cb.on_event:
                                    cb.on_event(AgentEvent('message.completed', {'item_id': item.get('id', 'reason'), 'channel': 'summary', 'text': sum_txt}))
                        elif method == 'item/tool/requestUserInput':
                            if cb and cb.on_event:
                                cb.on_event(AgentEvent('approval.requested', {
                                    'rpc_id': msg.get('id'),
                                    'method': method,
                                    'params': params,
                                    'allow_once': True,
                                }))
                        elif method == 'turn/completed':
                            st = (params.get('turn') or {}).get('status', 'completed')
                            if cb and cb.on_event:
                                cb.on_event(AgentEvent('turn.completed', {'status': st}))
                            return TurnResult(
                                session_id=sid,
                                agent_name=self._agent,
                                model=self._model,
                                output_text=''.join(output_chunks),
                                interrupted=(st == 'interrupted' or self._cancelled),
                                cleanup='active',
                            )
                    if self._process is not None and self._process.poll() is not None:
                        raise ConnectionError(f'Provider connection lost (exit={self._process.returncode})')
                    self._rx_wakeup.wait(0.02)
                    self._rx_wakeup.clear()
                raise TimeoutError('Turn timed out')

            # ACP (`deepseek` fixture)
            with self._lock:
                self._rpc_seq += 1
                prompt_req_id = self._rpc_seq
            full_acp_text = f'{instructions}\n\n当前请求：\n{user_prompt}' if instructions else user_prompt
            self._send_json({'jsonrpc': '2.0', 'id': prompt_req_id, 'method': 'session/prompt', 'params': {
                'sessionId': sid,
                'prompt': [{'type': 'text', 'text': full_acp_text}],
            }})
            while time.monotonic() < deadline:
                if cb and cb.check_cancel:
                    cb.check_cancel()
                with self._lock:
                    batch = list(self._events)
                    self._events.clear()
                    done_resp = self._pending_responses.pop(prompt_req_id, None)
                for msg in batch:
                    method = msg.get('method')
                    params = msg.get('params') or {}
                    if method == 'session/update':
                        upd = params.get('update') or {}
                        kind = upd.get('sessionUpdate')
                        if kind in ('agent_message_chunk', 'agent_thought_chunk'):
                            txt = (upd.get('content') or {}).get('text', '')
                            ch = 'process' if kind == 'agent_thought_chunk' else 'answer'
                            if ch == 'answer':
                                output_chunks.append(txt)
                            if cb and cb.on_event:
                                cb.on_event(AgentEvent('message.delta', {
                                    'item_id': upd.get('messageId') or f'acp:{ch}',
                                    **({'channel': 'process'} if ch == 'process' else {}),
                                    'text': txt,
                                }))
                        elif kind == 'tool_call':
                            if cb and cb.on_event:
                                cb.on_event(AgentEvent('item.updated', {
                                    'id': upd.get('toolCallId', 'tool'),
                                    'type': upd.get('kind', 'tool'),
                                    'title': upd.get('title', 'Tool'),
                                    'rawInput': upd.get('rawInput') or {},
                                    'status': upd.get('status', 'running'),
                                }))
                    elif method == 'session/request_permission':
                        if cb and cb.on_event:
                            cb.on_event(AgentEvent('approval.requested', {
                                'rpc_id': msg.get('id'),
                                'method': method,
                                'params': params,
                                'allow_once': True,
                            }))
                if done_resp is not None:
                    if 'error' in done_resp:
                        raise ForgeError(str(done_resp['error']), code='operation_failed')
                    full_ans = ''.join(output_chunks)
                    if full_ans and cb and cb.on_event:
                        cb.on_event(AgentEvent('message.completed', {'item_id': 'acp:answer', 'text': full_ans}))
                    try:
                        self._call_rpc('session/close', {'sessionId': sid}, timeout=2.0)
                    except Exception:
                        pass
                    return TurnResult(
                        session_id=sid,
                        agent_name=self._agent,
                        model=self._model,
                        output_text=full_ans,
                        interrupted=self._cancelled,
                        cleanup='active',
                    )
                if self._process is not None and self._process.poll() is not None:
                    raise ConnectionError(f'Provider connection lost (exit={self._process.returncode})')
                self._rx_wakeup.wait(0.02)
                self._rx_wakeup.clear()
            raise TimeoutError('ACP turn timed out')

        def steer(self, text: str) -> bool:
            if self._agent != 'codex' or not self._session_id or not self._turn_id:
                return False
            res = self._call_rpc('turn/steer', {
                'threadId': self._session_id,
                'expectedTurnId': self._turn_id,
                'input': [{'type': 'text', 'text': text}],
            }, timeout=5.0)
            return res.get('turnId') == self._turn_id

        def cancel(self) -> None:
            self._cancelled = True
            self._rx_wakeup.set()
            if self._agent == 'codex' and self._session_id and self._turn_id and self._process and self._process.poll() is None:
                try:
                    self._send_json({'jsonrpc': '2.0', 'id': 'cancel', 'method': 'turn/interrupt', 'params': {
                        'threadId': self._session_id,
                        'turnId': self._turn_id,
                    }})
                except Exception:
                    pass

        def compact(self) -> dict[str, Any]:
            sid = self._ensure_thread_opened()
            if self._agent == 'codex':
                self._call_rpc('thread/compact/start', {'threadId': sid})
                until = time.monotonic() + 10.0
                confirmed = False
                while time.monotonic() < until:
                    with self._lock:
                        batch = list(self._events)
                        self._events.clear()
                    for msg in batch:
                        if msg.get('method') == 'item/completed' and (msg.get('params', {}).get('item') or {}).get('type') == 'contextCompaction':
                            confirmed = True
                        elif msg.get('method') == 'turn/completed':
                            return {'status': 'compacted', 'compaction_id': 'compact'} if confirmed else {'status': 'failed'}
                    self._rx_wakeup.wait(0.02)
                    self._rx_wakeup.clear()
                return {'status': 'failed'}
            return self._call_rpc('session/compact', {'sessionId': sid})

        def approve(self, request_id: str, decision: dict[str, Any]) -> None:
            if self._agent == 'codex':
                if 'decision' in decision:
                    ans = 'accept' if decision['decision'] == 'allow_once' else 'decline'
                    self._send_json({'id': request_id, 'result': {'decision': ans}})
                else:
                    formatted = {k: {'answers': [str(v)]} for k, v in decision.items()}
                    self._send_json({'id': request_id, 'result': {'answers': formatted}})
            else:
                opt_id = 'once' if decision.get('decision') == 'allow_once' else 'no'
                self._send_json({'jsonrpc': '2.0', 'id': request_id, 'result': {'outcome': {'outcome': 'selected', 'optionId': opt_id}}})

        def close(self) -> str:
            if self._closed:
                return 'complete'
            self._closed = True
            self._cancelled = True
            self._rx_wakeup.set()
            if self._parent_sock is not None:
                try:
                    self._parent_sock.close()
                except OSError:
                    pass
                self._parent_sock = None
            proc = self._process
            self._process = None
            if proc is not None:
                try:
                    if proc.poll() is None:
                        proc.terminate()
                        try:
                            proc.wait(timeout=5)
                        except subprocess.TimeoutExpired:
                            proc.kill()
                            proc.wait(timeout=3)
                except OSError:
                    pass
                for stream in (proc.stdin, proc.stdout, proc.stderr):
                    if stream is not None:
                        try:
                            stream.close()
                        except OSError:
                            pass
                return 'complete' if proc.poll() is not None else 'unconfirmed'
            return 'complete'

        def update_bridge_handlers(self, handlers: dict[str, Any]) -> None:
            self._bridge_handlers = dict(handlers or {})

    def _stage1_open_session(options: SessionOptions, callbacks: SessionCallbacks | None = None) -> ManagedSession:
        return _Stage1ManagedSession(options, callbacks=callbacks)

    session_pkg.list_session_agents = _list_session_agents  # type: ignore[attr-defined]
    session_pkg.resolve_session_agent = _resolve_session_agent  # type: ignore[attr-defined]
    session_pkg.validate_session_agent = _validate_session_agent  # type: ignore[attr-defined]
    session_pkg.session_agent_capabilities = _session_agent_capabilities  # type: ignore[attr-defined]
    session_pkg.all_session_private_paths = lambda _cfg=None: ()  # type: ignore[attr-defined]
    session_pkg.session_agent_runtime_paths = lambda _name, _cfg: ()  # type: ignore[attr-defined]
    session_pkg.is_session_helper_symlink = lambda *_args: False  # type: ignore[attr-defined]
    session_pkg.open_session = _stage1_open_session


install_stage1_runtime_if_needed()


def configuration(tmp_path):
    root = tmp_path / 'project'
    root.mkdir()
    (root / 'AGENTS.md').write_text('Preserve notebook outputs. Use existing tests.')
    (root / 'code.py').write_text('# initial dirty bytes\n')
    state = tmp_path / 'state'
    fixture = Path(__file__).with_name('devchat_fake_provider.py')
    executable = tmp_path / 'fake-codex'
    executable.write_text('#!' + sys.executable + '\nimport runpy\nrunpy.run_path(' + repr(str(fixture)) + ',run_name="__main__")\n')
    executable.chmod(0o700)
    config = dict(
        format='demiflow_development_deployment_v1',
        mode='trusted_local',
        state_root=str(state),
        projects={
            'wfixture': dict(
                root=str(root),
                kind='platform',
                phase='implementation',
                writes=['code.py'],
                watch=['code.py'],
                sources=['AGENTS.md'],
                non_goals=['production'],
                authorization='Explicit fixture implementation',
            )
        },
        providers={'codex': dict(executable=str(executable), version='0.164.0', model='fixture', effort='xhigh')},
        host_budget=dict(
            memory_bytes=8 * 1024**3,
            run_memory_bytes=0,
            other_memory_bytes=1024**3,
            disk_bytes=4 * 1024**3,
            run_disk_bytes=0,
            other_disk_bytes=256 * 1024**2,
            device_path=str(tmp_path),
        ),
        limits=dict(turn_seconds=20, input_seconds=10, output_bytes=256 * 1024, events_per_turn=100),
    )
    path = tmp_path / 'deployment.json'
    path.write_text(json.dumps(config))
    return root, path, config


def wait_turn(service, tid, terminal=True):
    """Wait until the turn finished (drained, or its live session parked) or asks for input."""
    until = time.monotonic() + 15
    while time.monotonic() < until:
        value = service.store.turn(tid)
        if finished(value) if terminal else value['state'] == 'waiting_input':
            return value
        time.sleep(.05)
    raise AssertionError(service.store.turn(tid))


def test_service_retains_public_contract_without_claim_cell_command_and_human_only_followups(tmp_path):
    required_methods = (
        'seal_policy', 'binding', 'current_hash', 'session_policy', 'project', 'capabilities',
        'create', 'conversation', 'create_project', 'prewarm', 'sessions', 'start_project',
        'steer', 'enqueue', 'change_queue', 'compact', 'start', 'notify', 'wait_update',
        'show', 'input', 'cancel', 'recover', 'close',
    )
    for method_name in required_methods:
        assert callable(getattr(Service, method_name, None)), method_name
    assert callable(connect)
    assert not hasattr(Service, 'claim_cell_command')

    store = Store(tmp_path / 'human-queue', Limits(), initialize=True)
    proj = tmp_path / 'p'
    proj.mkdir()
    ident = root_identity(proj)
    sess = store.create('w', ident, 'codex', 'r1', 'pol')
    t1, _ = store.submit('w', sess['id'], 's1', 0, 'task', ident, 'pol')
    with pytest.raises(ForgeError, match='human messages only'):
        store.enqueue('w', sess['id'], t1['id'], 'forge-auto', 'auto prompt', forge_options={'origin': 'forge'})


def test_legacy_scheduler_rework_followups_are_kept_but_never_shown_or_dispatched(tmp_path):
    state = tmp_path / 'legacy-chat'
    store = Store(state, Limits(), initialize=True)
    proj = tmp_path / 'p'
    proj.mkdir()
    ident = root_identity(proj)
    sid = store.create('w', ident, 'codex', 'r1', 'pol')['id']
    t1, _ = store.submit('w', sid, 's1', 0, 'task', ident, 'pol')
    with store.connect(write=True) as db:
        # A database written by the retired scheduler: a committed receipt that
        # scheduled one rework, its unlabelled queued rework and a labelled one.
        db.execute("UPDATE turns SET state='completed',cleanup='complete',dispatch='acknowledged',result=? WHERE id=?",
                   (json.dumps({'auto_rework': {'scheduled': True}}), t1['id']))
        db.execute('INSERT INTO followups(session,submission,origin_turn,text) VALUES(?,?,?,?)',
                   (sid, 'forge-rework-' + t1['id'], t1['id'], 'legacy rework prompt'))
        db.execute('INSERT INTO followups(session,submission,origin_turn,text,forge_options) VALUES(?,?,?,?,?)',
                   (sid, 'forge-rework-r-older', t1['id'], 'labelled rework prompt', json.dumps({'origin': 'forge'})))
    store.enqueue('w', sid, t1['id'], 'human-1', 'human follow-up')

    reopened = Store(state, Limits(), initialize=True)
    with reopened.connect() as db:
        rows = {row['submission']: json.loads(row['forge_options'])
                for row in db.execute('SELECT submission,forge_options FROM followups')}
    assert set(rows) == {'forge-rework-' + t1['id'], 'forge-rework-r-older', 'human-1'}
    assert rows['forge-rework-' + t1['id']]['origin'] == 'forge' and rows['forge-rework-' + t1['id']]['legacy'] is True
    queued = reopened.show('w', sid)['queued_messages']
    assert [item['submission'] for item in queued] == ['human-1']

    # Legacy rows neither block the human queue head nor get consumed with it.
    reopened.hold_queue(sid, 'paused')
    reopened.change_queue('w', sid, 'human-1', 'resume')
    revision = reopened.show('w', sid)['revision']
    turn, created = reopened.submit('w', sid, 'human-1', revision, 'human follow-up', ident, 'pol')
    assert created and turn['text'] == 'human follow-up'
    with reopened.connect() as db:
        left = {row[0] for row in db.execute('SELECT submission FROM followups')}
    assert left == {'forge-rework-' + t1['id'], 'forge-rework-r-older'}
    assert reopened.show('w', sid)['queued_messages'] == []


def test_defaults_off_and_partition_scope(tmp_path, monkeypatch):
    monkeypatch.setattr(
        'demiflow.workbench.conversations.policy.execution_facts',
        lambda _: dict(available=False, filesystem_enforcement='unverified', reason='fixture unavailable'),
    )
    root, path, value = configuration(tmp_path)
    value['mode'] = 'restricted'
    deployment = Deployment(value)
    assert not deployment.capabilities('wfixture', root)['start']
    assert deployment.capabilities('wfixture', root)['filesystem_enforcement'] == 'unverified'
    value['host_budget']['memory_bytes'] = 1
    with pytest.raises(ForgeError, match='partition'):
        Deployment({
            **value,
            'projects': {'wfixture': {k: v for k, v in value['projects']['wfixture'].items() if k != 'identity'}},
        })


def test_service_turn_idempotency_history_and_resume(tmp_path):
    root, path, _ = configuration(tmp_path)
    service = Service(path)
    try:
        session = service.create('wfixture', root, 'create-1', 'codex')
        sid = session['id']
        assert service.create('wfixture', root, 'create-1', 'codex')['id'] == sid
        assert not service.workers
        turn = service.start('wfixture', root, sid, 'send-1', 0, 'A small normal task')
        duplicate = service.start('wfixture', root, sid, 'send-1', 0, 'A small normal task')
        assert duplicate['id'] == turn['id']
        with pytest.raises(ForgeError, match='different text'):
            service.start('wfixture', root, sid, 'send-1', 0, 'different')
        done = wait_turn(service, turn['id'])
        assert done['state'] == 'completed', done
        assert done['delivery'] == 'acknowledged' and done['dispatch'] == 'acknowledged'
        page = service.store.events('wfixture', sid)
        assert [e['sequence'] for e in page['events']] == list(range(1, len(page['events']) + 1))
        assert any(e['type'] == 'message.completed' for e in page['events'])
        assert not service.store.events('wfixture', sid, page['next_sequence'])['events']
        next_turn = service.start('wfixture', root, sid, 'send-2', 1, 'Continue')
        assert wait_turn(service, next_turn['id'])['state'] == 'completed'
        assert (root / 'code.py').read_text() == '# initial dirty bytes\n'
    finally:
        service.close()


def test_input_identity_expiry_and_single_answer(tmp_path):
    root, path, _ = configuration(tmp_path)
    service = Service(path)
    try:
        sid = service.create('wfixture', root, 'c', 'codex')['id']
        tid = service.start('wfixture', root, sid, 's', 0, 'input')['id']
        wait_turn(service, tid, False)
        pending = service.store.pending(tid)[0]
        with pytest.raises(ForgeError):
            service.input('wfixture', root, sid, tid, pending['id'], 'wrong', {'q1': 'yes'})
        with pytest.raises(ForgeError):
            service.input('wfixture', root, sid, tid, pending['id'], pending['digest'], {})
        service.input('wfixture', root, sid, tid, pending['id'], pending['digest'], {'q1': 'yes'})
        with pytest.raises(ForgeError):
            service.input('wfixture', root, sid, tid, pending['id'], pending['digest'], {'q1': 'no'})
        assert wait_turn(service, tid)['state'] == 'completed'
    finally:
        service.close()


def test_cancel_detached_child_does_not_kill_sentinel(tmp_path):
    root, path, _ = configuration(tmp_path)
    service = Service(path)
    sentinel = subprocess.Popen([sys.executable, '-c', 'import time;time.sleep(60)'])
    try:
        sid = service.create('wfixture', root, 'c', 'codex')['id']
        tid = service.start('wfixture', root, sid, 's', 0, 'hang')['id']
        until = time.monotonic() + 10
        while service.store.turn(tid)['state'] != 'running' and time.monotonic() < until:
            time.sleep(.05)
        time.sleep(.2)
        process = json.loads(service.store.turn(tid)['process'])['supervisor']['pid']
        from demiflow.resources.process_observation import descendants
        children = set(descendants(process))
        assert len(children) >= 2
        stop = service.cancel('wfixture', root, sid, tid, 'stop')
        assert service.cancel('wfixture', root, sid, tid, 'stop-again')['stop_at'] == stop['stop_at']
        result = wait_turn(service, tid)
        assert result['state'] == 'cancelled' and result['cleanup'] == 'complete'
        assert sentinel.poll() is None
        assert not any(Path('/proc', str(p)).exists() for p in children)
    finally:
        service.close()
        sentinel.terminate()
        sentinel.wait()


def test_flood_and_connection_loss_leave_truthful_results(tmp_path):
    root, path, _ = configuration(tmp_path)
    service = Service(path)
    try:
        sid = service.create('wfixture', root, 'c', 'codex')['id']
        tid = service.start('wfixture', root, sid, 's', 0, 'flood')['id']
        result = wait_turn(service, tid)
        assert result['state'] == 'failed', result
        assert result['bytes'] < 400 * 1024
        tid = service.start('wfixture', root, sid, 's2', 1, 'disconnect')['id']
        result = wait_turn(service, tid)
        assert result['state'] == 'interrupted', result
        assert result['dispatch'] == 'acknowledged'
    finally:
        service.close()


def test_json_depth_duplicate_and_capacity(tmp_path):
    for raw in [b'{"x":1,"x":2}', b'{"x":' + b'[' * 65 + b'0' + b']' * 65 + b'}']:
        with pytest.raises(ValueError):
            decode(raw)
    limits = Limits(sessions=1)
    store = Store(tmp_path / 'private', limits, initialize=True)
    root = tmp_path / 'root'
    root.mkdir()
    store.create('w', root_identity(root), 'codex', 'c', 'policy')
    with pytest.raises(ForgeError, match='count'):
        store.create('w', root_identity(root), 'codex', 'c2', 'policy')


def test_source_bytes_notebook_symlink_and_context_overflow(tmp_path):
    from demiflow.forge.context import assemble
    from demiflow.workbench.conversations.common import snapshot

    root, path, value = configuration(tmp_path)
    notebook = root / 'large.ipynb'
    notebook.write_text(json.dumps({'cells': [{'outputs': [{'text': 'x' * 200000}]}]}))
    before = notebook.read_bytes()
    first = snapshot(root, ['large.ipynb'])
    assert first['large.ipynb']['bytes'] == len(before) and notebook.read_bytes() == before
    with pytest.raises(ForgeError, match='byte budget'):
        snapshot(root, ['large.ipynb'], max_bytes=1024)
    (root / 'link').symlink_to(notebook)
    with pytest.raises(ForgeError, match='links'):
        snapshot(root, ['link'])
    with pytest.raises(ForgeError, match='context'):
        assemble(value['projects']['wfixture'], 'requirement', Limits(context_bytes=10))


def test_restart_unknown_and_root_replacement_preserve_lease(tmp_path):
    root, path, _ = configuration(tmp_path)
    service = Service(path)
    sid = service.create('wfixture', root, 'c', 'codex')['id']
    pending, _ = service.store.submit('wfixture', sid, 's', 0, 'not dispatched', root_identity(root), service.policy_hash)
    service.store.update(pending['id'], launch_phase='unknown')
    service.close()
    service = Service(path)
    try:
        recovered = service.recover('wfixture', root, sid, 1)
        assert recovered['recovery']['status'] == 'ownership_unknown'
        assert recovered['turn']['dispatch'] == 'not_sent'
        with pytest.raises(ForgeError, match='writer'):
            service.start('wfixture', root, sid, 's2', 1, 'continue')
        moved = root.with_name('old')
        root.rename(moved)
        root.mkdir()
        with pytest.raises(ForgeError, match='identity'):
            service.create('wfixture', root, 'c2', 'codex')
    finally:
        service.close()


def test_shared_json_primitive_preserves_row_client_budget_exception():
    from demiflow.agent_transport import encode, strict_json
    from demiflow.operator_llm.codex_agent import _encode, _strict_json
    from demiflow.operator_llm.errors import PromptBudgetExceededError

    payload = {'text': '\\"中文', 'items': [1, None, True]}
    assert _encode(payload, 1024) == encode(payload, 1024)
    assert _strict_json(encode(payload, 1024)) == strict_json(encode(payload, 1024))
    with pytest.raises(PromptBudgetExceededError):
        _encode(payload, 1)
    with pytest.raises(ValueError):
        encode(payload, 1)


def test_overlap_and_two_project_total_capacity(tmp_path):
    root, path, value = configuration(tmp_path)
    other = tmp_path / 'other'
    other.mkdir()
    (other / 'AGENTS.md').write_text('other')
    (other / 'code.py').write_text('# other')
    value['projects']['other'] = dict(value['projects']['wfixture'], root=str(other))
    value['projects']['alias'] = dict(value['projects']['wfixture'])
    path.write_text(json.dumps(value))
    service = Service(path)
    try:
        a = service.create('wfixture', root, 'a', 'codex')['id']
        b = service.create('other', other, 'b', 'codex')['id']
        alias = service.create('alias', root, 'c', 'codex')['id']
        t = service.start('wfixture', root, a, 's', 0, 'hang')
        with pytest.raises(ForgeError, match='writer'):
            service.start('alias', root, alias, 's', 0, 'normal')
        other_turn = service.start('other', other, b, 's', 0, 'hang')
        assert len(service.workers) == 2
        service.cancel('wfixture', root, a, t['id'], 'stop')
        assert wait_turn(service, t['id'])['cleanup'] == 'complete'
        assert service.store.turn(other_turn['id'])['cleanup'] != 'complete'
        service.cancel('other', other, b, other_turn['id'], 'stop')
        assert wait_turn(service, other_turn['id'])['cleanup'] == 'complete'
    finally:
        service.close()


def test_disk_admission_preserves_source_and_cleanup_reservation(tmp_path, monkeypatch):
    from types import SimpleNamespace

    root, path, _ = configuration(tmp_path)
    service = Service(path)
    try:
        sid = service.create('wfixture', root, 'c', 'codex')['id']
        monkeypatch.setattr(os, 'statvfs', lambda _: SimpleNamespace(f_bavail=0, f_frsize=4096))
        with pytest.raises(ForgeError, match='free space'):
            service.start('wfixture', root, sid, 's', 0, 'normal')
        assert not service.workers and service.store.show('wfixture', sid)['turn'] is None
        assert (service.root / 'control.reserve').stat().st_size == service.deployment.limits.control_reserve
        assert (root / 'code.py').read_text() == '# initial dirty bytes\n'
    finally:
        service.close()


def test_bounded_diff_and_wide_file_hash_preservation(tmp_path):
    from demiflow.forge.source_snapshot import capture, differences

    root = tmp_path / 'project'
    root.mkdir()
    (root / 'source.py').write_text('value = 1\n')
    (root / 'wide.json').write_text('x' * 20000)
    before = capture(root, ['source.py', 'wide.json'])
    assert before['wide.json']['preview_unavailable'] == 'preview_byte_budget'
    (root / 'source.py').write_text('value = 2\n')
    (root / 'wide.json').write_text('y' * 20000)
    diff = list(differences(before, capture(root, ['source.py', 'wide.json']), ['source.py']))
    assert '+value = 2' in diff[0]['diff']
    assert not diff[1]['within_scope'] and diff[1]['diff_unavailable']
    assert diff[1]['before']['sha256'] != diff[1]['after']['sha256']


def test_parent_exit_drains_only_owned_development_unit(tmp_path):
    root, path, _ = configuration(tmp_path)
    marker = tmp_path / 'started.json'
    script = tmp_path / 'service_parent.py'
    script.write_text('''import json,sys,time
from pathlib import Path
sys.path.insert(0,sys.argv[3])
sys.path.insert(0,str(Path(sys.argv[3])/'tests'))
import test_forge_development_chat
from demiflow.workbench.conversations.service import Service
service=Service(sys.argv[1]);root=Path(service.deployment.projects['wfixture']['root'])
sid=service.create('wfixture',root,'c','codex')['id']
tid=service.start('wfixture',root,sid,'s',0,'hang')['id']
while service.store.turn(tid)['state']!='running':time.sleep(.05)
time.sleep(.2)
Path(sys.argv[2]).write_text(json.dumps({'sid':sid,'tid':tid}))
time.sleep(60)
''')
    parent = subprocess.Popen([sys.executable, '-B', str(script), str(path), str(marker), str(Path(__file__).resolve().parents[1])])
    sentinel = subprocess.Popen([sys.executable, '-c', 'import time;time.sleep(60)'])
    fw_key = None
    try:
        deadline = time.monotonic() + 10
        while not marker.exists() and time.monotonic() < deadline:
            time.sleep(.05)
        ids = json.loads(marker.read_text())
        store = Store(tmp_path / 'state', Limits())
        proc_meta = json.loads(store.turn(ids['tid'])['process'])
        fw_key = proc_meta.get('forge_writer')
        identity = proc_meta['supervisor']
        from demiflow.resources.process_observation import descendants
        children = set(descendants(identity['pid'], include_owner=True))
        assert len(children) >= 2
        parent.kill()
        parent.wait()
        deadline = time.monotonic() + 10
        while any(Path('/proc', str(pid)).exists() for pid in children) and time.monotonic() < deadline:
            time.sleep(.05)
        assert sentinel.poll() is None
        assert not any(Path('/proc', str(pid)).exists() for pid in children)
        reopened = Service(path)
        try:
            assert reopened.store.turn(ids['tid'])['state'] == 'interrupted'
        finally:
            reopened.close()
    finally:
        if parent.poll() is None:
            parent.kill()
            parent.wait()
        if fw_key:
            from demiflow.forge.development.state import retire_writer
            retire_writer(fw_key, terminal=True, cleanup='complete')
        sentinel.terminate()
        sentinel.wait()


def test_acp_close_failure_still_drains_detached_descendants(tmp_path):
    root, path, value = configuration(tmp_path)
    fixture = Path(__file__).with_name('devchat_fake_acp.py')
    executable = tmp_path / 'fake-acp'
    executable.write_text('#!' + sys.executable + '\nimport runpy\nrunpy.run_path(' + repr(str(fixture)) + ',run_name="__main__")\n')
    executable.chmod(0o700)
    value['providers'] = {'deepseek': dict(executable=str(executable), version='0.2.1-rc.2', model='fixture')}
    path.write_text(json.dumps(value))
    service = Service(path)
    original = service.capabilities

    def fixture_capabilities(*args):
        caps = original(*args)
        caps['providers'][0]['available'] = True
        return caps

    service.capabilities = fixture_capabilities
    sentinel = subprocess.Popen([sys.executable, '-c', 'import time;time.sleep(60)'])
    try:
        sid = service.create('wfixture', root, 'acp', 'deepseek')['id']
        tid = service.start('wfixture', root, sid, 'close-failure', 0, 'Complete then reject close')['id']
        done = wait_turn(service, tid)
        # The session, with the descendant it detached, is parked for the next turn.
        assert done['cleanup'] == 'active', done
        assert done['state'] == 'completed', done
        assert sentinel.poll() is None
        assert service.recover('wfixture', root, sid, 1)['recovery']['can_continue']
        service.warm_pool.close_idle()
        assert service.store.turn(tid)['cleanup'] == 'complete'
        assert sentinel.poll() is None
    finally:
        service.close()
        sentinel.terminate()
        sentinel.wait(timeout=5)


def test_persistent_metadata_and_input_answers_are_charged(tmp_path):
    root, path, value = configuration(tmp_path)
    service = Service(path)
    try:
        sid = service.create('wfixture', root, 'metadata', 'codex')['id']
        tid = service.start('wfixture', root, sid, 'first', 0, 'input')['id']
        wait_turn(service, tid, False)
        pending = service.store.pending(tid)[0]
        service.input('wfixture', root, sid, tid, pending['id'], pending['digest'], {'q1': 'a' * 8192})
        wait_turn(service, tid)
        store = service.store
        with store.connect() as db:
            t = dict(db.execute('SELECT * FROM turns WHERE id=?', (tid,)).fetchone())
            p = dict(db.execute('SELECT * FROM pending WHERE turn=?', (tid,)).fetchone())
            expected = sum(len((t[k] or '').encode()) for k in ('text', 'context', 'baseline', 'process', 'result'))
            expected += len(p['request'].encode()) + len(p['answer'].encode())
        assert store.session(sid)['metadata_bytes'] == expected
        store.update(tid, context='x' * 800000)
        assert store.session(sid)['metadata_bytes'] == expected - len(t['context'].encode()) + 800000
        from dataclasses import replace
        reserve = store.turn(tid)['reserve']
        store.limits = replace(store.limits, session_bytes=reserve + store.session(sid)['bytes'] + 1000)
        with pytest.raises(ForgeError, match='history byte'):
            store.submit('wfixture', sid, 'second', 1, 'next', root_identity(root), service.policy_hash)
        assert store.turn(tid)['context'] == 'x' * 800000
    finally:
        service.close()


def test_sqlite_full_uses_reserve_and_keeps_committed_history(tmp_path):
    limits = Limits(database_bytes=128 * 1024, control_reserve=4096)
    store = Store(tmp_path / 'private-full', limits, initialize=True)
    root = tmp_path / 'root-full'
    root.mkdir()
    sid = store.create('w', root_identity(root), 'codex', 'c', 'p')['id']
    turn, _ = store.submit('w', sid, 's', 0, 'retained requirement', root_identity(root), 'p')
    with pytest.raises(ForgeError, match='database unavailable'):
        store.update(turn['id'], context='x' * 800000)
    assert (store.root / 'storage-pressure').exists()
    assert not (store.root / 'control.reserve').exists()
    assert store.turn(turn['id'])['text'] == 'retained requirement'
    assert store.turn(turn['id'])['context'] is None
    assert store.cancel('w', sid, turn['id'])['state'] == 'stopping'


def test_close_uses_liveness_pipe_when_cancel_storage_fails(tmp_path, monkeypatch):
    root, path, value = configuration(tmp_path)
    service = Service(path)
    sid = service.create('wfixture', root, 'close-storage', 'codex')['id']
    tid = service.start('wfixture', root, sid, 'first', 0, 'hang')['id']
    until = time.monotonic() + 10
    while service.store.turn(tid)['state'] != 'running' and time.monotonic() < until:
        time.sleep(.05)
    monkeypatch.setattr(service.store, 'cancel', lambda *a: (_ for _ in ()).throw(OSError('injected control write failure')))
    service.close()
    done = service.store.turn(tid)
    assert done['state'] == 'cancelled' and done['cleanup'] == 'complete', done


def test_close_releases_service_lock_after_cleanup_read_failure(tmp_path, monkeypatch):
    root, path, value = configuration(tmp_path)
    service = Service(path)
    sid = service.create('wfixture', root, 'close-read', 'codex')['id']
    tid = service.start('wfixture', root, sid, 'first', 0, 'hang')['id']
    until = time.monotonic() + 10
    while service.store.turn(tid)['state'] != 'running' and time.monotonic() < until:
        time.sleep(.05)
    monkeypatch.setattr(service.store, 'turn', lambda *a: (_ for _ in ()).throw(OSError('injected control read failure')))
    with pytest.raises(ForgeError, match='final cleanup state'):
        service.close()
    replacement = Service(path)
    try:
        assert replacement.store.turn(tid)['cleanup'] == 'complete'
        assert replacement.recover('wfixture', root, sid, 1)['recovery']['can_continue']
    finally:
        replacement.close()


def test_private_disk_counts_allocated_blocks_and_policy_history_is_bounded(tmp_path):
    from demiflow.workbench.conversations.common import directory_bytes
    import fcntl

    private = tmp_path / 'private-blocks'
    private.mkdir()
    for i in range(10):
        (private / str(i)).write_bytes(b'x')
    expected = sum(max(p.stat().st_size, p.stat().st_blocks * 512) for p in [private, *private.iterdir()])
    assert directory_bytes(private) == expected and expected > 10
    root, path, value = configuration(tmp_path)
    state = Path(value['state_root'])
    state.mkdir(mode=0o700)
    for i in range(32):
        (state / (str(i) + '.json')).write_text('{}')
    with pytest.raises(ForgeError, match='policy history is full'):
        Service(path)
    fd = os.open(state / 'service.lock', os.O_RDWR)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    finally:
        os.close(fd)


@pytest.mark.parametrize('removed', ['root', 'directory', 'file'])
def test_private_state_sampling_tolerates_owned_cleanup_without_losing_retained_bytes(tmp_path, monkeypatch, removed):
    """Review profile cleanup can overlap the supervisor's disk observation."""
    from contextlib import contextmanager
    import shutil
    from demiflow.workbench.conversations import common

    home = tmp_path / 'profile'
    home.mkdir()
    retained = home / 'retained'
    retained.write_bytes(b'x' * 65536)
    disappearing = home / 'storages'
    disappearing.mkdir()
    (disappearing / 'entry').write_bytes(b'ephemeral')
    original = common.os.scandir
    if removed == 'root':
        shutil.rmtree(home)
        assert common.directory_bytes(home) == 0
        return

    @contextmanager
    def scan(path):
        with original(path) as rows:
            def entries():
                for row in rows:
                    if removed == 'file' and Path(row.path) == disappearing / 'entry':
                        Path(row.path).unlink()
                    yield row
            yield entries()

    def eager_scan(path):
        if removed == 'directory' and Path(path) == disappearing:
            (disappearing / 'entry').unlink()
            disappearing.rmdir()
            return original(path)
        return scan(path)

    monkeypatch.setattr(common.os, 'scandir', eager_scan)
    assert common.directory_bytes(home) >= retained.stat().st_size
    assert retained.read_bytes() == b'x' * 65536


def test_private_directory_bytes_respects_caller_deadline_past_two_seconds(tmp_path, monkeypatch):
    from demiflow.workbench.conversations import common

    home = tmp_path / 'session-a'
    home.mkdir()
    (home / 'f1').write_bytes(b'abc')
    (home / 'f2').write_bytes(b'def')
    ticks = iter([100.0, 100.0, 103.5, 103.5, 103.5, 103.5, 103.5, 103.5])
    monkeypatch.setattr(common.time, 'monotonic', lambda: next(ticks, 103.5))
    size = common.directory_bytes(home, deadline=115.0)
    assert size >= 6


def test_automatic_grant_observes_and_reviews_edits_to_existing_root_files(tmp_path):
    """The automatic grant writes anywhere in the project root, so existing top-level files are observed."""
    from demiflow.workbench.conversations.global_settings import GlobalSettings

    root, path, _ = configuration(tmp_path)
    auto = tmp_path / 'auto'
    auto.mkdir()
    (auto / 'execute.py').write_text('print("original")\n')
    service = Service(path)
    inventory = {'projects': {'wfixture': {'root': str(root)}, 'wauto': {'root': str(auto)}}}
    settings = GlobalSettings(service, lambda: inventory)
    service.settings = settings
    try:
        settings.save(dict(expected=settings.public()['revision'], provider='codex', model='fixture-global', effort='high',
                           authentication='api_key', base_url='https://example.invalid/v1', api_key='fixture-private-key'))
        # The grant probes fixed names only; execute.py is not on its list.
        assert 'execute.py' not in service.project('wauto', auto)['watch']
        sid = service.create_project('wauto', auto, 'auto', 'codex')['id']
        tid = service.start('wauto', auto, sid, 'edit', 0, 'edit existing root file fixture', auto_review=True)['id']
        done = wait_turn(service, tid)
        events, after = [], 0
        while True:
            page = service.store.events('wauto', sid, after=after)
            events += page['events']
            if page['next_sequence'] == page['last_sequence']:
                break
            after = page['next_sequence']
        observed = [item for event in events if event['type'] == 'change.observed' for item in event['data']['files']]
        assert [(item['path'], item['within_scope']) for item in observed] == [('execute.py', True)], observed
        assert done['state'] == 'completed', done['result']
        # The observed edit reaches the independent review, which records its report.
        assert {'review.started', 'review.completed'} <= {event['type'] for event in events}
        assert 'pipeline_review' in json.loads(done['result'])
        assert (auto / 'execute.py').read_text() == 'print("edited")\n'
    finally:
        service.close()


def test_restart_records_unknown_cleanup_for_sessions_parked_by_a_dead_host(tmp_path):
    root, path, _ = configuration(tmp_path)
    service = Service(path)
    sid = service.create('wfixture', root, 'parked', 'codex')['id']
    turn, _ = service.store.submit('wfixture', sid, 's', 0, 'normal', root_identity(root), service.policy_hash)
    service.store.update(turn['id'], launch_phase='claimed')
    # The host parked this turn's live session and then died without closing it.
    service.store.finish_provider(turn['id'], state='completed', cleanup='active', result=dict(cleanup='active'))
    service.close()
    service = Service(path)
    try:
        saved = service.store.turn(turn['id'])
        assert saved['state'] == 'completed' and saved['cleanup'] == 'unknown'
        assert json.loads(saved['result'])['cleanup'] == 'unknown'
        assert not service.recover('wfixture', root, sid, 1)['recovery']['can_continue']
        with pytest.raises(ForgeError, match='writer'):
            service.start('wfixture', root, sid, 'next', 1, 'normal')
    finally:
        service.close()
