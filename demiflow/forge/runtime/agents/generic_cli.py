"""Generic JSONL / standard CLI third-party Coding Agent adapter (`runtime.agents.generic_cli`).

Allows onboarding arbitrary external Coding Agent CLIs via `config['command_template']`
(or `config['executable']` + `config['args']`) using either structured JSONL stdout
streams or plain-text stdout with process exit-code verification.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import selectors
import shlex
import time
import uuid
from typing import Any, Callable

from demiflow.forge.runtime.sandbox.common import decode, reject, text, wire
from demiflow.forge.runtime.sandbox.model_channel import proxy_environment
from demiflow.forge.schema import ForgeError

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
from .versions import is_qualified, qualified_versions

READONLY_SYSTEM_BANNER = (
    '[READ-ONLY REVIEW MODE] Inspect project files and run read-only `demiflow forge context` '
    'queries only. Do not create, modify, or delete any files.'
)

MAX_FRAME_BYTES = 1024 * 1024
MAX_OUTPUT_BYTES = 16 * 1024 * 1024
MAX_STDERR_BYTES = 256 * 1024


def _parse_template(config: dict[str, Any]) -> list[str]:
    template = config.get('command_template')
    if template is not None:
        if isinstance(template, str):
            parts = shlex.split(template)
        elif isinstance(template, (list, tuple)) and all(isinstance(x, str) and x for x in template):
            parts = list(template)
        else:
            reject('command_template must be a non-empty string or list of strings', 'invalid_request')
        if not parts:
            reject('command_template must not be empty', 'invalid_request')
        return parts
    executable = config.get('executable')
    if not isinstance(executable, str) or not executable.strip():
        reject('Generic CLI configuration requires command_template or executable', 'invalid_request')
    extra_args = config.get('args', ())
    if not isinstance(extra_args, (list, tuple)) or not all(isinstance(x, str) for x in extra_args):
        reject('Generic CLI args must be a list of strings', 'invalid_request')
    return [executable, *extra_args]


def _render_command(
    raw_parts: list[str],
    *,
    executable: str,
    model: str,
    cwd: Path,
    home: Path,
    role: AgentRole,
    session_id: str,
) -> list[str]:
    mapping = {
        'executable': executable,
        'model': model,
        'cwd': str(cwd),
        'home': str(home),
        'role': role,
        'session_id': session_id,
    }
    rendered: list[str] = []
    for token in raw_parts:
        try:
            value = token.format_map(mapping)
        except (KeyError, ValueError) as exc:
            raise ForgeError(f'Invalid command_template placeholder: {exc}', code='invalid_request') from exc
        if value:
            rendered.append(value)
    if not rendered:
        reject('Rendered generic CLI command is empty', 'invalid_request')
    return rendered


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
            reject('Invalid fixed model channel boundary')
        sanitized = {
            k: v for k, v in config.items()
            if k not in {'native_credentials', 'credential_env', 'base_url', 'inherit_proxy'}
        }
        return model_boundary, sanitized
    boundary = config.get('_boundary')
    if boundary is not None:
        if (
            type(boundary) is not dict
            or set(boundary) != {'token'}
            or type(boundary['token']) is not str
            or len(boundary['token']) != 64
            or any(config.get(k) for k in ('base_url', 'credential_env', 'native_credentials', 'inherit_proxy'))
        ):
            reject('Restricted generic CLI requires a fixed model channel without upstream credentials')
    return boundary, dict(config)


class GenericCliSessionDriver(AgentSessionDriver):
    """Protocol driver for JSONL or plain-text stdout third-party CLI Coding Agents."""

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
        self._session_id: str | None = saved_session_id
        self._on_event = on_event
        self._on_approval = on_approval
        self._role: AgentRole = (
            'readonly' if launch_spec.env.get('DEMIFLOW_AGENT_ROLE') == 'readonly' else 'developer'
        )
        output_format = config.get('output_format', 'auto')
        if output_format not in {'auto', 'jsonl', 'text'}:
            reject('Generic CLI output_format must be auto, jsonl, or text', 'invalid_request')
        self._output_format: str = output_format
        input_format = config.get('input_format', 'jsonl' if config.get('multi_turn') else 'text')
        if input_format not in {'text', 'jsonl'}:
            reject('Generic CLI input_format must be text or jsonl', 'invalid_request')
        self._input_format: str = input_format
        self._multi_turn: bool = bool(config.get('multi_turn', False))
        self._started = False
        self._cancelled = False
        self._closed = False
        self._turn_seq = 0

    @property
    def session_id(self) -> str | None:
        return self._session_id

    def _emit(self, kind: str, payload: dict[str, Any]) -> None:
        if self._on_event is not None:
            self._on_event(AgentEvent(kind=kind, payload=payload))

    def start_or_resume(self, *, saved_session_id: str | None = None) -> str:
        resuming = bool(saved_session_id or self._session_id)
        if saved_session_id:
            self._session_id = saved_session_id
        if not self._session_id:
            self._session_id = 'generic-' + uuid.uuid4().hex[:16]
        if not self._started:
            self._started = True
            self._emit(
                'session.started',
                {
                    'session_id': self._session_id,
                    'agent': self._launch_spec.agent_name,
                    'resumed': resuming,
                    'role': self._role,
                },
            )
        return self._session_id

    def _encode_prompt(self, prompt: str) -> bytes:
        raw_prompt = text(prompt, 512 * 1024)
        dev_inst = str(
            self._config.get('_developer_instructions')
            or self._config.get('developer_instructions')
            or self._config.get('system_prompt')
            or ''
        ).strip()
        if dev_inst and self._turn_seq <= 1:
            raw_prompt = f'{dev_inst}\n\n{raw_prompt}'
        if self._role == 'readonly' and self._config.get('inject_role_prompt', True):
            raw_prompt = f'{READONLY_SYSTEM_BANNER}\n\n{raw_prompt}'
        if self._input_format == 'jsonl':
            frame = {
                'type': 'prompt',
                'session_id': self._session_id,
                'role': self._role,
                'prompt': raw_prompt,
            }
            return wire(frame, MAX_FRAME_BYTES) + b'\n'
        return raw_prompt.encode('utf-8') + (b'' if raw_prompt.endswith('\n') else b'\n')

    def _handle_jsonl_frame(
        self,
        raw_line: bytes,
        *,
        item_id: str,
        text_chunks: list[str],
        completed_texts: list[str],
        changed_files: list[str],
        usage: dict[str, Any],
    ) -> tuple[bool, str, str | None]:
        """Process one JSONL frame; return `(turn_done, status, fatal_error)`."""
        try:
            frame = decode(raw_line)
        except Exception as exc:
            raise ForgeError('Invalid JSONL frame from generic CLI agent', code='operation_failed') from exc

        kind = frame.get('type') or frame.get('kind') or ''
        sid = frame.get('session_id') or frame.get('sessionId')
        if isinstance(sid, str) and sid.strip() and sid != self._session_id:
            self._session_id = sid.strip()[:128]
            self._emit(
                'session.started',
                {
                    'session_id': self._session_id,
                    'agent': self._launch_spec.agent_name,
                    'resumed': False,
                    'role': self._role,
                },
            )

        if kind in {'session.started', 'session', 'system'}:
            return False, 'running', None

        if kind in {'message.delta', 'text_delta', 'delta'}:
            delta_text = frame.get('text', frame.get('delta', ''))
            if not isinstance(delta_text, str):
                reject('Generic CLI message.delta text must be a string')
            channel = frame.get('channel', 'answer')
            if channel == 'answer':
                text_chunks.append(delta_text)
            self._emit(
                'message.delta',
                {
                    'item_id': str(frame.get('item_id', item_id)),
                    'text': delta_text,
                    'channel': channel,
                },
            )
            return False, 'running', None

        if kind in {'message.completed', 'message', 'assistant', 'final', 'result'}:
            msg_text = frame.get('text', frame.get('result', ''))
            if not isinstance(msg_text, str):
                msg_text = json.dumps(msg_text, ensure_ascii=False)
            channel = frame.get('channel', 'answer')
            if channel == 'answer':
                completed_texts.append(msg_text)
            self._emit(
                'message.completed',
                {
                    'item_id': str(frame.get('item_id', item_id)),
                    'text': msg_text,
                    'channel': channel,
                },
            )
            if kind in {'final', 'result'}:
                if isinstance(frame.get('usage'), dict):
                    usage.update(frame['usage'])
                    self._emit('usage.observed', dict(usage))
                is_err = bool(frame.get('is_error') or frame.get('status') == 'failed')
                return (
                    self._multi_turn,
                    'failed' if is_err else 'completed',
                    str(frame.get('error') or msg_text)[:1024] if is_err else None,
                )
            return False, 'running', None

        if kind in {'tool.started', 'tool_use', 'tool_call'}:
            payload = {k: v for k, v in frame.items() if k not in {'type', 'kind'}}
            self._emit('tool.started', payload)
            return False, 'running', None

        if kind in {'tool.completed', 'tool_result'}:
            payload = {k: v for k, v in frame.items() if k not in {'type', 'kind'}}
            self._emit('tool.completed', payload)
            return False, 'running', None

        if kind == 'file.changed':
            paths = frame.get('paths', [])
            if isinstance(paths, list):
                for p in paths:
                    if isinstance(p, str) and p and p not in changed_files:
                        changed_files.append(p)
            elif isinstance(frame.get('path'), str) and frame['path'] and frame['path'] not in changed_files:
                changed_files.append(frame['path'])
            self._emit('file.changed', {'paths': list(changed_files)})
            return False, 'running', None

        if kind == 'item.updated':
            payload = {k: v for k, v in frame.items() if k not in {'type', 'kind'}}
            self._emit('item.updated', payload)
            return False, 'running', None

        if kind in {'usage.observed', 'usage'}:
            observed = frame.get('usage') if isinstance(frame.get('usage'), dict) else {
                k: v for k, v in frame.items() if k not in {'type', 'kind'}
            }
            usage.update(observed)
            self._emit('usage.observed', dict(observed))
            return False, 'running', None

        if kind == 'error':
            detail = str(frame.get('error') or frame.get('message') or 'Generic CLI reported error')[:1024]
            self._emit('error', {'error': detail})
            return False, 'failed', detail

        if kind == 'turn.completed':
            status = str(frame.get('status', 'completed'))
            if isinstance(frame.get('usage'), dict):
                usage.update(frame['usage'])
                self._emit('usage.observed', dict(usage))
            err = str(frame['error'])[:1024] if frame.get('error') else None
            return True, status, err

        # Unrecognized structured object in JSONL mode: surface as item.updated
        self._emit('item.updated', dict(frame))
        return False, 'running', None

    def send_turn(
        self,
        prompt: str,
        *,
        deadline: float | None = None,
        check_cancel: Callable[[], None] | None = None,
    ) -> AgentTurnOutput:
        if not self._started or not self._session_id:
            self.start_or_resume(saved_session_id=self._session_id)
        assert self._session_id is not None

        if not self._multi_turn and self._turn_seq > 0:
            reject('Single-shot generic CLI session cannot send multiple turns without restart', 'conflict')
        self._turn_seq += 1
        self._cancelled = False
        item_id = f'generic:{self._session_id}:{self._turn_seq}'
        encoded = self._encode_prompt(prompt)

        text_chunks: list[str] = []
        completed_texts: list[str] = []
        changed_files: list[str] = []
        usage: dict[str, Any] = {}
        stdout_buf = bytearray()
        stderr_buf = bytearray()
        total_stdout = 0
        total_stderr = 0
        write_offset = 0
        detected_mode: str | None = None if self._output_format == 'auto' else self._output_format
        turn_done = False
        turn_status = 'completed'
        fatal_error: str | None = None

        stdin = self._process.stdin
        stdout = self._process.stdout
        stderr = self._process.stderr

        with selectors.DefaultSelector() as selector:
            if stdin is not None and not stdin.closed:
                os.set_blocking(stdin.fileno(), False)
                selector.register(stdin, selectors.EVENT_WRITE, 'stdin')
            if stdout is not None and not stdout.closed:
                os.set_blocking(stdout.fileno(), False)
                selector.register(stdout, selectors.EVENT_READ, 'stdout')
            if stderr is not None and not stderr.closed:
                os.set_blocking(stderr.fileno(), False)
                selector.register(stderr, selectors.EVENT_READ, 'stderr')

            while selector.get_map() and not turn_done:
                if check_cancel is not None:
                    try:
                        check_cancel()
                    except BaseException:
                        self.cancel()
                        raise
                if self._cancelled:
                    turn_status = 'interrupted'
                    break
                if deadline is not None:
                    remaining = deadline - time.time()
                    if remaining <= 0:
                        self.cancel()
                        raise TimeoutError('Generic CLI turn exceeded its deadline')
                    wait_s = min(0.05, remaining)
                else:
                    wait_s = 0.05

                for key, _ in selector.select(wait_s):
                    if key.data == 'stdin':
                        try:
                            written = os.write(key.fd, encoded[write_offset:write_offset + 16384])
                            write_offset += written
                        except BlockingIOError:
                            continue
                        except BrokenPipeError:
                            write_offset = len(encoded)
                        if write_offset >= len(encoded):
                            selector.unregister(key.fileobj)
                            if not self._multi_turn:
                                try:
                                    stdin.close()
                                except OSError:
                                    pass
                        continue

                    chunk = os.read(key.fd, 65536)
                    if not chunk:
                        selector.unregister(key.fileobj)
                        continue

                    if key.data == 'stderr':
                        total_stderr += len(chunk)
                        if total_stderr > MAX_STDERR_BYTES:
                            reject('Generic CLI stderr exceeded byte budget', 'resource_limit')
                        stderr_buf.extend(chunk)
                        continue

                    total_stdout += len(chunk)
                    if total_stdout > MAX_OUTPUT_BYTES:
                        reject('Generic CLI stdout exceeded byte budget', 'resource_limit')
                    stdout_buf.extend(chunk)

                    if detected_mode == 'text':
                        decoded = stdout_buf.decode('utf-8', errors='replace')
                        stdout_buf.clear()
                        text_chunks.append(decoded)
                        self._emit('message.delta', {'item_id': item_id, 'text': decoded, 'channel': 'answer'})
                        continue

                    while True:
                        nl = stdout_buf.find(b'\n')
                        if nl < 0:
                            if len(stdout_buf) > MAX_FRAME_BYTES:
                                if detected_mode is None:
                                    detected_mode = 'text'
                                    decoded = stdout_buf.decode('utf-8', errors='replace')
                                    stdout_buf.clear()
                                    text_chunks.append(decoded)
                                    self._emit(
                                        'message.delta',
                                        {'item_id': item_id, 'text': decoded, 'channel': 'answer'},
                                    )
                                else:
                                    reject('Generic CLI JSONL frame exceeded byte budget', 'resource_limit')
                            break
                        line = bytes(stdout_buf[:nl]).strip()
                        raw_with_nl = bytes(stdout_buf[:nl + 1])
                        del stdout_buf[:nl + 1]
                        if not line:
                            if detected_mode == 'text':
                                text_chunks.append('\n')
                            continue
                        if detected_mode is None:
                            if line.startswith(b'{') and line.endswith(b'}'):
                                try:
                                    decode(line)
                                    detected_mode = 'jsonl'
                                except Exception:
                                    detected_mode = 'text'
                            else:
                                detected_mode = 'text'
                            if detected_mode == 'text':
                                decoded = (raw_with_nl + bytes(stdout_buf)).decode('utf-8', errors='replace')
                                stdout_buf.clear()
                                text_chunks.append(decoded)
                                self._emit(
                                    'message.delta',
                                    {'item_id': item_id, 'text': decoded, 'channel': 'answer'},
                                )
                                break
                        done, status, err = self._handle_jsonl_frame(
                            line,
                            item_id=item_id,
                            text_chunks=text_chunks,
                            completed_texts=completed_texts,
                            changed_files=changed_files,
                            usage=usage,
                        )
                        if status == 'failed' and err:
                            turn_status = 'failed'
                            fatal_error = err
                        if done:
                            turn_done = True
                            if status in {'completed', 'interrupted', 'failed'}:
                                turn_status = status
                            break

        # Process any trailing non-newline-terminated bytes on EOF
        if stdout_buf and not self._cancelled:
            tail = bytes(stdout_buf)
            stdout_buf.clear()
            if detected_mode == 'jsonl':
                stripped = tail.strip()
                if stripped:
                    _, status, err = self._handle_jsonl_frame(
                        stripped,
                        item_id=item_id,
                        text_chunks=text_chunks,
                        completed_texts=completed_texts,
                        changed_files=changed_files,
                        usage=usage,
                    )
                    if status == 'failed' and err:
                        turn_status = 'failed'
                        fatal_error = err
            else:
                detected_mode = 'text'
                decoded = tail.decode('utf-8', errors='replace')
                text_chunks.append(decoded)
                self._emit('message.delta', {'item_id': item_id, 'text': decoded, 'channel': 'answer'})

        exit_code: int | None = None
        if not self._multi_turn or self._process.poll() is not None:
            wait_timeout = max(0.1, min(5.0, (deadline - time.time()) if deadline is not None else 5.0))
            try:
                exit_code = self._process.wait(timeout=wait_timeout)
            except Exception:
                exit_code = self._process.poll()

        if self._cancelled or turn_status == 'interrupted':
            output_text = '\n'.join(completed_texts) if completed_texts else ''.join(text_chunks)
            self._emit(
                'turn.completed',
                {'session_id': self._session_id, 'status': 'interrupted', 'exit_code': exit_code},
            )
            return AgentTurnOutput(
                session_id=self._session_id,
                output_text=output_text,
                changed_files=tuple(changed_files),
                usage=usage,
                interrupted=True,
                raw_result={'exit_code': exit_code, 'format': detected_mode or 'text'},
            )

        stderr_tail = bytes(stderr_buf).decode('utf-8', errors='replace').strip()[-400:]
        if (exit_code is not None and exit_code != 0) or turn_status == 'failed':
            detail = fatal_error or f'Generic CLI agent exited with code {exit_code}'
            if stderr_tail and stderr_tail not in detail:
                detail = f'{detail}: {stderr_tail}'
            self._emit('error', {'error': detail, 'exit_code': exit_code})
            self._emit(
                'turn.completed',
                {'session_id': self._session_id, 'status': 'failed', 'exit_code': exit_code, 'error': detail},
            )
            raise ForgeError(detail, code='operation_failed')

        output_text = '\n'.join(completed_texts) if completed_texts else ''.join(text_chunks)
        if not completed_texts and output_text:
            self._emit(
                'message.completed',
                {'item_id': item_id, 'text': output_text, 'channel': 'answer'},
            )
        self._emit(
            'turn.completed',
            {'session_id': self._session_id, 'status': 'completed', 'exit_code': exit_code},
        )
        return AgentTurnOutput(
            session_id=self._session_id,
            output_text=output_text,
            changed_files=tuple(changed_files),
            usage=usage,
            interrupted=False,
            raw_result={'exit_code': exit_code, 'format': detected_mode or 'text'},
        )

    def cancel(self) -> None:
        self._cancelled = True
        if self._process.poll() is None:
            try:
                self._process.terminate()
            except OSError:
                pass

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        for stream in (self._process.stdin, self._process.stdout, self._process.stderr):
            if stream is not None:
                try:
                    stream.close()
                except OSError:
                    pass


class GenericCliAdapter(AgentAdapter):
    """Extensible adapter for onboarding any JSONL or standard CLI Coding Agent."""

    name = 'generic_cli'
    capabilities = AgentCapabilities(
        supports_resume=False,
        supports_compact=False,
        supports_pre_tool_approval=False,
        supports_steer=False,
        uses_rpc_model_broker=False,
    )
    # The generic launch forwards no reasoning effort, so every host level is accepted as configured.
    settings = AgentSettings(label='Generic CLI', efforts=('off', 'low', 'medium', 'high', 'xhigh', 'max'))

    def default_private_read_paths(self, config: dict[str, Any] | None = None) -> tuple[Path, ...]:
        if not config:
            return ()
        extra = config.get('private_read_paths', ())
        if not isinstance(extra, (list, tuple)):
            return ()
        return tuple(Path(p).absolute() for p in extra if isinstance(p, (str, Path)) and str(p))

    def runtime_paths(self, config: dict[str, Any]) -> tuple[Path, ...]:
        parts = _parse_template(config)
        exe_str = config.get('executable') or parts[0]
        paths: list[Path] = []
        if isinstance(exe_str, str) and exe_str and '{' not in exe_str:
            exe = Path(exe_str).resolve()
            if exe.exists():
                paths.append(exe.parent.parent if exe.suffix == '.js' else exe)
        for p in config.get('runtime_paths', ()):
            cand = Path(p).resolve()
            if cand.exists() and cand not in paths:
                paths.append(cand)
        return tuple(paths)

    def validate_installation(self, config: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(config, dict):
            reject('Generic CLI configuration must be a mapping', 'invalid_request')
        parts = _parse_template(config)
        exe_token = config.get('executable') if isinstance(config.get('executable'), str) else parts[0]
        if '{executable}' in parts[0] and not isinstance(config.get('executable'), str):
            reject('command_template uses {executable} without configured executable', 'invalid_request')
        resolved_first = parts[0].replace('{executable}', str(config.get('executable', '')))
        exe_path = Path(resolved_first)
        if not exe_path.is_absolute() or not exe_path.is_file() or not os.access(exe_path, os.X_OK):
            reject('Generic CLI executable must be an installed executable absolute path', 'inspection_incomplete')
        version = config.get('version', '')
        if version and qualified_versions(self.name) and not is_qualified(self.name, version):
            reject('Generic CLI version has not been qualified', 'inspection_incomplete')
        model = str(config.get('model', ''))
        if model:
            text(model, 128)
        return {
            'agent': self.name,
            'executable': str(exe_path.resolve()),
            'version': str(version),
            'model': model,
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
        self.validate_installation(config)
        boundary, clean_cfg = _extract_boundary(config, model_boundary)

        home = Path(home)
        cwd = Path(cwd)
        home.mkdir(parents=True, mode=0o700, exist_ok=True)
        (home / 'tmp').mkdir(mode=0o700, exist_ok=True)

        parts = _parse_template(clean_cfg)
        exe_str = str(clean_cfg.get('executable') or parts[0])
        model_str = str(clean_cfg.get('model', ''))
        command = _render_command(
            parts,
            executable=exe_str,
            model=model_str,
            cwd=cwd,
            home=home,
            role=role,
            session_id=str(clean_cfg.get('session_id', '')),
        )

        env: dict[str, str] = {
            'PATH': f"{Path(command[0]).parent}:/usr/local/bin:/usr/bin:/bin",
            'HOME': str(home),
            'TMPDIR': str(home / 'tmp'),
            'LANG': 'C.UTF-8',
            'DEMIFLOW_AGENT_ROLE': role,
        }
        if role == 'readonly':
            env['DEMIFLOW_READONLY'] = '1'

        eff_python = project_python or (
            Path(clean_cfg['_project_python']) if clean_cfg.get('_project_python') else None
        )
        if eff_python is not None:
            py_path = Path(eff_python)
            env['PATH'] = f"{py_path.parent}:{env['PATH']}"
            env['DEMIFLOW_PROJECT_PYTHON'] = str(py_path)

        eff_shim = shim_bin or (Path(clean_cfg['_shim_bin']) if clean_cfg.get('_shim_bin') else None)
        if eff_shim is not None:
            env['PATH'] = f"{Path(eff_shim)}:{env['PATH']}"

        if boundary is not None:
            env['DEMIFLOW_MODEL_TOKEN'] = boundary['token']
            env['OPENAI_API_KEY'] = boundary['token']
            env['OPENAI_BASE_URL'] = 'http://__DEMIFLOW_MODEL_ENDPOINT__/v1'
        else:
            env.update(proxy_environment(clean_cfg))
            if clean_cfg.get('base_url'):
                env['OPENAI_BASE_URL'] = str(clean_cfg['base_url'])
            if clean_cfg.get('credential_env'):
                cred_key = str(clean_cfg['credential_env'])
                if cred_key not in os.environ:
                    reject('Configured generic CLI model credential is unavailable', 'inspection_incomplete')
                env[cred_key] = os.environ[cred_key]

        extra_env = clean_cfg.get('env')
        if isinstance(extra_env, dict):
            for k, v in extra_env.items():
                if isinstance(k, str) and isinstance(v, str) and k not in {'HOME', 'TMPDIR', 'PATH'}:
                    env[k] = v

        return AgentLaunchSpec(
            agent_name=self.name,
            command=command,
            env=env,
            cwd=cwd,
            private_home=home,
            private_read_paths=self.default_private_read_paths(clean_cfg),
            runtime_paths=self.runtime_paths(clean_cfg),
            model=model_str,
            version=str(clean_cfg.get('version', '')),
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
        return GenericCliSessionDriver(
            process,
            launch_spec,
            config,
            saved_session_id=saved_session_id,
            on_event=on_event,
            on_approval=on_approval,
        )


__all__ = [
    'GenericCliAdapter',
    'GenericCliSessionDriver',
    'READONLY_SYSTEM_BANNER',
]
