"""Authenticated Unix-socket sandbox control channel owned by Forge (`forge.sandbox`)."""
from __future__ import annotations

from contextlib import nullcontext
import hmac
import os
from pathlib import Path
import secrets
import socket
import tempfile
import threading

from demiflow.forge.schema import reject
from demiflow.forge.wire import decode, wire


class BridgeServer:
    """Bounded turn-scoped control IPC owned by Forge for sandboxed CLI subcommands.

    The sandboxed `demiflow forge` CLI shim and the business-Python test runner receive only a
    loopback relay endpoint and a one-turn capability token. Every request is verified against
    token, turn_id, epoch, active-turn check, and fixed Forge RPC methods (`forge/layout`,
    `forge/input`, `forge/projects`, `forge/review`, `forge/tests`). Domain operations owned by
    upper layers (checked flow registration, review, project catalog, test-run records) arrive as
    host callbacks. No MCP server or Workbench-proprietary tool protocol is exposed.
    """

    def __init__(self, input_access, *, delivery_review=None, project_root=None, protected_snapshot=None,
                 catalog=None, allowed_read_roots=None, denied_paths=(), register_flow=None, test_run=None):
        self.lock = threading.Lock()
        self.input_access = input_access
        self.catalog = catalog
        self.register_flow = register_flow
        self.test_run = test_run
        self.protected_snapshot = self._control_snapshot(project_root, protected_snapshot)
        self.delivery_review = delivery_review
        self.project_root = Path(project_root).absolute() if project_root is not None else None
        self.allowed_read_roots = allowed_read_roots
        self.denied_paths = tuple(denied_paths or ())
        self.token = secrets.token_urlsafe(32)
        self.directory = Path(tempfile.mkdtemp(prefix='demiflow-dev-control-'))
        self.path = self.directory / 'bridge.sock'
        self.socket = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.socket.bind(str(self.path))
        os.chmod(self.path, 0o600)
        self.socket.listen(4)
        self.socket.settimeout(.2)
        self.stopping = threading.Event()
        self.count = 0
        self.authorized_layout_paths: set[str] = set()
        self.thread = threading.Thread(target=self._run, name='development-control', daemon=True)
        self.thread.start()

    @staticmethod
    def _control_snapshot(root, snapshot):
        if snapshot is None and root is not None:
            from demiflow.forge.project_io import capture_control_snapshot
            return capture_control_snapshot(root)
        return snapshot

    def finish_turn(self) -> list[str]:
        with self.lock:
            self.input_access = self.catalog = self.delivery_review = self.project_root = self.protected_snapshot = None
            self.register_flow = self.test_run = None
            self.allowed_read_roots = None
            self.denied_paths = ()
            paths = sorted(self.authorized_layout_paths)
            self.authorized_layout_paths.clear()
            return paths

    def _record_layout_paths(self, action, answer):
        if not isinstance(answer, dict):
            return
        recorded: set[str] = set()
        if action == 'ensure_dirs':
            for d in answer.get('created') or ():
                if isinstance(d, str) and d:
                    recorded.add(d)
        elif action == 'move_path':
            for key in ('src', 'dst'):
                val = answer.get(key)
                if isinstance(val, str) and val:
                    recorded.add(val)
        elif action == 'remove_path':
            for p in answer.get('removed') or ():
                if isinstance(p, str) and p:
                    recorded.add(p)
        elif action in ('register_flow', 'bind_params'):
            params = answer.get('params')
            if isinstance(params, str) and params:
                recorded.add(params)
            elif isinstance(params, list):
                recorded.update(p for p in params if isinstance(p, str) and p)
        elif action == 'sync_env_example':
            recorded.add('.env.example')
            if answer.get('gitignore_updated'):
                recorded.add('.gitignore')
        self.authorized_layout_paths.update(recorded)

    def set_turn(self, input_access, *, delivery_review=None, project_root=None, protected_snapshot=None,
                 catalog=None, allowed_read_roots=None, denied_paths=(), register_flow=None, test_run=None):
        with self.lock:
            self.input_access = input_access
            self.protected_snapshot = self._control_snapshot(project_root, protected_snapshot)
            self.catalog = catalog
            self.register_flow = register_flow
            self.test_run = test_run
            self.delivery_review = delivery_review
            self.project_root = Path(project_root).absolute() if project_root is not None else None
            self.allowed_read_roots = allowed_read_roots
            self.denied_paths = tuple(denied_paths or ())
            self.count = 0
            if input_access is not None:
                self.authorized_layout_paths.clear()

    def _answer(self, request):
        with self.lock:
            active = self.input_access
            if (active is None or type(request) is not dict or set(request) != {'token', 'turn_id', 'epoch', 'method', 'params'}
                    or type(request['token']) is not str or not hmac.compare_digest(request['token'], self.token)
                    or (request['turn_id'], request['epoch']) != (active.tid, active.epoch)):
                reject('Development control capability does not match this turn', 'not_found')
            active.require_active()
        return self.dispatch(request['method'], request['params'], active)

    def dispatch(self, method, params, active):
        from demiflow.forge.project_workspace import run_project_layout
        from demiflow.forge.project_io import guarded_control_writes

        with self.lock:
            if active is None or active is not self.input_access:
                reject('Development control capability does not match this turn', 'not_found')
            active.require_active()
            if method == 'forge/layout':
                if self.project_root is None:
                    reject('Project layout updates require an active editable project turn', 'operation_rejected')
                if type(params) is not dict:
                    reject('Invalid forge/layout parameters', 'invalid_request')
                action = params.get('action')
                guard = nullcontext()
                if action in ('register_workflow', 'register_flow', 'bind_params', 'unregister_flow', 'slim_manifest'):
                    guard = guarded_control_writes(self.project_root, self.protected_snapshot, active.require_active)
                with guard:
                    if action in ('register_flow', 'bind_params'):
                        answer = self._register_flow(params, rebind=action == 'bind_params')
                    else:
                        answer = run_project_layout(
                            self.project_root,
                            params,
                            allowed_roots=self.allowed_read_roots,
                            denied_paths=self.denied_paths,
                        )
                self._record_layout_paths(action, answer)
                return answer
            if method == 'forge/review':
                if self.delivery_review is None:
                    reject('Independent review is not available on this turn', 'operation_rejected')
                if type(params) is not dict:
                    reject('Invalid forge/review parameters', 'invalid_request')
                return self.delivery_review(params)
            if method == 'forge/projects':
                if self.catalog is None:
                    reject('Registered project catalog is not configured on this host', 'operation_rejected')
                if type(params) is not dict:
                    reject('Invalid forge/projects parameters', 'invalid_request')
                return self.catalog(params)
            if method == 'forge/tests':
                if self.test_run is None:
                    reject('Test runs are not recorded on this turn', 'operation_rejected')
                if type(params) is not dict:
                    reject('Invalid forge/tests parameters', 'invalid_request')
                return self.test_run(params)
        if method == 'forge/input':
            return active.invoke(params)
        reject('Unsupported development control operation')

    def _register_flow(self, params, *, rebind=False):
        """Run checked flow registration (or a checked rebind) through the host callback; caller holds `self.lock`."""
        from demiflow.forge.project_workspace import single_binding

        if self.register_flow is None:
            reject('Flow registration is not available on this turn', 'operation_rejected')
        entry = params.get('entry')
        parameters = params.get('params')
        if not isinstance(entry, str) or not entry:
            reject('register_flow requires entry (e.g. flows/demo.py:run)', 'invalid_request')
        if parameters is not None and not isinstance(parameters, str):
            reject('params must be a relative JSON path', 'invalid_request')
        options = dict(params=parameters, allowed_roots=self.allowed_read_roots, denied_paths=self.denied_paths)
        if rebind:
            replaces = params.get('old_params')
            if not isinstance(parameters, str) or not parameters or (replaces is not None and not isinstance(replaces, str)):
                reject('bind_params requires entry, params and an optional old_params path', 'invalid_request')
            options['replaces'] = replaces if replaces is not None else single_binding(self.project_root, entry)
        return self.register_flow(self.project_root, entry, **options)

    def _run(self):
        while not self.stopping.is_set():
            try:
                connection, _ = self.socket.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            with connection:
                connection.settimeout(2)
                try:
                    with self.lock:
                        if self.count >= 256:
                            reject('Development control request budget exceeded', 'resource_limit')
                        self.count += 1
                    with connection.makefile('rb') as stream:
                        raw = stream.readline(65537)
                    if len(raw) > 65536 or not raw.endswith(b'\n'):
                        reject('Development control frame exceeds budget')
                    result = dict(result=self._answer(decode(raw)))
                except Exception as exc:
                    result = dict(error=dict(code=-32602, message=str(exc)[:2048]))
                try:
                    connection.sendall(wire(result, 65536) + b'\n')
                except OSError:
                    pass

    def close(self):
        self.stopping.set()
        self.socket.close()
        self.thread.join(timeout=3)
        try:
            self.path.unlink()
        except FileNotFoundError:
            pass
        try:
            self.directory.rmdir()
        except OSError:
            pass


ControlServer = BridgeServer
