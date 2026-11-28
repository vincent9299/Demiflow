"""Dedicated session subreaper child process (`python -B -m demiflow.forge.runtime.session.subreaper`).

CRITICAL INVARIANT:
`prctl(PR_SET_CHILD_SUBREAPER)` MUST NEVER be called in the caller's own process
(such as the multi-threaded Workbench HTTP server), where it would steal `waitpid`
events from sibling Jupyter or Pipeline Run workers. Instead, every `ManagedSession`
spawns a lightweight dedicated `subreaper` process that sets `PR_SET_CHILD_SUBREAPER = 36`
exclusively on itself, launches the managed Agent in its own session (`start_new_session=True`
PGID), passes stdio descriptors back to the parent over an `AF_UNIX` socketpair, and
terminates + reaps the entire process group and any reparented orphan grandchildren.
"""
from __future__ import annotations

import ctypes
from dataclasses import asdict
import json
import os
from pathlib import Path
import select
import signal
import socket
import struct
import subprocess
import sys
import threading
import time
from typing import Any, Iterable, Sequence

from demiflow.forge.runtime.sandbox.backends import select_backend
from demiflow.forge.runtime.sandbox.sandbox import SandboxSpec
from demiflow.forge.schema import ForgeError
from .contracts import CleanupStatus

PR_SET_CHILD_SUBREAPER = 36
PR_GET_CHILD_SUBREAPER = 37
_MAX_FRAME_BYTES = 8 * 1024 * 1024
_SPEC_TUPLE_FIELDS = (
    'read_paths',
    'write_paths',
    'runtime_paths',
    'protected_paths',
    'denied_paths',
    'traversal_paths',
)


def get_child_subreaper() -> int:
    """Read `PR_GET_CHILD_SUBREAPER` (0 or 1) for the current process without mutating it."""
    if not sys.platform.startswith('linux'):
        return 0
    libc = ctypes.CDLL(None, use_errno=True)
    flag = ctypes.c_int(0)
    rc = libc.prctl(PR_GET_CHILD_SUBREAPER, ctypes.byref(flag), 0, 0, 0)
    if rc != 0:
        err = ctypes.get_errno()
        raise OSError(err, os.strerror(err))
    return int(flag.value)


def _enable_child_subreaper() -> None:
    """Enable `PR_SET_CHILD_SUBREAPER` strictly inside the dedicated subreaper child."""
    if not sys.platform.startswith('linux'):
        return
    libc = ctypes.CDLL(None, use_errno=True)
    rc = libc.prctl(PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0)
    if rc != 0:
        err = ctypes.get_errno()
        raise OSError(err, f'prctl(PR_SET_CHILD_SUBREAPER) failed: {os.strerror(err)}')


def _send_frame(sock: socket.socket, payload: dict[str, Any], fds: Sequence[int] = ()) -> None:
    raw = json.dumps(payload, separators=(',', ':')).encode('utf-8')
    if len(raw) > _MAX_FRAME_BYTES:
        raise ValueError('Subreaper IPC frame exceeds maximum size')
    frame = struct.pack('!I', len(raw)) + raw
    if fds:
        sent = socket.send_fds(sock, [frame[:32768]], list(fds))
        if sent < len(frame):
            sock.sendall(frame[sent:])
    else:
        sock.sendall(frame)


def _recv_frame(sock: socket.socket, *, max_fds: int = 4) -> tuple[dict[str, Any] | None, list[int]]:
    if max_fds > 0:
        hdr, fds, _, _ = socket.recv_fds(sock, 4, max_fds)
    else:
        hdr = sock.recv(4)
        fds = []
    if not hdr:
        for fd in fds:
            try:
                os.close(fd)
            except OSError:
                pass
        return None, []
    buf = bytearray(hdr)
    while len(buf) < 4:
        chunk = sock.recv(4 - len(buf))
        if not chunk:
            for fd in fds:
                try:
                    os.close(fd)
                except OSError:
                    pass
            return None, []
        buf.extend(chunk)
    (length,) = struct.unpack('!I', bytes(buf))
    if length > _MAX_FRAME_BYTES:
        for fd in fds:
            try:
                os.close(fd)
            except OSError:
                pass
        raise ValueError('Subreaper IPC frame exceeds maximum size')
    body = bytearray()
    while len(body) < length:
        chunk = sock.recv(min(65536, length - len(body)))
        if not chunk:
            for fd in fds:
                try:
                    os.close(fd)
                except OSError:
                    pass
            raise ConnectionError('Incomplete subreaper IPC frame')
        body.extend(chunk)
    return json.loads(body.decode('utf-8')), list(fds)


def _descendant_pids(owner_pid: int) -> list[int]:
    """Return all current descendant PIDs of `owner_pid` observed via `/proc`."""
    if not Path('/proc').is_dir():
        return []
    pending = [owner_pid]
    seen: set[int] = set()
    descendants: list[int] = []
    while pending:
        pid = pending.pop()
        if pid in seen:
            continue
        seen.add(pid)
        if pid != owner_pid:
            descendants.append(pid)
        task_dir = f'/proc/{pid}/task'
        try:
            with os.scandir(task_dir) as tasks:
                for entry in tasks:
                    children_file = f'{entry.path}/children'
                    try:
                        with open(children_file, 'rb') as fp:
                            raw = fp.read(65536)
                        for tok in raw.split():
                            child_pid = int(tok)
                            if child_pid not in seen:
                                pending.append(child_pid)
                    except (OSError, ValueError):
                        continue
        except OSError:
            continue
    return descendants


def _deserialize_sandbox_spec(data: dict[str, Any]) -> SandboxSpec:
    kwargs = dict(data)
    for key in _SPEC_TUPLE_FIELDS:
        if key in kwargs and kwargs[key] is not None:
            kwargs[key] = tuple(kwargs[key])
    return SandboxSpec(**kwargs)


class _TrackedProcess:
    def __init__(self, proc_id: int, popen: subprocess.Popen[bytes], pid: int, pgid: int) -> None:
        self.proc_id = proc_id
        self.popen = popen
        self.pid = pid
        self.pgid = pgid
        self.returncode: int | None = None

    def sync_poll(self) -> int | None:
        if self.returncode is not None:
            return self.returncode
        rc = self.popen.poll()
        if rc is not None:
            self.returncode = rc
        return self.returncode


class _SubreaperDaemon:
    """Event loop running inside the dedicated subreaper child process."""

    def __init__(self, sock: socket.socket) -> None:
        self._sock = sock
        self._next_id = 0
        self._processes: dict[int, _TrackedProcess] = {}
        self._by_pid: dict[int, _TrackedProcess] = {}
        self._pgids: set[int] = set()
        self._my_pid = os.getpid()
        self._my_pgid = os.getpgrp()

    def _record_waitstatus(self, pid: int, status: int) -> None:
        tracked = self._by_pid.get(pid)
        if tracked is not None and tracked.returncode is None:
            rc = os.waitstatus_to_exitcode(status)
            tracked.returncode = rc
            tracked.popen.returncode = rc

    def _reap_nonblocking(self) -> bool:
        """Reap any exited children/grandchildren without blocking.

        Returns True if the kernel reports `ECHILD` (zero unwaited children remain).
        """
        for tracked in self._processes.values():
            tracked.sync_poll()
        while True:
            try:
                pid, status = os.waitpid(-1, os.WNOHANG)
            except ChildProcessError:
                return True
            if pid == 0:
                return False
            self._record_waitstatus(pid, status)

    def _signal_tree(self, pgids: Iterable[int], sig: int) -> None:
        for pgid in set(pgids):
            if pgid > 1 and pgid != self._my_pgid:
                try:
                    os.killpg(pgid, sig)
                except (ProcessLookupError, PermissionError, OSError):
                    pass
        for pid in _descendant_pids(self._my_pid):
            try:
                child_pgid = os.getpgid(pid)
                if child_pgid > 1 and child_pgid != self._my_pgid:
                    os.killpg(child_pgid, sig)
            except (ProcessLookupError, PermissionError, OSError):
                pass
            try:
                os.kill(pid, sig)
            except (ProcessLookupError, PermissionError, OSError):
                pass

    def _terminate_and_reap_all(self, *, grace_seconds: float = 0.3, reap_timeout: float = 5.0) -> CleanupStatus:
        """SIGTERM -> grace wait -> SIGKILL -> waitpid(-1) loop over all owned children & orphans."""
        if self._reap_nonblocking() and not _descendant_pids(self._my_pid):
            return 'complete'

        self._signal_tree(self._pgids, signal.SIGTERM)
        grace_deadline = time.monotonic() + max(0.0, float(grace_seconds))
        while time.monotonic() < grace_deadline:
            if self._reap_nonblocking() and not _descendant_pids(self._my_pid):
                return 'complete'
            time.sleep(0.01)

        reap_deadline = time.monotonic() + max(0.1, float(reap_timeout))
        while time.monotonic() < reap_deadline:
            self._signal_tree(self._pgids, signal.SIGKILL)
            if self._reap_nonblocking() and not _descendant_pids(self._my_pid):
                return 'complete'
            time.sleep(0.015)

        if self._reap_nonblocking() and not _descendant_pids(self._my_pid):
            return 'complete'
        return 'unconfirmed'

    def _handle_spawn(self, req: dict[str, Any]) -> tuple[dict[str, Any], list[int], list[Any]]:
        self._reap_nonblocking()
        command = [str(x) for x in req['command']]
        env = {str(k): str(v) for k, v in (req.get('env') or {}).items()}
        cwd = str(req['cwd'])
        mode = str(req.get('mode') or 'restricted')
        stdin_pipe = bool(req.get('stdin_pipe', True))

        if mode == 'restricted':
            spec_data = req.get('sandbox_spec')
            if not isinstance(spec_data, dict):
                raise ValueError('Restricted spawn requires sandbox_spec')
            spec = _deserialize_sandbox_spec(spec_data)
            backend = select_backend()
            proc = backend.launch(
                command,
                spec=spec,
                env=env,
                cwd=cwd,
                control_socket=req.get('control_socket'),
                model_socket=req.get('model_socket'),
            )
        elif mode == 'trusted_local':
            proc = subprocess.Popen(
                command,
                cwd=cwd,
                env=env,
                stdin=subprocess.PIPE if stdin_pipe else subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                close_fds=True,
                start_new_session=True,
            )
            proc.execution_assurance = 'trusted_local'  # type: ignore[attr-defined]
            proc.execution_evidence = None  # type: ignore[attr-defined]
        else:
            raise ValueError(f'Unsupported session mode: {mode!r}')

        try:
            pgid = os.getpgid(proc.pid)
        except ProcessLookupError:
            pgid = proc.pid

        self._next_id += 1
        proc_id = self._next_id
        tracked = _TrackedProcess(proc_id, proc, proc.pid, pgid)
        self._processes[proc_id] = tracked
        self._by_pid[proc.pid] = tracked
        self._pgids.add(pgid)

        streams: list[Any] = []
        fds: list[int] = []
        for stream in (proc.stdin, proc.stdout, proc.stderr):
            if stream is not None:
                fds.append(stream.fileno())
                streams.append(stream)
        proc.stdin = None
        proc.stdout = None
        proc.stderr = None

        reply = {
            'ok': True,
            'proc_id': proc_id,
            'pid': proc.pid,
            'pgid': pgid,
            'has_stdin': bool(stdin_pipe and len(fds) == 3),
            # Every launch path above states its own assurance; none is assumed.
            'execution_assurance': proc.execution_assurance,
            'execution_evidence': proc.execution_evidence,
        }
        return reply, fds, streams

    def run(self) -> int:
        _enable_child_subreaper()
        # Install a no-op SIGCHLD handler so select() wakes immediately when children exit.
        signal.signal(signal.SIGCHLD, lambda _signum, _frame: None)
        try:
            while True:
                self._reap_nonblocking()
                try:
                    ready, _, _ = select.select([self._sock], [], [], 0.2)
                except InterruptedError:
                    continue
                if not ready:
                    continue
                req, extra_fds = _recv_frame(self._sock, max_fds=0)
                for fd in extra_fds:
                    try:
                        os.close(fd)
                    except OSError:
                        pass
                if req is None:
                    # Parent closed control socket or crashed; terminate & reap everything.
                    self._terminate_and_reap_all(grace_seconds=0.1, reap_timeout=3.0)
                    return 0

                op = req.get('op')
                if op == 'ping':
                    _send_frame(self._sock, {
                        'ok': True,
                        'subreaper_pid': self._my_pid,
                        'is_subreaper': bool(get_child_subreaper() == 1) if sys.platform.startswith('linux') else True,
                    })
                elif op == 'spawn':
                    streams_to_close: list[Any] = []
                    try:
                        reply, fds, streams_to_close = self._handle_spawn(req)
                        _send_frame(self._sock, reply, fds)
                    except BaseException as exc:
                        _send_frame(self._sock, {
                            'ok': False,
                            'error': f'{type(exc).__name__}: {exc}',
                            'code': getattr(exc, 'code', 'operation_failed'),
                        })
                    finally:
                        for st in streams_to_close:
                            try:
                                st.close()
                            except OSError:
                                pass
                elif op == 'poll':
                    self._reap_nonblocking()
                    proc_id = int(req['proc_id'])
                    tracked = self._processes.get(proc_id)
                    _send_frame(self._sock, {
                        'ok': True,
                        'returncode': tracked.returncode if tracked is not None else -1,
                    })
                elif op == 'signal_proc':
                    proc_id = int(req['proc_id'])
                    sig = int(req['sig'])
                    tracked = self._processes.get(proc_id)
                    if tracked is not None and tracked.returncode is None:
                        try:
                            os.killpg(tracked.pgid, sig)
                        except (ProcessLookupError, PermissionError, OSError):
                            pass
                        for cpid in _descendant_pids(tracked.pid):
                            try:
                                os.kill(cpid, sig)
                            except (ProcessLookupError, PermissionError, OSError):
                                pass
                    _send_frame(self._sock, {'ok': True})
                elif op == 'terminate_all':
                    cleanup = self._terminate_and_reap_all(
                        grace_seconds=float(req.get('grace_seconds', 0.25)),
                        reap_timeout=float(req.get('reap_timeout', 5.0)),
                    )
                    _send_frame(self._sock, {'ok': True, 'cleanup': cleanup})
                elif op == 'shutdown':
                    cleanup = self._terminate_and_reap_all(
                        grace_seconds=float(req.get('grace_seconds', 0.25)),
                        reap_timeout=float(req.get('reap_timeout', 5.0)),
                    )
                    _send_frame(self._sock, {'ok': True, 'cleanup': cleanup})
                    return 0
                else:
                    _send_frame(self._sock, {'ok': False, 'error': f'Unknown subreaper op: {op!r}'})
        finally:
            # Exiting releases the unit lease this process may hold: only after every descendant is reaped.
            while self._terminate_and_reap_all(grace_seconds=0.05, reap_timeout=2.0) != 'complete':
                pass
            try:
                self._sock.close()
            except OSError:
                pass


class SupervisedProcess:
    """`subprocess.Popen`-compatible handle backed by real stdio pipes and `SubreaperSupervisor`."""

    def __init__(
        self,
        supervisor: SubreaperSupervisor,
        *,
        proc_id: int,
        pid: int,
        pgid: int,
        args: list[str],
        stdin: Any,
        stdout: Any,
        stderr: Any,
        execution_assurance: str = 'trusted_local',
        execution_evidence: dict[str, Any] | None = None,
    ) -> None:
        self._supervisor = supervisor
        self._proc_id = proc_id
        self.pid = pid
        self.pgid = pgid
        self.args = list(args)
        self.stdin = stdin
        self.stdout = stdout
        self.stderr = stderr
        self.execution_assurance = execution_assurance
        self.execution_evidence = execution_evidence
        self._returncode: int | None = None

    @property
    def returncode(self) -> int | None:
        return self._returncode

    @returncode.setter
    def returncode(self, value: int | None) -> None:
        self._returncode = value

    def poll(self) -> int | None:
        if self._returncode is not None:
            return self._returncode
        rc = self._supervisor.poll_process(self._proc_id)
        if rc is not None:
            self._returncode = rc
        return self._returncode

    def wait(self, timeout: float | None = None) -> int:
        deadline = None if timeout is None else (time.monotonic() + max(0.0, float(timeout)))
        while True:
            rc = self.poll()
            if rc is not None:
                return rc
            if deadline is not None and time.monotonic() >= deadline:
                raise subprocess.TimeoutExpired(self.args, timeout or 0.0)
            time.sleep(0.015)

    def terminate(self) -> None:
        if self._returncode is None:
            self._supervisor.signal_process(self._proc_id, signal.SIGTERM)

    def kill(self) -> None:
        if self._returncode is None:
            self._supervisor.signal_process(self._proc_id, signal.SIGKILL)

    def communicate(self, input: bytes | None = None, timeout: float | None = None) -> tuple[bytes, bytes]:
        if self.stdin is not None:
            if input:
                try:
                    self.stdin.write(input)
                    self.stdin.flush()
                except BrokenPipeError:
                    pass
            try:
                self.stdin.close()
            except OSError:
                pass
        out_chunks: list[bytes] = []
        err_chunks: list[bytes] = []

        def _drain(stream: Any, target: list[bytes]) -> None:
            if stream is None:
                return
            try:
                data = stream.read()
                if data:
                    target.append(data)
            except (OSError, ValueError):
                pass

        t_out = threading.Thread(target=_drain, args=(self.stdout, out_chunks), daemon=True)
        t_err = threading.Thread(target=_drain, args=(self.stderr, err_chunks), daemon=True)
        t_out.start()
        t_err.start()
        rc = self.wait(timeout=timeout)
        t_out.join(timeout=2.0)
        t_err.join(timeout=2.0)
        self.close_streams()
        _ = rc
        return b''.join(out_chunks), b''.join(err_chunks)

    def close_streams(self) -> None:
        for stream in (self.stdin, self.stdout, self.stderr):
            if stream is not None:
                try:
                    stream.close()
                except (OSError, ValueError):
                    pass


class SubreaperSupervisor:
    """Parent-side RPC client owning one dedicated `subreaper` child process."""

    def __init__(self, *, lease_fd: int | None = None) -> None:
        """`lease_fd`: a unit lease the subreaper holds until it has reaped its whole tree and exits."""
        self._lock = threading.Lock()
        self._closed = False
        self._last_cleanup: CleanupStatus = 'active'
        parent_sock, child_sock = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        parent_sock.settimeout(30.0)
        self._sock = parent_sock

        repo_root = str(Path(__file__).resolve().parents[4])
        env = dict(os.environ)
        env['PYTHONDONTWRITEBYTECODE'] = '1'
        existing_py_path = env.get('PYTHONPATH', '')
        py_entries = [p for p in existing_py_path.split(os.pathsep) if p]
        if repo_root not in py_entries:
            py_entries.insert(0, repo_root)
        env['PYTHONPATH'] = os.pathsep.join(py_entries)

        try:
            self._proc = subprocess.Popen(
                [sys.executable, '-B', '-m', 'demiflow.forge.runtime.session.subreaper', str(child_sock.fileno()),
                 *(() if lease_fd is None else (str(lease_fd),))],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                env=env,
                pass_fds=(child_sock.fileno(), *(() if lease_fd is None else (lease_fd,))),
                close_fds=True,
                start_new_session=True,
            )
        except BaseException:
            parent_sock.close()
            child_sock.close()
            raise
        finally:
            child_sock.close()

        try:
            reply, _ = self._rpc({'op': 'ping'}, max_fds=0, timeout=10.0)
            if not reply.get('ok') or not reply.get('is_subreaper'):
                raise ForgeError('Dedicated session subreaper failed to initialize', code='operation_failed')
            self.subreaper_pid: int = int(reply['subreaper_pid'])
        except BaseException:
            self.shutdown(grace_seconds=0.05, reap_timeout=2.0)
            raise

    def _rpc(
        self,
        payload: dict[str, Any],
        *,
        max_fds: int = 0,
        timeout: float = 30.0,
    ) -> tuple[dict[str, Any], list[int]]:
        with self._lock:
            if self._closed:
                raise ForgeError('Session subreaper is already closed', code='conflict')
            self._sock.settimeout(timeout)
            _send_frame(self._sock, payload)
            reply, fds = _recv_frame(self._sock, max_fds=max_fds)
            if reply is None:
                err_tail = ''
                if self._proc.stderr is not None and self._proc.poll() is not None:
                    try:
                        err_tail = self._proc.stderr.read(4096).decode('utf-8', errors='replace').strip()
                    except OSError:
                        pass
                msg = 'Dedicated session subreaper terminated unexpectedly'
                if err_tail:
                    msg += f': {err_tail[:512]}'
                raise ForgeError(msg, code='operation_failed')
            return reply, fds

    def is_alive(self) -> bool:
        return (not self._closed) and (self._proc.poll() is None)

    def spawn(
        self,
        command: Sequence[str],
        *,
        env: dict[str, str],
        cwd: str | Path,
        mode: str,
        sandbox_spec: SandboxSpec | None = None,
        control_socket: str | Path | None = None,
        model_socket: str | Path | None = None,
        stdin_pipe: bool = True,
    ) -> SupervisedProcess:
        req: dict[str, Any] = {
            'op': 'spawn',
            'command': [str(x) for x in command],
            'env': dict(env),
            'cwd': str(cwd),
            'mode': mode,
            'sandbox_spec': asdict(sandbox_spec) if sandbox_spec is not None else None,
            'control_socket': str(control_socket) if control_socket is not None else None,
            'model_socket': str(model_socket) if model_socket is not None else None,
            'stdin_pipe': bool(stdin_pipe),
        }
        reply, fds = self._rpc(req, max_fds=4, timeout=30.0)
        if not reply.get('ok'):
            for fd in fds:
                try:
                    os.close(fd)
                except OSError:
                    pass
            code = reply.get('code')
            err_code = code if code in ForgeError.CODES else 'operation_failed'
            raise ForgeError(reply.get('error') or 'Failed to launch Agent process', code=err_code)

        try:
            if reply.get('has_stdin'):
                stdin_fd, stdout_fd, stderr_fd = fds
                stdin_stream = os.fdopen(stdin_fd, 'wb')
            else:
                stdout_fd, stderr_fd = fds
                stdin_stream = None
            stdout_stream = os.fdopen(stdout_fd, 'rb')
            stderr_stream = os.fdopen(stderr_fd, 'rb')
        except BaseException:
            for fd in fds:
                try:
                    os.close(fd)
                except OSError:
                    pass
            raise

        return SupervisedProcess(
            self,
            proc_id=int(reply['proc_id']),
            pid=int(reply['pid']),
            pgid=int(reply['pgid']),
            args=[str(x) for x in command],
            stdin=stdin_stream,
            stdout=stdout_stream,
            stderr=stderr_stream,
            execution_assurance=str(reply.get('execution_assurance', 'trusted_local')),
            execution_evidence=reply.get('execution_evidence'),
        )

    def poll_process(self, proc_id: int) -> int | None:
        if self._closed or self._proc.poll() is not None:
            return -1
        try:
            reply, _ = self._rpc({'op': 'poll', 'proc_id': proc_id}, max_fds=0, timeout=5.0)
        except (OSError, ForgeError):
            return -1
        rc = reply.get('returncode')
        return int(rc) if rc is not None else None

    def signal_process(self, proc_id: int, sig: int) -> None:
        if self._closed or self._proc.poll() is not None:
            return
        try:
            self._rpc({'op': 'signal_proc', 'proc_id': proc_id, 'sig': int(sig)}, max_fds=0, timeout=5.0)
        except (OSError, ForgeError):
            pass

    def terminate_all(self, *, grace_seconds: float = 0.25, reap_timeout: float = 5.0) -> CleanupStatus:
        """Terminate and reap all children/orphans inside the subreaper while keeping it alive."""
        if self._closed:
            return self._last_cleanup if self._last_cleanup != 'active' else 'complete'
        try:
            reply, _ = self._rpc(
                {'op': 'terminate_all', 'grace_seconds': grace_seconds, 'reap_timeout': reap_timeout},
                max_fds=0,
                timeout=max(10.0, grace_seconds + reap_timeout + 5.0),
            )
            status: CleanupStatus = 'complete' if reply.get('cleanup') == 'complete' else 'unconfirmed'
            self._last_cleanup = status
            return status
        except (OSError, ForgeError):
            return 'unconfirmed'

    def shutdown(self, *, grace_seconds: float = 0.25, reap_timeout: float = 5.0) -> CleanupStatus:
        """Terminate & reap all managed descendants and shut down the dedicated subreaper."""
        with self._lock:
            if self._closed:
                return self._last_cleanup if self._last_cleanup != 'active' else 'complete'
            self._closed = True
            cleanup: CleanupStatus = 'unconfirmed'  # also when the subreaper already exited unasked
            try:
                if self._proc.poll() is None:
                    self._sock.settimeout(max(10.0, grace_seconds + reap_timeout + 5.0))
                    _send_frame(self._sock, {
                        'op': 'shutdown',
                        'grace_seconds': grace_seconds,
                        'reap_timeout': reap_timeout,
                    })
                    reply, _ = _recv_frame(self._sock, max_fds=0)
                    if isinstance(reply, dict) and reply.get('cleanup') in ('complete', 'unconfirmed'):
                        cleanup = reply['cleanup']
            except (OSError, ValueError):
                cleanup = self._last_cleanup if self._last_cleanup == 'complete' else 'unconfirmed'
            finally:
                try:
                    self._sock.close()
                except OSError:
                    pass
                try:
                    self._proc.wait(timeout=3.0)
                except subprocess.TimeoutExpired:
                    if cleanup == 'complete':  # its tree is reaped: a subreaper that stays is merely stuck
                        self._proc.kill()
                        try:
                            self._proc.wait(timeout=2.0)
                        except subprocess.TimeoutExpired:
                            cleanup = 'unconfirmed'
                    # otherwise it keeps reaping and exits (releasing any lease) once its tree is gone
                if self._proc.stderr is not None:
                    try:
                        self._proc.stderr.close()
                    except OSError:
                        pass
            self._last_cleanup = cleanup
            return cleanup


def main(argv: Sequence[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if len(args) not in (1, 2):
        sys.stderr.write('Usage: python -B -m demiflow.forge.runtime.session.subreaper <socket_fd> [<lease_fd>]\n')
        return 2
    fd = int(args[0])
    if len(args) == 2:
        # Held, never used, until this process exits; spawned children close it (close_fds).
        os.set_inheritable(int(args[1]), False)
    sock = socket.socket(fileno=fd)
    daemon = _SubreaperDaemon(sock)
    return daemon.run()


if __name__ == '__main__':
    raise SystemExit(main())
