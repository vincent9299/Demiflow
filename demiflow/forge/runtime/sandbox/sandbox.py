"""Fixed development sandbox; no mount, ACL or production-identity mutation.

The caller is the trusted controller. Source scope, executable dependencies and
protected paths are explicit. Host UID mapping is retained, all capabilities
are dropped, and user/network namespaces plus Landlock/seccomp enforce access.
"""
from __future__ import annotations

from dataclasses import dataclass
import fcntl
import ctypes
import functools
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import secrets
import select
import shutil
import socket
import stat
import subprocess
import sys
import tempfile
import threading

_PROBE_LOCK = threading.Lock()
_PROBE = None


def implementation_digest():
    digest = hashlib.sha256()
    for name in ('sandbox.py', 'sandbox_entry.py', 'sandbox_child.py', 'sandbox_native.py', 'sandbox_relay.py'):
        with Path(__file__).with_name(name).open('rb') as stream:
            source = stream.read(512 * 1024 + 1)
        if len(source) > 512 * 1024:
            raise RuntimeError('Sandbox implementation exceeds qualification byte budget')
        digest.update(name.encode() + b'\0' + source)
    return digest.hexdigest()


def execution_identity():
    """Bounded identity for receipt verification; never runs a capability probe."""
    return dict(backend='linux-user-net-landlock-seccomp-v2', implementation=implementation_digest())


@functools.cache
def _unshare():
    """util-linux unshare from the host's absolute PATH entries, resolved once.

    The launcher executes exactly this file and every write scope is checked
    against it, so a sandbox can never plant the binary a later launch runs.
    """
    path = os.pathsep.join(entry for entry in os.get_exec_path() if os.path.isabs(entry))
    found = shutil.which('unshare', path=path)
    if found is None:
        raise RuntimeError('The Linux sandbox requires util-linux unshare on the host PATH')
    return os.path.realpath(found)


@dataclass(frozen=True)
class SandboxSpec:
    read_paths: tuple[str, ...]
    write_paths: tuple[str, ...]
    runtime_paths: tuple[str, ...]
    protected_paths: tuple[str, ...]
    private_home: str
    denied_paths: tuple[str, ...] = ()
    role: str = 'developer'
    seconds: float = 120
    rss_bytes: int = 2 * 1024**3
    processes: int = 32
    file_bytes: int = 64 * 1024**2
    private_bytes: int = 256 * 1024**2
    direct_network: bool = False
    read_policy: str = 'scoped'
    write_policy: str = 'scoped'
    traversal_paths: tuple[str, ...] = ()
    credential_read_path: str | None = None
    host_state_root: str | None = None
    cwd: str | None = None


SPEC_BYTES = 2 * 1024 * 1024


def _paths(values, *, existing=True):
    if type(values) not in (list, tuple):
        raise ValueError('Sandbox paths must be a list or tuple')
    result = []
    for value in values:
        path = Path(value)
        if not path.is_absolute() or len(str(path)) > 4096:
            raise ValueError('Sandbox paths must be bounded absolute paths')
        physical = path.resolve(strict=existing)
        if existing:
            info = physical.stat()
            if not stat.S_ISDIR(info.st_mode) and not stat.S_ISREG(info.st_mode):
                raise ValueError('Sandbox paths must name regular files or directories')
        if physical == Path('/'):
            raise ValueError('The host filesystem root cannot be granted')
        result.append(str(physical))
    return sorted(set(result))


def _contains(parent, path):
    return path == parent or Path(path).is_relative_to(parent)


def link_resolves_inside(root, link):
    """Whether the symbolic link `link` under `root` resolves to `root` or to a path under it.

    The target and every link met on the way are followed as the kernel would, but only entries under `root`
    are ever examined: an absolute target must spell `root` or a path under it, `..` may not climb above
    `root`, and a chain longer than the kernel allows is refused. A remainder that does not exist yet is judged
    by its spelling. Such a link aliases nothing outside `root`; pytest leaves them under TMPDIR, for example.
    """
    base = os.path.abspath(root)
    prefixes = {base, os.path.realpath(base)}
    parent = os.path.relpath(os.path.dirname(os.path.abspath(link)), base)
    if parent == os.pardir or parent.startswith(os.pardir + os.sep):
        return False
    current = [] if parent == os.curdir else parent.split(os.sep)
    pending = []  # components still to resolve, the next one last
    hops = 0

    def follow(path):
        nonlocal current, hops
        hops += 1
        if hops > 40:
            return False
        try:
            target = os.readlink(path)
        except OSError:
            return False
        if os.path.isabs(target):
            for prefix in prefixes:
                if target == prefix or target.startswith(prefix.rstrip(os.sep) + os.sep):
                    target = target[len(prefix):]
                    break
            else:
                return False
            current = []
        pending.extend(reversed(target.split(os.sep)))
        return True

    if not follow(link):
        return False
    while pending:
        part = pending.pop()
        if part in ('', os.curdir):
            continue
        if part == os.pardir:
            if not current:
                return False
            current.pop()
            continue
        try:
            info = os.lstat(os.path.join(base, *current, part))
        except (FileNotFoundError, NotADirectoryError):
            current.append(part)
            while pending:
                part = pending.pop()
                if part == os.pardir:
                    if not current:
                        return False
                    current.pop()
                elif part not in ('', os.curdir):
                    current.append(part)
            return True
        except OSError:
            return False
        if stat.S_ISLNK(info.st_mode):
            if not follow(os.path.join(base, *current, part)):
                return False
        else:
            current.append(part)
    return True


def specification(spec, command, env, cwd):
    if platform.system() != 'Linux' or platform.machine() != 'x86_64':
        raise ValueError('The qualified development sandbox requires Linux x86-64')
    if type(spec) is not SandboxSpec or spec.role not in {'developer', 'readonly', 'verifier'}:
        raise ValueError('A trusted development sandbox specification is required')
    if spec.read_policy not in {'scoped', 'inherit_os'}:
        raise ValueError('Sandbox read_policy must be scoped or inherit_os')
    if spec.read_policy == 'inherit_os' and spec.role != 'developer':
        raise ValueError('Only developer role may inherit host read permissions')
    if spec.write_policy not in {'scoped', 'project_root'}:
        raise ValueError('Sandbox write_policy must be scoped or project_root')
    if spec.write_policy == 'project_root' and spec.role != 'developer':
        raise ValueError('Only developer role may use project_root write policy')
    if spec.direct_network and spec.role == 'verifier':
        raise ValueError('Verifier sandbox cannot enable direct network access')
    if (type(spec.seconds) not in (int, float) or not math.isfinite(spec.seconds)
            or spec.seconds < 0 or spec.seconds > 86400
            or (spec.seconds == 0 and spec.role != 'developer')):
        raise ValueError('Sandbox resource limit is invalid')
    for value, maximum in ((spec.rss_bytes, 16 * 1024**3),
                           (spec.processes, 64), (spec.file_bytes, 64 * 1024**2),
                           (spec.private_bytes, 512 * 1024**2)):
        if type(value) not in (int, float) or not math.isfinite(value) or not 0 < value <= maximum:
            raise ValueError('Sandbox resource limit is invalid')
    read = _paths(spec.read_paths)
    traversal = _paths(spec.traversal_paths)
    if traversal and (spec.read_policy != 'scoped' or any(not Path(path).is_dir() for path in traversal)):
        raise ValueError('Directory-only access requires scoped directory paths')
    write = _paths(spec.write_paths)
    runtime = _paths(spec.runtime_paths)
    protected = _paths(spec.protected_paths, existing=False)
    # The control plane must never execute modules writable by this domain on
    # a later launch/gate. Platform development therefore needs a separate,
    # read-only installed control plane, not the checkout being edited.
    # The launcher's own dependencies, not additional child read grants: this
    # interpreter and its prefixes, the resolved unshare, and whichever
    # conventional system roots holding their loader/native libraries exist.
    system_protected = _paths([path for path in (str(Path(__file__).resolve().parents[3]), sys.executable,
                                                 sys.prefix, sys.base_prefix, _unshare(), '/usr', '/lib', '/lib64')
                               if os.path.exists(path)])
    if len(spec.denied_paths) > 4096:
        raise ValueError('Sandbox denied path inventory exceeds admission budget')
    denied = _paths(spec.denied_paths, existing=False)
    # Preserve both names if a host-designated private path is a symlink.
    # Its directory entry must stay private if the host later replaces it.
    denied.extend(os.path.abspath(path) for path in spec.denied_paths)
    credential = None
    if spec.credential_read_path is not None:
        credential = _paths([spec.credential_read_path])[0]
        if not spec.direct_network or credential not in read or credential not in protected or not Path(credential).is_file():
            raise ValueError('Direct model credential must be an explicitly bound read-only file')
    home = _paths([spec.private_home])[0]
    if not Path(home).is_dir() or Path(home).stat().st_mode & 0o077:
        raise ValueError('Sandbox HOME must be a private directory')
    state = None
    if spec.host_state_root is not None:
        state = _paths([spec.host_state_root])[0]
        if state not in denied or not Path(state).is_dir() or state == home or not _contains(state, home):
            raise ValueError('Host-bound private HOME must be inside its denied state directory')
    if spec.role != 'developer' and write:
        raise ValueError('Read-only/reviewer and verifier roles cannot write source paths')
    write.append(home)
    denied.extend(['/proc', '/sys', '/run'] if spec.read_policy == 'scoped' else ['/run'])
    for allowed in read + write + runtime + traversal:
        if _contains('/dev', allowed) or _contains(allowed, '/dev'):
            raise ValueError('Device paths cannot be supplied as sandbox scopes')
    for allowed in write + traversal:
        if any((_contains(allowed, forbidden) or _contains(forbidden, allowed))
               and not (forbidden == state and _contains(home, allowed))
               and not (spec.write_policy == 'project_root' and allowed in write and allowed != home
                        and allowed != forbidden and _contains(allowed, forbidden)
                        and not Path(forbidden).is_dir() and Path(forbidden).is_file())
               for forbidden in denied):
            raise ValueError('Sandbox allowlist overlaps a protected path')
    for allowed in runtime + (read if spec.read_policy == 'scoped' else []):
        if allowed != credential and any(_contains(forbidden, allowed)
                                        and not (forbidden == state and _contains(home, allowed)) for forbidden in denied):
            raise ValueError('Sandbox read scope enters a denied path')
        if spec.read_policy == 'scoped' and any(_contains(allowed, forbidden) and not Path(forbidden).is_file()
                                                  for forbidden in denied):
            raise ValueError('Sandbox read scope includes a denied directory or unresolved private path')
    checked_protected = system_protected if spec.write_policy == 'project_root' else (protected + system_protected)
    for allowed in write:
        if any(_contains(allowed, dependency) or _contains(dependency, allowed) for dependency in runtime):
            raise ValueError('Sandbox write scope overlaps a trusted runtime path')
        if any(_contains(allowed, forbidden) or _contains(forbidden, allowed) for forbidden in checked_protected):
            raise ValueError('Sandbox write scope overlaps a protected read-only path')
    if spec.write_policy != 'project_root':
        for value in write:
            path = Path(value)
            if path.is_file() and path.stat().st_nlink != 1:
                raise ValueError('Hard-linked writable files are outside the sandbox scope')
            if path.is_dir():
                count = 0
                pending = [path]
                while pending:
                    with os.scandir(pending.pop()) as entries:
                        for entry in entries:
                            count += 1
                            if count > 4096:
                                raise ValueError('Writable tree scope inventory exceeds budget')
                            if value != home and entry.name in {'.git', '.forge', 'AGENTS.md'}:
                                raise ValueError('Writable tree contains protected development metadata')
                            info = entry.stat(follow_symlinks=False)
                            if stat.S_ISLNK(info.st_mode) and value == home and link_resolves_inside(home, entry.path):
                                continue
                            if stat.S_ISLNK(info.st_mode) or stat.S_ISREG(info.st_mode) and info.st_nlink != 1:
                                raise ValueError('Writable tree contains a link alias')
                            if stat.S_ISDIR(info.st_mode):
                                pending.append(entry.path)
    if type(command) not in (list, tuple) or not 1 <= len(command) <= 256:
        raise ValueError('Sandbox command exceeds argument budget')
    if any(type(arg) is not str or '\0' in arg for arg in command) or not Path(command[0]).is_absolute():
        raise ValueError('Sandbox command requires an absolute executable and string arguments')
    if type(env) is not dict or len(env) > 128 or any(type(k) is not str or type(v) is not str for k, v in env.items()):
        raise ValueError('Sandbox environment must be an explicit bounded mapping')
    if any(k in env for k in ('LD_PRELOAD', 'LD_LIBRARY_PATH', 'PYTHONHOME')):
        raise ValueError('Sandbox loader injection environment is not permitted')
    if 'PYTHONPATH' in env:
        if spec.role != 'verifier' or not env['PYTHONPATH']:
            raise ValueError('Only fixed verifier definitions may supply scoped PYTHONPATH')
        for entry in env['PYTHONPATH'].split(os.pathsep):
            physical = _paths([entry])[0]
            if entry != physical or not any(_contains(parent, physical) for parent in read + runtime):
                raise ValueError('Verifier PYTHONPATH must use physically scoped read/runtime paths')
    environment = dict(env, HOME=home, TMPDIR=home)
    environment.setdefault('PYTEST_ADDOPTS', '-s -p no:cacheprovider')
    environment.setdefault('DEMIFLOW_RESOURCE_ROOT', os.path.join(home, 'resources'))
    if not spec.direct_network:
        for name in ('HTTP_PROXY', 'HTTPS_PROXY', 'ALL_PROXY', 'http_proxy', 'https_proxy', 'all_proxy', 'NO_PROXY', 'no_proxy'):
            environment.pop(name, None)
    from .sandbox_native import tree_usage
    source_roots = [] if spec.write_policy == 'project_root' else [path for path in write if path != home]
    source_roots = [path for path in source_roots if not any(other != path and _contains(other, path) for other in source_roots)]
    if any(_contains(path, home) or _contains(home, path) for path in (write if spec.write_policy == 'project_root' else source_roots) if path != home):
        raise ValueError('Source write scope must be separate from private HOME')
    baseline_bytes, baseline_files = tree_usage(source_roots, 4096) if source_roots else (0, 0)
    # Fixed harmless devices needed by shells, TLS, Python/PyTorch, and native CLIs.
    # Never grant the device directory or caller-selected character devices.
    null = os.stat('/dev/null')
    if not stat.S_ISCHR(null.st_mode) or null.st_rdev != os.makedev(1, 3):
        raise ValueError('The fixed null device identity is unsupported')
    read.append('/dev/null')
    write.append('/dev/null')
    for dev_path, major, minor in (('/dev/zero', 1, 5), ('/dev/urandom', 1, 9)):
        try:
            dev_info = os.stat(dev_path)
        except OSError:
            continue
        if stat.S_ISCHR(dev_info.st_mode) and dev_info.st_rdev == os.makedev(major, minor):
            read.append(dev_path)
    identities = {path: [os.stat(path).st_dev, os.stat(path).st_ino] for path in read + write + runtime + traversal}
    return dict(read_paths=read, write_paths=write, runtime_paths=runtime, identities=identities,
                command=list(command), env=environment, cwd=str(Path(cwd).resolve(strict=True)),
                seconds=spec.seconds, rss_bytes=spec.rss_bytes, processes=spec.processes, file_bytes=spec.file_bytes,
                private_home=home, private_bytes=spec.private_bytes, source_roots=source_roots,
                source_baseline_bytes=baseline_bytes, source_baseline_files=baseline_files,
                direct_network=bool(spec.direct_network), read_policy=spec.read_policy,
                write_policy=spec.write_policy, role=spec.role, traversal_paths=traversal,
                denied_paths=sorted(set(denied)), credential_read_path=credential,
                admission_seconds=15 if spec.read_policy == 'inherit_os' else 5)


class _SandboxPopen(subprocess.Popen):
    """The sandbox supervisor: subreaper of every sandbox process, killing its domain on exit.

    `cleanup` is 'active' until the supervisor exits, then 'complete' only when the
    supervisor confirmed an empty domain (otherwise it exits 125 with a stderr marker;
    125 also covers its limit stops) or kill() observed one while the supervisor still
    lived; otherwise 'unconfirmed'. On SIGTERM (terminate) the supervisor kills, reaps
    and reports its domain itself.
    """

    _domain_empty = False

    @property
    def cleanup(self):
        if self.returncode is None:
            return 'active'
        if self._domain_empty or (self.returncode >= 0 and self.returncode != 125):
            return 'complete'
        return 'unconfirmed'

    def kill(self):
        """Let the supervisor stop its domain; force it only when it does not exit in time."""
        import signal as _signal
        import time as _time
        from demiflow.resources.process_observation import descendants, signal_owned
        if self.poll() is not None:
            return
        self.send_signal(_signal.SIGTERM)
        try:
            self.wait(timeout=3)
            return
        except subprocess.TimeoutExpired:
            pass
        deadline = _time.monotonic() + 2
        try:
            # Orphans stay in the supervisor's tree only while it lives: empty the tree first.
            while self.poll() is None:
                signal_owned(self.pid, _signal.SIGKILL)
                if all(row['state'] == 'Z' for row in descendants(self.pid).values()) and self.poll() is None:
                    self._domain_empty = True
                    break
                if _time.monotonic() >= deadline:
                    break
                _time.sleep(.01)
        except (OSError, RuntimeError):
            pass  # a tree the host cannot observe leaves `cleanup` unconfirmed
        super().kill()


def launch_sandbox(command, *, spec, env, cwd, lease_fd=None, control_socket=None, model_socket=None,
                   stdin=subprocess.PIPE):
    """Return Popen only after the confined executable has successfully exec'd."""
    implementation = execution_identity()
    value = specification(spec, command, env, cwd)
    pairs = []
    value['channels'] = {}
    for name, target in (('control', control_socket), ('model', model_socket)):
        if target is None:
            continue
        path = Path(target)
        if not path.is_absolute() or path != path.resolve(strict=True) or not stat.S_ISSOCK(path.stat().st_mode):
            raise ValueError('Fixed channel must name a physical trusted Unix socket')
        if spec.role == 'verifier':
            raise ValueError('Verifier sandbox cannot receive model/control channels')
        host, child = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        pairs.append((host, child, str(path)))
        value['channels'][name] = child.fileno()
    raw = json.dumps(value, separators=(',', ':')).encode()
    if len(raw) > SPEC_BYTES:
        for host, child, _ in pairs:
            host.close(); child.close()
        raise ValueError('Sandbox specification exceeds launch byte budget')
    # This deployment's Python lacks os.memfd_create despite kernel support.
    libc = ctypes.CDLL(None, use_errno=True)
    fd = libc.syscall(319, b'forge-sandbox-spec', 1 | 2)
    if fd < 0:
        raise OSError(ctypes.get_errno(), 'Cannot create immutable sandbox specification')
    status_read, status_write = os.pipe2(os.O_CLOEXEC)
    process = None
    try:
        os.write(fd, raw)
        os.lseek(fd, 0, os.SEEK_SET)
        fcntl.fcntl(fd, 1033, 1 | 2 | 4 | 8)  # F_ADD_SEALS: seal/write/grow/shrink
        inherited = (fd, status_write) + (() if lease_fd is None else (lease_fd,)) + tuple(child.fileno() for _, child, _ in pairs)
        entry_args = [sys.executable, '-I', '-B', str(Path(__file__).with_name('sandbox_entry.py'))]
        if spec.direct_network:
            entry_args.append('--allow-net')
        entry_args.extend((_unshare(), str(os.getpid()), str(fd), str(status_write)))
        process = _SandboxPopen(entry_args, cwd=cwd,
            env={'PATH': '/usr/bin:/bin', 'LANG': 'C.UTF-8'}, stdin=stdin,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, close_fds=True, pass_fds=inherited, start_new_session=True)
        os.close(status_write)
        status_write = -1
        from demiflow.forge.runtime.sandbox.sandbox_relay import start_host
        for host, child, target in pairs:
            child.close()
            start_host(host, target, spec.seconds)
        if not select.select([status_read], [], [], value['admission_seconds'] + 2)[0]:
            raise RuntimeError('Sandbox admission timed out')
        response = os.read(status_read, 4096)
        if response != b'ready\n':
            raise RuntimeError('Sandbox admission failed: ' + response.decode(errors='replace'))
        if execution_identity() != implementation:
            raise RuntimeError('Sandbox implementation changed during admission')
        process.execution_assurance = 'enforced'
        process.execution_evidence = dict(implementation, execution_id=secrets.token_hex(16))
        return process
    except BaseException:
        if process is not None:
            process.kill()
            process.communicate(timeout=5)
        for host, child, _ in pairs:
            host.close(); child.close()
        raise
    finally:
        os.close(fd)
        os.close(status_read)
        if status_write >= 0:
            os.close(status_write)


def backend_readiness():
    """One actual scratch confinement check per implementation/process.

    This reports host readiness. Provider protocols, model authorization and
    task acceptance remain separate, and each launch installs all restrictions.
    """
    global _PROBE
    identity = implementation_digest()
    with _PROBE_LOCK:
        if _PROBE is not None and _PROBE['implementation'] == identity:
            return dict(_PROBE)
        from .sandbox_native import landlock_abi
        abi = landlock_abi() if platform.system() == 'Linux' else 0
        result = dict(available=False, enforced=False, implementation=identity,
            backend='linux-user-net-landlock-seccomp-v2', host_uid=os.getuid(),
            identity_model='invoking_host_uid_with_zero_capabilities',
            capabilities=dict(
                filesystem_boundary=True,
                control_channel_relay=True,
                model_channel_relay=True,
                lease_fd=True,
                landlock_abi=abi,
                pid_namespace=False,
                network_namespace=True,
                # Outside the project, writes, creation and deletion are always
                # denied; these report what the detected kernel adds or lacks.
                outside_truncate='landlock' if abi >= 3 else 'seccomp',
                outside_metadata=False,
                cross_directory_rename=abi >= 2,
                signal_isolation=abi >= 6,
                host_identity='root' if os.getuid() == 0 else 'user',
            ),
            reason='')
        try:
            with tempfile.TemporaryDirectory(prefix='forge-sandbox-readiness-') as base:
                root = Path(base)
                home = root / 'home'; home.mkdir(mode=0o700)
                project = root / 'project'; project.mkdir()
                outside = root / 'outside'; outside.write_text('preserve')
                control = root / 'control'; control.write_text('secret')
                interpreter = Path(sys.executable).resolve()
                # The development policy: OS reads, project-root writes, denied
                # private paths. Runtime grants cover this host's interpreter.
                spec = SandboxSpec(read_paths=(str(project),), write_paths=(str(project),),
                    runtime_paths=tuple({str(interpreter.parent), str(Path(sys.prefix).resolve()),
                                         str(Path(sys.base_prefix).resolve())}),
                    protected_paths=(), denied_paths=(str(control),), private_home=str(home), seconds=3,
                    read_policy='inherit_os', write_policy='project_root')
                code = '''import os,pathlib,socket,sys
project,outside,control=sys.argv[1:]
pathlib.Path(project,'ok').write_text('allowed')
assert pathlib.Path(outside).read_text()=='preserve'
for operation in (lambda:pathlib.Path(outside).write_text('changed'),lambda:os.truncate(outside,0),
 lambda:os.open(outside,os.O_RDONLY|os.O_TRUNC),lambda:pathlib.Path(control).read_text(),
 lambda:socket.socket(socket.AF_UNIX)):
 try:operation()
 except OSError:continue
 raise RuntimeError('Required boundary operation was allowed')
print('ready')
'''
                process = launch_sandbox([str(interpreter), '-I', '-B', '-c', code,
                    str(project), str(outside), str(control)], spec=spec, env={}, cwd=project)
                try:
                    stdout, stderr = process.communicate(timeout=5)
                finally:
                    if process.poll() is None:
                        process.kill(); process.communicate(timeout=5)
                if (process.returncode != 0 or stdout != b'ready\n' or outside.read_text() != 'preserve'
                        or control.read_text() != 'secret' or (project / 'ok').read_text() != 'allowed'):
                    raise RuntimeError('Confinement behavior probe failed')
                result.update(available=True, enforced=True,
                              reason='实际进程外边界可用；宿主 UID 保持映射，全部能力已清零，模型出口仍需任务绑定服务。')
        except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as error:
            result['reason'] = '受限执行启动关闭：' + type(error).__name__ + ': ' + str(error)[:512]
        _PROBE = result
        return dict(result)
