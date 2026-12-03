"""Linux owned-process observation, independent of Dataset scheduling.

Only walk descendants of a supplied live owner. pidfds fence signals against
PID reuse; an inherited lock fences the startup window before a child binds
its parent-death signal. This is participant coordination, not a sandbox.
"""

import fcntl
import hashlib
import ctypes
from contextlib import contextmanager
from contextvars import ContextVar
import os
import platform
import re
from pathlib import Path
import signal
import time

UNIT_ENV = "DEMIFLOW_EXECUTION_UNIT_FD"
_allocation_unit_fd = ContextVar('demiflow_allocation_unit_fd', default=None)


@contextmanager
def allocation_unit(fd):
    """Carry an actually held unit through a same-process worker's context."""
    if fd is not None and (type(fd) is not int or fd < 3):
        raise ValueError('Invalid execution unit descriptor')
    token = _allocation_unit_fd.set(fd)
    try:
        if fd is not None and held_unit() != (fd,):
            raise ValueError('Allocation unit descriptor is not actually held')
        yield
    finally:
        _allocation_unit_fd.reset(token)


def _current_unit_fd():
    current = _allocation_unit_fd.get()
    return current if current is not None else os.environ.get(UNIT_ENV)


def _pidfd(pid):
    if hasattr(os, "pidfd_open"):
        return os.pidfd_open(pid)
    # Older Python/libc builds can lack wrappers on a pidfd-capable kernel.
    # Linux x86_64 and asm-generic aarch64 syscall ABIs use these numbers.
    if platform.machine() not in {"x86_64", "aarch64"}:
        raise RuntimeError("Managed stopping requires a supported pidfd ABI")
    libc = ctypes.CDLL(None, use_errno=True)
    result = libc.syscall(434, int(pid), 0)
    if result < 0:
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error))
    return result


def _signal_fd(fd, signum):
    if hasattr(signal, "pidfd_send_signal"):
        signal.pidfd_send_signal(fd, signum)
        return
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.syscall(424, int(fd), int(signum), ctypes.c_void_p(), 0) < 0:
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error))


def require_pidfds():
    fd = _pidfd(os.getpid())
    try:
        _signal_fd(fd, 0)
    finally:
        os.close(fd)


def inherited_unit():
    value = _current_unit_fd()
    if value is None:
        return ()
    fd = int(value)
    if fd < 3:
        raise ValueError("Invalid execution unit descriptor")
    os.fstat(fd)
    return (fd,)


def held_unit():
    """The unit lock a child of this process must inherit to stay inside the unit.

    Empty outside a unit, and in a process that inherited the unit's environment
    without the lock itself: only a descriptor still holding the flock is the lock.
    """
    value = _current_unit_fd()
    if value is None:
        return ()
    try:
        proof = _read(f"/proc/self/fdinfo/{int(value)}")
    except (OSError, ValueError):
        return ()
    held = any(line.startswith(b"lock:") and b"FLOCK" in line and b"WRITE" in line for line in proof.splitlines())
    return (int(value),) if held else ()


def machine_identity():
    """Read the configured Linux machine identity without exposing control files."""
    machine = _read("/etc/machine-id", maximum=64).decode("ascii").strip()
    if not re.fullmatch(r"[0-9a-f]{32}", machine) or machine == "0" * 32:
        raise ValueError("Invalid Linux machine identity")
    return machine


def visibility():
    """The boot and PID namespace in which this process can observe process identities."""
    return {"boot_id": _read("/proc/sys/kernel/random/boot_id").decode().strip(),
            "pid_namespace": os.readlink("/proc/self/ns/pid")}


def transport_process_key(identity, *, visible=None):
    """Encode a real Linux process birth so cleanup can observe it after restart."""
    visible = visibility() if visible is None else visible
    pid, start = identity.get('pid'), identity.get('start')
    namespace = re.fullmatch(r'pid:\[([0-9]+)\]', visible['pid_namespace'])
    if (type(pid) is not int or not 0 < pid < 2**63 or type(start) is not str
            or re.fullmatch(r'[0-9]{1,20}', start) is None or namespace is None
            or re.fullmatch(r'[0-9a-f-]{36}', visible['boot_id']) is None):
        raise ValueError('Transport process requires an observed Linux birth identity')
    return '/'.join(('linux-v1', visible['boot_id'], namespace[1], str(pid), start))


def transport_process_identity(key):
    """Decode the original process birth and observation domain, without trusting it."""
    if type(key) is not str or len(key) > 256:
        raise ValueError('Invalid transport process key')
    parts = key.split('/')
    if len(parts) != 5 or parts[0] != 'linux-v1':
        raise ValueError('Unsupported transport process key')
    _, boot, namespace, pid, start = parts
    if not re.fullmatch(r'[0-9]{1,20}', namespace) or not re.fullmatch(r'[1-9][0-9]{0,18}', pid):
        raise ValueError('Invalid transport process observation domain')
    identity = {'pid': int(pid), 'start': start}
    visible = {'boot_id': boot, 'pid_namespace': 'pid:[' + namespace + ']'}
    if transport_process_key(identity, visible=visible) != key:
        raise ValueError('Noncanonical transport process key')
    return identity, visible


def transport_process_alive(key):
    """Return true/false only for a visible exact birth; unknown remains an error."""
    identity, visible = transport_process_identity(key)
    if visible != visibility():
        raise ValueError('Transport reader process is outside this observation domain')
    return process_birth_alive(identity)


def process_birth_alive(identity):
    """Observe an exact PID/start pair in this host's current process view.

    A missing, reused or zombie PID is false. Observation errors remain errors;
    this query does not establish remote reachability or signal permission.
    """
    from .process_unit import _live
    transport_process_key(identity)
    return _live(identity['pid'], identity['start'])


def transport_sharing_domain(*, pid=None):
    """Return a candidate domain; an actual FD/seal probe is still required."""
    visible = visibility()
    process = 'self' if pid is None else str(pid)
    facts = (machine_identity(), visible['boot_id'], os.readlink('/proc/' + process + '/ns/pid'),
             os.readlink('/proc/' + process + '/ns/mnt'))
    return 'linux-shm-' + hashlib.sha256('\0'.join(facts).encode()).hexdigest()


def unit_lock_status(path, identity=None):
    """Observe the lock and its recorded inode on the same open descriptor."""
    fd = os.open(path, os.O_RDWR | os.O_NOFOLLOW)
    try:
        if identity is not None:
            info = os.fstat(fd)
            if identity != {"device": info.st_dev, "inode": info.st_ino}:
                return "unknown"
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return "held"
        return "released"
    finally:
        os.close(fd)


def unit_stopped(path, identity=None):
    """Missing ownership evidence is unknown, never proof of stopped execution."""
    return unit_lock_status(path, identity) == "released"


def _read(path, maximum=32768):
    with open(path, "rb") as stream:
        raw = stream.read(maximum + 1)
    if len(raw) > maximum:
        raise RuntimeError("Process observation byte budget exceeded")
    return raw


def _retained_unit(pid, start, units):
    if any((unit['pid'], unit['start']) == (pid, start) for unit in units):
        return True
    # A surviving guardian may have been adopted separately after its launcher
    # exited. Require the actual held flock, not just an open path to its file.
    inodes = {(unit['unit']['device'], unit['unit']['inode']) for unit in units}
    with os.scandir(f'/proc/{pid}/fd') as entries:
        for count, entry in enumerate(entries):
            if count >= 4096:
                raise RuntimeError("Process descriptor observation budget exceeded")
            try:
                info = entry.stat()
                if (info.st_dev, info.st_ino) not in inodes:
                    continue
                proof = _read(f'/proc/{pid}/fdinfo/{entry.name}')
                if any(line.startswith(b'lock:') and b'FLOCK' in line and b'WRITE' in line
                       for line in proof.splitlines()):
                    return True
            except FileNotFoundError:
                continue
    return False


def descendants(owner, *, include_owner=False, retained_units=()):
    pending, seen, result = [owner], set(), {}
    while pending:
        pid = pending.pop()
        if pid in seen:
            continue
        if len(seen) >= 128:
            raise RuntimeError("Run process count budget exceeded")
        seen.add(pid)
        try:
            fields = _read(f"/proc/{pid}/stat").decode().rsplit(")", 1)[1].split()
            if retained_units and pid != owner and _retained_unit(pid, fields[19], retained_units):
                continue
            if include_owner or pid != owner:
                result[pid] = dict(
                    start=fields[19],
                    state=fields[0],
                    cpu_ticks=int(fields[11]) + int(fields[12]),
                    rss_bytes=int(fields[21]) * os.sysconf("SC_PAGE_SIZE"),
                )
            with os.scandir(f"/proc/{pid}/task") as tasks:
                for count, task in enumerate(tasks):
                    if count >= 256:
                        raise RuntimeError("Run thread count budget exceeded")
                    try:
                        children = _read(task.path + "/children").split()
                    except FileNotFoundError:
                        continue
                    for child in children:
                        if len(pending) >= 128:
                            raise RuntimeError("Run process queue budget exceeded")
                        pending.append(int(child))
        except (FileNotFoundError, ProcessLookupError):
            continue
    return result


def signal_owned(owner, signum, *, retained_units=()):
    # The owner is a dedicated subreaper. Even children in a different session
    # remain its descendants; never use a process name or a shared UID as proof.
    for pid, identity in descendants(owner, retained_units=retained_units).items():
        try:
            fd = _pidfd(pid)
            try:
                current = _read(f"/proc/{pid}/stat").decode().rsplit(")", 1)[1].split()
                if current[19] == identity["start"] and current[0] != "Z":
                    _signal_fd(fd, signum)
            finally:
                os.close(fd)
        except (FileNotFoundError, ProcessLookupError):
            pass


def drain_owned(process, *, timeout_s=5, retained_units=()):
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        signal_owned(os.getpid(), signal.SIGKILL, retained_units=retained_units)
        # Let Popen reap its direct child first, retaining the real exit code.
        process.poll()
        try:
            if process.returncode is not None:
                while os.waitpid(-1, os.WNOHANG)[0]:
                    pass
                if retained_units and not descendants(os.getpid(), retained_units=retained_units):
                    return True
        except ChildProcessError:
            return True
        time.sleep(0.02)
    return False


class ProcessSampler:
    """Rates only for a stable observed live set; vanished work stays partial."""

    def __init__(self):
        self.previous = None

    def sample(self, owner):
        now = time.monotonic()
        rows = descendants(owner, include_owner=True)
        members = tuple(sorted((pid, row["start"]) for pid, row in rows.items()))
        ticks = sum(r["cpu_ticks"] for r in rows.values())
        io = {"read_bytes": 0, "write_bytes": 0, "rchar": 0, "wchar": 0}
        io_available = True
        for pid in rows:
            try:
                raw = dict(
                    line.split(":", 1)
                    for line in _read(f"/proc/{pid}/io").decode().splitlines()
                )
                for key in io:
                    io[key] += int(raw[key])
            except (OSError, ValueError, KeyError):
                io_available = False
        stable = self.previous is not None and self.previous[1] == members
        cpu = rates = None
        if stable:
            before, _, old_ticks, old_io, old_available = self.previous
            elapsed = now - before
            if elapsed > 0 and ticks >= old_ticks:
                cpu = (ticks - old_ticks) / os.sysconf("SC_CLK_TCK") / elapsed
            if (
                elapsed > 0
                and io_available
                and old_available
                and all(io[k] >= old_io[k] for k in io)
            ):
                rates = {k + "_per_s": (io[k] - old_io[k]) / elapsed for k in io}
        self.previous = (now, members, ticks, io, io_available)
        return dict(
            cpu_cores=cpu,
            rss_bytes=sum(r["rss_bytes"] for r in rows.values()),
            process_count=len(rows),
            io=rates,
            scope="observed_worker_descendants",
            coverage="sampled" if stable else "partial",
            reasons=[] if stable else ["process_set_changed_or_first_sample"],
        )
