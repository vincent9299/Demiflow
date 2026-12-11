"""Dedicated sandbox supervisor child: exec confinement, task deadline, and subreaper cleanup.

Runs in an isolated user + optional network namespace without creating an unmounted
PID namespace (so `/proc/self` and `/proc/<pid>` remain consistent for standard tools,
pytest, and local Dataset workers). Adopts orphaned grandchildren via
`PR_SET_CHILD_SUBREAPER` and terminates every descendant on exit. When the kernel
cannot confirm that no descendant remains, the supervisor exits with status 125 and
a `descendant cleanup unconfirmed` stderr marker instead of the task's status.
"""
import json
import math
import os
from pathlib import Path
import resource
import select
import signal
import socket
import stat
import sys
import threading
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
from sandbox_native import drop_capabilities, landlock, prctl, seccomp, tree_usage
from sandbox_relay import loopback, namespace_channel, namespace_listener


def close_except(keep):
    for name in os.listdir('/proc/self/fd'):
        fd = int(name)
        if fd not in keep:
            try:
                os.close(fd)
            except OSError:
                pass


def _process_fields(proc_stat):
    return bounded_contents(proc_stat).decode().rsplit(')', 1)[1].split()


def _confirm_exit(pid, proc_stat, deadline):
    """Return once the process has exited; call it while handling the PermissionError for its descriptors.

    A task that has left its address space refuses its descriptor directory, and so does a running process that
    hides it. Only the first is an exit, and the descriptors are released only when the whole thread group has
    gone: a zombie leader says nothing about the threads it leaves behind. A process that is exiting has until
    the deadline to finish. Everything else re-raises the refusal: a running process, a thread that outlives
    its leader, an exit that the deadline cannot confirm.
    """
    while True:
        try:
            proc_stat.seek(0)
            fields = _process_fields(proc_stat)
        except (FileNotFoundError, ProcessLookupError):
            return
        gone = fields[0] in ('Z', 'X', 'x')
        if gone and int(fields[17]) == 1:
            return
        remaining = deadline - time.monotonic()
        if not (gone or int(fields[6]) & 0x4) or remaining <= 0:
            raise
        time.sleep(min(.005, remaining))


def _open_process_fds(pid, proc_stat, deadline):
    try:
        return os.scandir(f'/proc/{pid}/fd')
    except PermissionError:
        _confirm_exit(pid, proc_stat, deadline)
        return None


def _children():
    """Direct children of this supervisor. Only it reaps them, so each PID stays theirs."""
    pids = []
    with os.scandir('/proc/self/task') as tasks:
        for task in tasks:
            try:
                pids.extend(int(pid) for pid in bounded_read(task.path + '/children').split())
            except FileNotFoundError:
                pass  # an exited relay thread
    return pids


def _terminate_all_descendants(seconds=2):
    """SIGKILL the whole domain; True only once the kernel reports that no child remains.

    Orphans are reparented to this subreaper, so ECHILD proves that no descendant is
    left. Each round kills the direct children and their process groups (a group
    still holding an unreaped child cannot be reused); their orphans surface next.
    """
    deadline = time.monotonic() + seconds
    while True:
        try:
            while os.waitpid(-1, os.WNOHANG)[0]:
                pass
        except ChildProcessError:
            return True
        if time.monotonic() >= deadline:
            return False
        try:
            children = _children()
        except (OSError, RuntimeError, ValueError):
            children = ()  # nothing confirmable this round; the deadline decides
        for pid in children:
            try:
                group = os.getpgid(pid)
                if group != os.getpgrp():
                    os.killpg(group, signal.SIGKILL)
                os.kill(pid, signal.SIGKILL)
            except OSError:
                pass
        time.sleep(.01)


def _finish(result):
    """The exit status once cleanup ran: an unconfirmed domain is reported as 125."""
    if _terminate_all_descendants():
        return result
    try:
        sys.stderr.write(f'[sandbox] terminated (125): descendant cleanup unconfirmed (task status {result})\n')
        sys.stderr.flush()
    except OSError:
        pass
    return 125


def _on_stop_signal(_signum, _frame):
    os._exit(_finish(143))


def sample(owner, maximum, *, files, deadline, include_owner=True):
    pending, seen, rss = [owner], set(), 0
    anonymous, seen_files, descriptors = 0, set(), 0
    exit_deadline = min(deadline, time.monotonic() + .1)
    effective_max = maximum if include_owner else (maximum + 1)
    while pending:
        if len(seen) > effective_max or len(pending) > effective_max:
            raise RuntimeError('Sandbox process budget exceeded')
        pid = pending.pop()
        if pid in seen:
            continue
        seen.add(pid)
        count_this = include_owner or (pid != owner)
        try:
            with open(f'/proc/{pid}/stat', 'rb', buffering=0) as proc_stat:
                fields = _process_fields(proc_stat)
                if count_this:
                    rss += int(fields[21]) * os.sysconf('SC_PAGE_SIZE')
                entries = _open_process_fds(pid, proc_stat, exit_deadline) if (files and count_this) else None
                if entries is not None:
                    try:
                        with entries:
                            for entry in entries:
                                descriptors += 1
                                if descriptors > 8192:
                                    raise RuntimeError('Sandbox observed descriptor budget exceeded')
                                try:
                                    info = entry.stat()
                                except (FileNotFoundError, ProcessLookupError):
                                    continue
                                identity = info.st_dev, info.st_ino
                                if stat.S_ISREG(info.st_mode) and info.st_nlink == 0 and identity not in seen_files:
                                    seen_files.add(identity)
                                    anonymous += info.st_size
                    except PermissionError:
                        # The process left its address space while its descriptors were being read.
                        _confirm_exit(pid, proc_stat, exit_deadline)
            with os.scandir(f'/proc/{pid}/task') as tasks:
                for index, task in enumerate(tasks):
                    if index >= 4096:
                        break
                    try:
                        pending.extend(int(p) for p in bounded_read(task.path + '/children').split())
                    except (FileNotFoundError, ProcessLookupError):
                        pass
        except (FileNotFoundError, ProcessLookupError):
            pass
    return rss, anonymous


def bounded_read(path):
    with open(path, 'rb') as stream:
        return bounded_contents(stream)


def bounded_contents(stream):
    raw = stream.read(32769)
    if len(raw) > 32768:
        raise RuntimeError('Sandbox process observation exceeded byte budget')
    return raw


def main():
    prctl(1, signal.SIGKILL, 0, 0, 0)  # PR_SET_PDEATHSIG
    prctl(36, 1, 0, 0, 0)              # PR_SET_CHILD_SUBREAPER (dedicated sandbox supervisor)
    prctl(4, 0, 0, 0, 0)               # PR_SET_DUMPABLE = 0
    signal.signal(signal.SIGTERM, _on_stop_signal)
    signal.signal(signal.SIGINT, _on_stop_signal)
    spec_fd, status_fd = map(int, sys.argv[1:3])
    chunks, total = [], 0
    while True:
        chunk = os.read(spec_fd, 65536)
        if not chunk:
            break
        total += len(chunk)
        if total > 2 * 1024 * 1024:
            raise RuntimeError('Sandbox launch specification exceeded byte budget')
        chunks.append(chunk)
    raw = b''.join(chunks)
    spec = json.loads(raw)
    os.close(spec_fd)
    host_pid = os.getpid()
    channels = []
    spec['env']['DEMIFLOW_FORGE_SANDBOX_ACTIVE'] = '1'
    if spec.get('channels') and not spec.get('direct_network'):
        loopback()
    for name, fd in spec.get('channels', {}).items():
        listener = namespace_listener()
        spec['env']['DEMIFLOW_' + name.upper() + '_ENDPOINT'] = '127.0.0.1:' + str(listener.getsockname()[1])
        channels.append((socket.socket(fileno=fd), listener))
    placeholder = '__DEMIFLOW_MODEL_ENDPOINT__'
    if any(placeholder in argument for argument in spec['command']):
        endpoint = spec['env'].get('DEMIFLOW_MODEL_ENDPOINT')
        if endpoint is None:
            raise RuntimeError('Model endpoint placeholder requires the fixed model channel')
        spec['command'] = [argument.replace(placeholder, endpoint) for argument in spec['command']]
    read_error, write_error = os.pipe2(os.O_CLOEXEC)
    child = os.fork()
    if child == 0:
        try:
            prctl(1, signal.SIGKILL, 0, 0, 0)  # PR_SET_PDEATHSIG on child if supervisor dies
            os.setpgid(0, 0)
            os.close(read_error)
            os.chdir(spec['cwd'])
            rlimits = [
                (resource.RLIMIT_NOFILE, 2048),
                (resource.RLIMIT_FSIZE, spec['file_bytes']),
                (resource.RLIMIT_CORE, 0),
            ]
            if spec['seconds'] > 0:
                rlimits.append((resource.RLIMIT_CPU, max(1, int(spec['seconds']))))
            for kind, cap in rlimits:
                _, hard = resource.getrlimit(kind)
                cap = cap if hard == resource.RLIM_INFINITY else min(cap, hard)
                resource.setrlimit(kind, (cap, cap))
            close_except({0, 1, 2, write_error})
            landlock(spec['read_paths'], spec['write_paths'], spec['runtime_paths'], spec['identities'],
                     read_policy=spec['read_policy'], traversal_paths=spec['traversal_paths'],
                     denied_paths=spec['denied_paths'], credential_read_path=spec['credential_read_path'])
            drop_capabilities()
            seccomp(direct_network=bool(spec.get('direct_network', False)),
                    verifier=spec.get('role') == 'verifier')
            os.execve(spec['command'][0], spec['command'], spec['env'])
        except BaseException as error:
            os.write(write_error, (type(error).__name__ + ': ' + str(error))[:2048].encode())
            os._exit(126)
    try:
        os.setpgid(child, child)
    except OSError:
        pass
    os.close(write_error)
    if not select.select([read_error], [], [], spec['admission_seconds'])[0]:
        raise RuntimeError('Sandbox child confinement timed out')
    failure = os.read(read_error, 2049)
    os.close(read_error)
    if failure:
        os.write(status_fd, b'error:' + failure)
        return 126
    relay_failed = threading.Event()
    for channel, listener in channels:
        threading.Thread(target=namespace_channel,
            args=(channel, listener, spec['seconds'], relay_failed), daemon=True).start()
    os.write(status_fd, b'ready\n')
    os.close(status_fd)
    deadline = math.inf if spec['seconds'] == 0 else time.monotonic() + spec['seconds']
    last_disk = 0
    while time.monotonic() < deadline:
        while True:
            try:
                pid, state = os.waitpid(-1, os.WNOHANG)
            except ChildProcessError:
                return 125
            if not pid:
                break
            if pid == child:
                return os.waitstatus_to_exitcode(state) if os.WIFEXITED(state) else 128 + os.WTERMSIG(state)
        if relay_failed.is_set():
            sys.stderr.write('[sandbox] terminated (125): control/model channel relay failed\n')
            sys.stderr.flush()
            return 125
        check_disk = time.monotonic() - last_disk >= .2
        try:
            rss, anonymous = sample(host_pid, spec['processes'], files=check_disk, deadline=deadline, include_owner=False)
        except Exception as exc:
            sys.stderr.write(f'[sandbox] terminated (125): process/resource limit ({exc})\n')
            sys.stderr.flush()
            return 125
        if rss > spec['rss_bytes']:
            sys.stderr.write(f'[sandbox] terminated (125): rss_bytes={rss} exceeded limit={spec["rss_bytes"]}\n')
            sys.stderr.flush()
            return 125
        if check_disk:
            last_disk = time.monotonic()
            try:
                private_size, private_files = tree_usage([spec['private_home']])
                source_size, source_files = tree_usage(spec['source_roots'])
            except (FileNotFoundError, NotADirectoryError):
                time.sleep(.05)
                continue
            except Exception as exc:
                sys.stderr.write(f'[sandbox] terminated (125): disk scan failed ({type(exc).__name__}: {exc})\n')
                sys.stderr.flush()
                return 125
            total_bytes = private_size + max(0, source_size - spec['source_baseline_bytes']) + anonymous
            total_files = private_files + max(0, source_files - spec['source_baseline_files'])
            if total_bytes > spec['private_bytes'] or total_files > 8192:
                sys.stderr.write(
                    f'[sandbox] terminated (125): disk/files exceeded '
                    f'(bytes={total_bytes}/{spec["private_bytes"]}, files={total_files}/8192)\n'
                )
                sys.stderr.flush()
                return 125
        time.sleep(.05)
    sys.stderr.write(f'[sandbox] terminated (124): wall-clock deadline ({spec["seconds"]}s) exceeded\n')
    sys.stderr.flush()
    return 124


if __name__ == '__main__':
    try:
        result = main()
    except BaseException as exc:
        try:
            sys.stderr.write(f'[sandbox] terminated (126): {type(exc).__name__}: {exc}\n')
            sys.stderr.flush()
        except OSError:
            pass
        try:
            os.write(int(sys.argv[2]), ('error:' + type(exc).__name__ + ': ' + str(exc))[:2048].encode())
        except OSError:
            pass
        result = 126
    os._exit(_finish(result))
