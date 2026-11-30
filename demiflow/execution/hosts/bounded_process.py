"""Linux process guards and file-backed native admission shared by specialist hosts."""
from __future__ import annotations

import fcntl
import json
import os
from pathlib import Path
import signal
import stat
import subprocess
import sys
import time
import uuid
from contextlib import contextmanager

from demiflow.execution.hosts.capacity import sample_cgroup_memory
from demiflow.execution.journal.native_diagnostics import FILE_BYTES, write_document


SLOTS = 16


def write_json_atomic(path, value):
    temporary = path.with_suffix('.tmp')
    temporary.write_text(json.dumps(value, ensure_ascii=False, indent=2))
    temporary.replace(path)


def sample_directory_bytes(path, *, max_entries=1_000_000, max_depth=64, max_seconds=5):
    """Sample owned regular files while spill directories may disappear.

    Stream entries, keeping at most max_depth scandir handles; never build a
    directory-wide list. Only vanished paths are ignored. Other I/O errors or
    scan limits fail the job, rather than returning an incomplete budget check.
    Elapsed checks cannot interrupt a blocked filesystem syscall.
    """
    deadline=time.monotonic()+max_seconds
    visited=0

    def scan(directory, depth):
        nonlocal visited
        if depth>max_depth:
            raise RuntimeError('Resource directory scan depth limit exceeded')
        try:
            entries=os.scandir(directory)
        except FileNotFoundError:
            return 0
        total=0
        with entries:
            for entry in entries:
                visited+=1
                if visited>max_entries or time.monotonic()>deadline:
                    raise RuntimeError('Resource directory scan budget exceeded')
                try:
                    mode=entry.stat(follow_symlinks=False)
                    if stat.S_ISDIR(mode.st_mode):
                        total+=scan(entry.path,depth+1)
                    elif stat.S_ISREG(mode.st_mode):
                        total+=mode.st_size
                except FileNotFoundError:
                    # The worker can retire a spill file/directory between
                    # enumeration and opening/stat. Continue with siblings.
                    continue
        return total

    return scan(path,1)


def _cpu_capacity():
    available = len(os.sched_getaffinity(0))
    try:
        quota, period = Path('/sys/fs/cgroup/cpu.max').read_text().split()
        if quota != 'max':
            available = min(available, max(1, int(quota) // int(period)))
    except (OSError, ValueError):
        pass
    return available


def _stop(process):
    if process.poll() is not None:
        return
    try:
        os.killpg(process.pid, signal.SIGTERM)
    except ProcessLookupError:
        return
    try:
        process.wait(timeout=2)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        process.wait(timeout=5)


def _worker_environment(threads):
    env = os.environ.copy()
    env['PYTHONPATH'] = os.pathsep.join(str(p or Path.cwd()) for p in sys.path)
    for name in ('TOKIO_WORKER_THREADS', 'RAYON_NUM_THREADS', 'OMP_NUM_THREADS', 'OPENBLAS_NUM_THREADS'):
        env[name] = str(threads)
    return env


class ProcessSlots:
    """Use the original capacity files, locks and child-held slot descriptors."""

    def __init__(self, resources, options, *, max_concurrent=1, slot_capacity=None,
                 cpu=_cpu_capacity, memory=sample_cgroup_memory, label='Native process',
                 job_name='job'):
        self.resources = Path(resources)
        self.options = options
        self.max_concurrent = max_concurrent
        self._slot_capacity = (dict(slot_capacity) if slot_capacity is not None else {
            'max_rss_bytes_per_slot': options.max_rss_bytes,
            'threads_per_slot': options.threads,
        })
        self._cpu = cpu
        self._memory = memory
        self._label = label
        self._job_name = job_name

    def initialize(self):
        capacity = {'slots': self.max_concurrent, **self._slot_capacity}
        if capacity['threads_per_slot'] * self.max_concurrent > self._cpu():
            raise ValueError(f'{self._label} slots exceed the container CPU allowance')
        memory = self._memory()
        reservation = capacity['max_rss_bytes_per_slot'] * self.max_concurrent
        if memory and reservation + self.options.cgroup_headroom_bytes >= memory[1]:
            raise ValueError(f'{self._label} slot reservations exceed the container memory allowance')
        self.resources.mkdir(parents=True, exist_ok=True)
        with (self.resources / 'capacity.lock').open('a+b') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            path = self.resources / 'capacity.json'
            if path.exists() and json.loads(path.read_text()) != capacity:
                raise ValueError(f'Existing {self._label} resource_directory has different slot capacity')
            if not path.exists():
                write_json_atomic(path, capacity)

    def _reservation(self, slot):
        """Read only a bounded record. Legacy/corrupt busy slots reserve capacity.

        Call under capacity.lock, and only after the slot lock is found busy.
        Free-slot records have no authority, including after a process crash.
        """
        import fcntl
        fallback = (self._slot_capacity['max_rss_bytes_per_slot'], self.options.cgroup_headroom_bytes)
        try:
            with (self.resources / f'slot-{slot}.json').open('rb') as stream:
                raw = stream.read(4097)
            if len(raw) > 4096:
                return fallback
            record = json.loads(raw)
            rss, headroom = record['max_rss_bytes'], record['cgroup_headroom_bytes']
            if (type(rss) is not int or not 0 < rss <= fallback[0]
                    or type(headroom) is not int or headroom <= 0):
                return fallback
            # A separate, parent-owned lease authenticates the live record.
            # Old processes only own the slot lock: they must not inherit a
            # stale small reservation left by a crashed newer process.
            with (self.resources / f'slot-{slot}.lease').open('a+b') as lease:
                try:
                    fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    return rss, headroom
            return fallback[0], max(fallback[1], headroom)
        except (OSError, ValueError, KeyError, TypeError):
            return fallback

    @contextmanager
    def admit(self, slots_required=1, *, check_open=lambda: None):
        import fcntl
        if not 1 <= slots_required <= self.max_concurrent:
            raise ValueError('Invalid native execution slot reservation')
        deadline = time.monotonic() + self.options.admission_timeout_s
        while True:
            check_open()
            chosen = None
            # Serialize admission across processes, including reservations for
            # children that hold a slot but have not allocated their RSS yet.
            with (self.resources / 'capacity.lock').open('a+b') as capacity:
                fcntl.flock(capacity, fcntl.LOCK_EX)
                free = []
                reserved = 0
                headroom = self.options.cgroup_headroom_bytes
                for slot in range(self.max_concurrent):
                    lock = (self.resources / f'slot-{slot}.lock').open('a+b')
                    try:
                        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        free.append((slot, lock))
                    except BlockingIOError:
                        rss, extra = self._reservation(slot)
                        reserved += rss
                        headroom = max(headroom, extra)
                        lock.close()
                memory = self._memory()
                # Existing RSS may be counted twice: deliberate conservative
                # admission, not a claim to accurately measure available RAM.
                needed = reserved + slots_required * self.options.max_rss_bytes + headroom
                if len(free) >= slots_required and (not memory or memory[0] + needed < memory[1]):
                    chosen, free = free[:slots_required], free[slots_required:]
                    token = uuid.uuid4().hex
                    leases = []
                    try:
                        for slot, _ in chosen:
                            lease = (self.resources / f'slot-{slot}.lease').open('a+b')
                            leases.append(lease)
                            fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
                            write_json_atomic(self.resources / f'slot-{slot}.json', {
                                'max_rss_bytes': self.options.max_rss_bytes,
                                'cgroup_headroom_bytes': self.options.cgroup_headroom_bytes,
                                'pid': os.getpid(), 'token': token})
                    except BaseException:
                        for lease in leases:
                            lease.close()
                        for _, lock in chosen + free:
                            lock.close()
                        raise
                for _, lock in free:
                    lock.close()
            if chosen:
                try:
                    yield chosen[0][0], tuple(lock for _, lock in chosen)
                finally:
                    try:
                        with (self.resources / 'capacity.lock').open('a+b') as capacity:
                            fcntl.flock(capacity, fcntl.LOCK_EX)
                            for slot, _ in chosen:
                                # We still own the slot locks. An old worker may
                                # leave a record; it is ignored once unlocked.
                                (self.resources / f'slot-{slot}.json').unlink(missing_ok=True)
                    finally:
                        for lease in leases:
                            lease.close()
                        for _, lock in chosen:
                            lock.close()
                return
            if time.monotonic() >= deadline:
                raise TimeoutError(f'{self._label} resource admission timed out; no {self._job_name} was launched')
            time.sleep(0.05)


class LimitedWriter:
    def __init__(self, stream, maximum):
        self.stream, self.remaining = stream, maximum

    def write(self, raw):
        size = memoryview(raw).nbytes
        if size > self.remaining:
            raise ValueError("Native result IPC byte budget exceeded")
        self.remaining -= size
        return self.stream.write(raw)

def mandatory_json(path, value):
    # Unlike optional diagnostics, required IPC may not truncate a fact.
    temporary = path.with_suffix(".tmp")
    try:
        with temporary.open("wb") as stream:
            bounded = LimitedWriter(stream, FILE_BYTES)
            for chunk in json.JSONEncoder(
                ensure_ascii=False, allow_nan=False
            ).iterencode(value):
                bounded.write(chunk.encode())
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)

@contextmanager
def slot(root, identity):
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    candidates = []
    for number in range(SLOTS):
        path = root / ("slot-" + str(number))
        marker = path / "identity.json"
        candidates.append(
            (marker.stat().st_mtime_ns if marker.exists() else -1, number)
        )
    for _, number in sorted(candidates):
        path = root / ("slot-" + str(number))
        path.mkdir(exist_ok=True)
        fd = os.open(path / "owner.lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                continue
            # Closed names only: never recurse into an unknown directory.
            with os.scandir(path) as entries:
                for count, entry in enumerate(entries):
                    if (
                        count >= 16
                        or entry.is_symlink()
                        or not entry.is_file(follow_symlinks=False)
                    ):
                        raise RuntimeError(
                            "Managed diagnostic slot exceeds shape budget"
                        )
                    if entry.name != "owner.lock":
                        Path(entry.path).unlink()
            write_document(path / "identity.json", {"query_id": identity})
            yield path
            return
        finally:
            os.close(fd)
    raise RuntimeError("Managed diagnostic slots exhausted")

class PipeLog:
    """Consume a nonblocking pipe with bounded work and four rotating segments."""

    def __init__(self, pipe, directory):
        self.pipe, self.directory = pipe, Path(directory)
        os.set_blocking(pipe.fileno(), False)
        self.total, self.used, self.segment = 0, 0, 0
        self.stream = None
        self.eof = False
        self.disabled = False

    def drain(self):
        for _ in range(4):
            try:
                raw = os.read(self.pipe.fileno(), FILE_BYTES)
            except BlockingIOError:
                return
            if not raw:
                self.eof = True
                return
            self.total += len(raw)
            if self.disabled:
                continue
            try:
                while raw:
                    if self.stream is None or self.used == FILE_BYTES:
                        if self.stream:
                            self.stream.close()
                        self.stream = (
                            self.directory / f"worker-{self.segment%4}.log"
                        ).open("wb")
                        self.segment += 1
                        self.used = 0
                    chunk, raw = (
                        raw[: FILE_BYTES - self.used],
                        raw[FILE_BYTES - self.used :],
                    )
                    self.stream.write(chunk)
                    self.stream.flush()
                    self.used += len(chunk)
            except OSError:
                self.disabled = True
                if self.stream:
                    try:
                        self.stream.close()
                    except OSError:
                        pass
                    self.stream = None

    def close(self):
        if self.stream:
            try:
                self.stream.close()
            except OSError:
                pass
        self.pipe.close()
