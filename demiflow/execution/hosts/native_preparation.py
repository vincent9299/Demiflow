"""Run a finite native preparation in an admitted local process."""
from __future__ import annotations

import ctypes
from contextlib import ExitStack
from dataclasses import asdict, dataclass
import json
import math
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import uuid

from demiflow.execution.hosts.bounded_process import (
    LimitedWriter, PipeLog, sample_directory_bytes, _stop, _worker_environment, mandatory_json, slot,
)
from demiflow.execution.hosts.capacity import sample_cgroup_memory
from demiflow.execution.journal.native_diagnostics import FILE_BYTES, write_document
from demiflow.resources.process_observation import inherited_unit


@dataclass(frozen=True)
class PreparationLimits:
    threads: int
    memory_bytes: int
    max_rss_bytes: int
    max_scratch_bytes: int
    timeout_s: float
    admission_timeout_s: float
    cgroup_headroom_bytes: int

    def __post_init__(self):
        for key in ('threads', 'memory_bytes', 'max_rss_bytes', 'max_scratch_bytes', 'cgroup_headroom_bytes'):
            if type(getattr(self, key)) is not int or getattr(self, key) <= 0:
                raise ValueError(f'{key} must be a positive integer')
        for key in ('timeout_s', 'admission_timeout_s'):
            value = getattr(self, key)
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
                raise ValueError(f'{key} must be a finite positive number')
        if self.memory_bytes >= self.max_rss_bytes:
            raise ValueError('max_rss_bytes must leave room beyond the native memory pool')


class PreparationError(RuntimeError):
    def __init__(self, message, report):
        super().__init__(message)
        self.report = report


class PreparationTimeout(PreparationError, TimeoutError):
    pass


class PreparationExitUnknown(PreparationError):
    """The child may still hold its slot and be writing staged files."""


def _start_preparation(worker, control, env, locks, inherited_fds=()):
    descriptors = [lock.fileno() for lock in locks] + list(inherited_fds)
    descriptors.extend(inherited_unit())
    return subprocess.Popen([sys.executable, '-B', '-m', worker, str(control)],
                            env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, start_new_session=True,
                            pass_fds=tuple(dict.fromkeys(descriptors)))


def _read_result(path, maximum):
    with path.open('rb') as stream:
        if not 0 < os.fstat(stream.fileno()).st_size <= maximum:
            raise ValueError('Native preparation control file exceeds its byte budget')
        return json.load(stream)


def _note(path, report):
    try:
        write_document(path, report)
    except (OSError, ValueError):
        pass  # Optional logs never decide if the worker prepared its result.


def run_preparation(*, worker, job, request, slots, diagnostics,
                    environment, staged_directory=None, max_staged_bytes=None,
                    max_total_disk_bytes=None, check_stop=lambda: None,
                    scratch_root=None, inherited_fds=()):
    """Hold the native slot through child exit and verify the bounded receipt."""
    options = slots.options
    with slots.admit(check_open=check_stop) as (number, locks):
        directory = Path(tempfile.mkdtemp(prefix='demiflow-native-preparation-', dir=scratch_root))
        keep_scratch = False
        try:
            return _run_preparation(worker, job, request, options, diagnostics, environment,
                                    staged_directory, max_staged_bytes, max_total_disk_bytes,
                                    check_stop, directory, number, locks, inherited_fds)
        except PreparationExitUnknown:
            # The child itself owns the inherited lock until it really exits.
            # Its directory is also live until then.
            keep_scratch = True
            raise
        finally:
            if not keep_scratch:
                shutil.rmtree(directory, ignore_errors=True)


def _run_preparation(worker, job, request, options, diagnostics, environment,
                     staged_directory, max_staged_bytes, max_total_disk_bytes,
                     check_stop, directory, number, locks, inherited_fds):
    import cloudpickle
    import psutil

    with ExitStack() as stack:
        identity = job.replace('_', '-') + '-' + uuid.uuid4().hex
        try:
            diagnostic = stack.enter_context(slot(diagnostics, identity))
        except (OSError, RuntimeError):
            diagnostic = Path(stack.enter_context(tempfile.TemporaryDirectory(
                prefix='diagnostics-', dir=directory)))
        lead = time.monotonic()
        deadline = lead + options.timeout_s
        report = dict(complete=False, success=False, job=job, job_id=identity,
                      diagnostic_directory=str(diagnostic), guard=None, slot=number,
                      peak_rss_bytes=0, peak_scratch_bytes=0, peak_staged_bytes=0,
                      options=asdict(options), sample_interval_s=.1,
                      cgroup_memory_policy='current-minus-clean-inactive-file-v1')
        process = None
        log = None
        maximum = min(options.max_scratch_bytes, options.max_rss_bytes // 8, 64 << 20)
        control = directory / 'request.json'
        mandatory_json(control, dict(request=request, parent_pid=os.getpid(), slot=number,
                                     threads=options.threads, max_result_bytes=maximum))
        env = _worker_environment(options.threads)
        for name, value in environment.items():
            if value is None:
                env.pop(name, None)
            else:
                env[name] = value
        env['TMPDIR'] = str(directory)
        _note(diagnostic / 'request.json', request)

        def sample_disk():
            scratch = sample_directory_bytes(directory)
            staged = sample_directory_bytes(staged_directory) if staged_directory is not None else 0
            report['peak_scratch_bytes'] = max(report['peak_scratch_bytes'], scratch)
            report['peak_staged_bytes'] = max(report['peak_staged_bytes'], staged)
            if scratch > options.max_scratch_bytes:
                return 'scratch'
            if max_staged_bytes is not None and staged > max_staged_bytes:
                return 'staged_bytes'
            if max_total_disk_bytes is not None and scratch + staged > max_total_disk_bytes:
                return 'total_disk_bytes'
            return None

        try:
            check_stop()
            process = _start_preparation(worker, control, env, locks, inherited_fds)
            log = PipeLog(process.stdout, diagnostic)
            report['pid'] = process.pid
            _note(diagnostic / 'result.json', report)
            owned = psutil.Process(process.pid)
            next_disk = lead
            while process.poll() is None:
                check_stop()
                log.drain()
                try:
                    rss = owned.memory_info().rss
                except psutil.NoSuchProcess:
                    break
                report['peak_rss_bytes'] = max(report['peak_rss_bytes'], rss)
                now = time.monotonic()
                memory = sample_cgroup_memory()
                if now >= deadline:
                    report['guard'] = 'timeout'
                elif rss > options.max_rss_bytes:
                    report['guard'] = 'rss'
                elif memory and memory[0] > memory[1] - options.cgroup_headroom_bytes:
                    report['guard'] = 'cgroup_memory'
                elif now >= next_disk:
                    report['guard'] = sample_disk()
                    next_disk = now + 1
                if report['guard']:
                    _stop(process)
                    break
                time.sleep(max(0, min(.1, deadline - time.monotonic())))
            report['exit_code'] = process.wait()
            check_stop()
            log.drain()
            outcome_file = directory / 'outcome.json'
            outcome = _read_result(outcome_file, FILE_BYTES) if outcome_file.exists() else {}
            if type(outcome) is not dict or type(outcome.get('peak_rss_bytes', 0)) is not int:
                raise PreparationError('Invalid native preparation exit evidence', report)
            report['worker'] = outcome
            report['peak_rss_bytes'] = max(report['peak_rss_bytes'], outcome.get('peak_rss_bytes', 0))
            if not report['guard']:
                report['guard'] = sample_disk()
                if report['peak_rss_bytes'] > options.max_rss_bytes:
                    report['guard'] = 'rss'
            if report['guard'] or report['exit_code'] or outcome.get('pid') != process.pid:
                error = PreparationTimeout if report['guard'] == 'timeout' else PreparationError
                raise error(f"Native {job} preparation failed ({report['guard'] or report['exit_code']})", report)
            with (directory / 'result.pickle').open('rb') as stream:
                if not 0 < os.fstat(stream.fileno()).st_size <= maximum:
                    raise PreparationError('Native preparation response exceeds its byte budget', report)
                ok, value = cloudpickle.load(stream)
            if type(ok) is not bool or (not ok and not isinstance(value, Exception)):
                raise PreparationError('Invalid native preparation response', report)
            if not ok:
                raise value
            report['success'] = True
            return value
        except BaseException as error:
            if process is not None and process.poll() is None:
                try:
                    _stop(process)
                except (OSError, subprocess.TimeoutExpired):
                    pass
                if process.poll() is None:
                    report.update(exit_unknown=True, scratch_directory=str(directory))
                    raise PreparationExitUnknown('Native preparation exit is unconfirmed', report) from error
            raise
        finally:
            if log is not None:
                log.close()
            report.update(complete=not report.get('exit_unknown'), seconds=time.monotonic()-lead)
            _note(diagnostic / 'result.json', report)


def prepare_in_child(control, prepare):
    """Bind parent death and CPU affinity before executing a specialist entry."""
    import cloudpickle
    import faulthandler

    request = _read_result(control, FILE_BYTES)
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(1, signal.SIGKILL, 0, 0, 0) != 0:
        raise OSError(ctypes.get_errno(), 'Unable to set native preparation parent-death signal')
    if os.getppid() != request['parent_pid']:
        raise RuntimeError('Native preparation parent exited before worker initialization')
    allowed = sorted(os.sched_getaffinity(0))
    threads = request['threads']
    end = len(allowed) - request['slot'] * threads
    if end < threads:
        raise RuntimeError('Native preparation has no assigned CPU slots')
    os.sched_setaffinity(0, allowed[end-threads:end])
    faulthandler.enable()
    try:
        value = True, prepare(request['request'])
    except Exception as error:
        value = False, error
    with control.with_name('result.pickle').open('xb') as stream:
        cloudpickle.dump(value, LimitedWriter(stream, request['max_result_bytes']))
    with open('/proc/self/status') as fields:
        peak = next(int(line.split()[1]) * 1024 for line in fields if line.startswith('VmHWM:'))
    mandatory_json(control.with_name('outcome.json'), dict(pid=os.getpid(), peak_rss_bytes=peak))
