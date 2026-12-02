"""Test-only observation of real owned service PIDs across native hosts."""
import json
import os
from pathlib import Path
import subprocess
import time


def install(monkeypatch=None):
    marker = os.environ.get('DEMIFLOW_TEST_SERVICE_MARKER')
    output = os.environ.get('DEMIFLOW_TEST_SERVICE_EVENTS')
    if not marker or not output:
        return
    original = subprocess.Popen
    def observed(command, *args, **kwargs):
        process = original(command, *args, **kwargs)
        if isinstance(command, (tuple, list)) and any(marker in str(part) for part in command):
            raw = (json.dumps({'pid': process.pid}) + '\n').encode()
            descriptor = os.open(output, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
            try:
                os.write(descriptor, raw)
            finally:
                os.close(descriptor)
        return process
    if monkeypatch is None:
        subprocess.Popen = observed
    else:
        monkeypatch.setattr(subprocess, 'Popen', observed)


class RecordedProcess:
    def __init__(self, pid):
        self.pid = pid
    def poll(self):
        try:
            os.kill(self.pid, 0)
        except ProcessLookupError:
            return 0
        return None
    def wait(self, timeout=5):
        until = time.monotonic() + timeout
        while self.poll() is None:
            if time.monotonic() > until:
                raise TimeoutError('Observed service process did not exit')
            time.sleep(.01)
        return 0


class ServiceProcesses:
    def __init__(self, path):
        self.path = Path(path)
    def _values(self):
        if not self.path.exists():
            return []
        assert self.path.stat().st_size <= 256 * 1024
        return [RecordedProcess(pid) for pid in dict.fromkeys(
            json.loads(line)['pid'] for line in self.path.read_text().splitlines())]
    def __iter__(self):
        return iter(self._values())
    def __len__(self):
        return len(self._values())
    def __getitem__(self, index):
        return self._values()[index]
