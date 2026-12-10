"""Shared resource ownership for finite Lance preparation processes."""
import hashlib
import json
import os
from pathlib import Path
import stat
import sys
import tempfile

from demiflow.execution.hosts.bounded_process import ProcessSlots


def lance_slots(resources):
    if not sys.platform.startswith('linux'):
        raise ValueError('Managed Lance preparation requires Linux process/lock support')
    capacity = {'threads': resources.threads, 'rss': resources.max_rss_bytes}
    group = hashlib.sha256(Path('/proc/self/cgroup').read_bytes() + json.dumps(capacity).encode()).hexdigest()[:16]
    # The directory name is retained so existing Lance index processes share the same slots.
    directory = Path(tempfile.gettempdir()) / f'demiflow-index-{os.getuid()}-{group}'
    directory.mkdir(mode=0o700, exist_ok=True)
    info = directory.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o022:
        raise PermissionError('Lance preparation slot directory is not owned by the current user')
    slots = ProcessSlots(directory, resources, label='Lance preparation')
    slots.initialize()
    return slots
