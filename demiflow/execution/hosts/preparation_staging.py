"""Run-owned native scratch with a child-held release proof."""
from contextlib import contextmanager
import fcntl
import os
from pathlib import Path
import re
import shutil
import uuid

from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from .native_preparation import PreparationExitUnknown

_PREFIX = 'native-preparation-'


def _open(path):
    return os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC | os.O_NOFOLLOW)


@contextmanager
def owned_preparation_stage(run, maximum):
    """Charge the original run before a process can write to its scratch."""
    root = run.directory / 'scratch'
    root.mkdir(parents=True, exist_ok=True)
    path = root / (_PREFIX + uuid.uuid4().hex)
    run.allocate_artifact(path, size=maximum, atomic=False)
    complete = True
    try:
        path.mkdir(mode=0o700)
        fd = _open(path)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            yield path, fd
        except PreparationExitUnknown:
            complete = False
            raise
        finally:
            try:
                if complete:
                    shutil.rmtree(path)
            finally:
                os.close(fd)
    finally:
        if complete:
            run.release_temporaries([path])


def reclaim_preparation_stage(path):
    """Release a journal-selected scratch directory only after physical exit."""
    path = Path(path)
    if path.parent.name != 'scratch' or re.fullmatch(_PREFIX + r'[0-9a-f]{32}', path.name) is None:
        return None
    try:
        fd = _open(path)
    except FileNotFoundError:
        return 0
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RecoveryContractError('Native preparation still owns its scratch directory') from exc
        shutil.rmtree(path)
        return 1
    finally:
        os.close(fd)
