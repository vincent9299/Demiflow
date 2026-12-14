"""One optional local process per trusted host domain. No Agent or user code runs here."""
import fcntl
import os
from pathlib import Path
import sys
import time

if __name__ == '__main__':
    sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from demiflow.forge import delegation
from demiflow.forge.operations import supervision
from demiflow.forge.schema import ForgeError
from demiflow.forge.workflows.projects import LocalHost


def run(domain, load_host):
    if not (len(domain) == 64 and all(c in '0123456789abcdef' for c in domain)):
        raise ValueError('Invalid host domain')
    path = delegation.directory() / (domain + '.lock')
    fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return
        failures = {}
        delay = 1
        while True:
            batch = delegation.watching(domain)
            if not batch:
                # A new issuer between the last SELECT and unlock may have lost its launch race.
                fcntl.flock(fd, fcntl.LOCK_UN)
                if not delegation.watching(domain):
                    return
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    return
                continue
            changed = False
            for grant in batch:
                token = grant['id']
                try:
                    changed |= supervision.step(grant, load_host(grant['binding'])) is not None
                    failures.pop(token, None)
                except Exception as exc:
                    count = failures.get(token, 0) + 1
                    failures[token] = count
                    if not isinstance(exc, PermissionError) and count < 3:
                        continue
                    reason = ('permission_denied' if isinstance(exc, PermissionError) else
                              getattr(exc, 'code', None) or 'facts_unavailable')
                    if getattr(exc, 'blocker', None):
                        reason = exc.blocker
                    try:
                        delegation.update(grant['root'], grant['kind'], grant['target'], token,
                                      attempt=grant['attempt'], status='blocked', reason=reason)
                    except ForgeError:
                        pass  # The receipt changed while this operation was in flight.
            failures = {g['id']: failures[g['id']] for g in batch if g['id'] in failures}
            delay = 1 if changed or failures else min(10, delay * 2)
            time.sleep(delay)
    finally:
        os.close(fd)


if __name__ == '__main__':
    run(sys.argv[1], lambda binding: LocalHost(binding['pythons']))
