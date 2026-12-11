"""Artifact publication where links into another directory are refused (Landlock before ABI 2)."""
import ctypes
import errno
import json
import os
from pathlib import Path
import platform
import subprocess
import sys

import pytest

from test_runtime_v3_artifact_accounting import consumed, store_fixture

CONTENT = b'published where links cannot reparent'


def test_publication_copies_beside_the_target_when_links_cannot_reparent(tmp_path, monkeypatch):
    real_link, refused = os.link, []

    def link(source, target, *args, **kwargs):
        if Path(source).parent != Path(target).parent:
            refused.append(Path(source).name)
            raise OSError(errno.EXDEV, 'Invalid cross-device link', str(source))
        return real_link(source, target, *args, **kwargs)

    from demiflow.execution.storage import objects as store_module
    real_copy, copies = store_module._publish_copy, []

    def copy(staging, target, **facts):
        copies.append(Path(target).name)
        return real_copy(staging, target, **facts)

    with store_fixture(tmp_path, ceiling=2048) as (run, store, port):
        monkeypatch.setattr(os, 'link', link)
        monkeypatch.setattr(store_module, '_publish_copy', copy)
        first = store.put(iter([CONTENT]), max_bytes=1024, media_type='application/octet-stream')
        again = store.put(iter([CONTENT]), max_bytes=1024, media_type='application/octet-stream')
        monkeypatch.undo()
        objects = store.root / store.store_id / 'objects'
        # Each put tries the link from staging; only the first one publishes a copy, the second finds the object.
        assert len(refused) == 2 and all(name.startswith('.pending-') for name in refused)
        assert copies == [first.digest]
        assert first == again and store.inspect(first)
        assert b''.join(store.read(first, max_bytes=1024)) == CONTENT
        assert sorted(path.name for path in objects.iterdir()) == [first.digest]
        assert (objects / first.digest).stat().st_nlink == 1
        assert not list(store._staging.iterdir())
        assert consumed(run) == len(CONTENT)


def _landlock_abi():
    if not sys.platform.startswith('linux') or platform.machine() != 'x86_64':
        return 0
    abi = ctypes.CDLL(None, use_errno=True).syscall(444, 0, 0, 1)
    return abi if abi > 0 else 0


# Every Landlock ABI 1 right is granted on /, REFER never is: the kernel then refuses
# every link or rename into another directory, as in a sandbox on Linux before 5.19.
CHILD = r'''
import ctypes, errno, json, os, sys
from pathlib import Path

sys.path.insert(0, sys.argv[1])
work = Path(sys.argv[2])
libc = ctypes.CDLL(None, use_errno=True)


class Attr(ctypes.Structure):
    _fields_ = [('handled_access_fs', ctypes.c_uint64)]


class PathRule(ctypes.Structure):
    _pack_ = 1
    _fields_ = [('allowed_access', ctypes.c_uint64), ('parent_fd', ctypes.c_int32)]


rights = (1 << 13) - 1
ruleset = libc.syscall(444, ctypes.byref(Attr(rights)), ctypes.sizeof(Attr), 0)
root = os.open('/', os.O_PATH | os.O_CLOEXEC)
assert ruleset >= 0 and libc.syscall(445, ruleset, 1, ctypes.byref(PathRule(rights, root)), 0) == 0
assert libc.prctl(38, 1, 0, 0, 0) == 0 and libc.syscall(446, ruleset, 0) == 0


def attempt(action):
    try:
        action()
        return 'allowed'
    except OSError as exc:
        return errno.errorcode[exc.errno]


(work / 'a').mkdir(parents=True)
(work / 'b').mkdir()
(work / 'a' / 'f').write_bytes(b'x')
result = dict(reparent=attempt(lambda: os.link(work / 'a' / 'f', work / 'b' / 'f')),
              same_directory=attempt(lambda: os.link(work / 'a' / 'f', work / 'a' / 'g')))
from test_runtime_v3_artifact_accounting import store_fixture
with store_fixture(work / 'store') as (run, store, port):
    ref = store.put(iter([sys.argv[3].encode()]), max_bytes=1024, media_type='application/octet-stream')
    objects = store.root / store.store_id / 'objects'
    result.update(inspect=store.inspect(ref), content=b''.join(store.read(ref, max_bytes=1024)).decode(),
                  digest=ref.digest, objects=sorted(path.name for path in objects.iterdir()),
                  links=(objects / ref.digest).stat().st_nlink,
                  staging=sorted(path.name for path in store._staging.iterdir()))
print(json.dumps(result))
'''


@pytest.mark.skipif(_landlock_abi() < 1, reason='Landlock is unavailable')
def test_publication_inside_a_landlock_domain_that_refuses_reparenting(tmp_path):
    script = tmp_path / 'child.py'
    script.write_text(CHILD)
    done = subprocess.run([sys.executable, str(script), str(Path(__file__).parent), str(tmp_path / 'work'), CONTENT.decode()],
                          capture_output=True, text=True, timeout=120)
    assert done.returncode == 0, done.stderr
    result = json.loads(done.stdout.splitlines()[-1])
    assert result['reparent'] == 'EXDEV' and result['same_directory'] == 'allowed'
    assert result['inspect'] and result['content'] == CONTENT.decode()
    assert result['objects'] == [result['digest']] and result['links'] == 1 and result['staging'] == []
