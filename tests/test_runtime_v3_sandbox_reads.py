"""A Flow runs where every path under / is readable but / itself is not, as in a development session.

The development sandbox inherits the user's reads, except that / and the other parents of private directories
grant no directory read of their own. Engine code that anchors at / must look it up, not open it for reading.
"""
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

import landlock_abi1

WORKTREE = Path(__file__).resolve().parents[1]

FLOW = r"""
import json, sys
from pathlib import Path
work = Path(sys.argv[1])
sys.path.insert(0, str(work / 'project'))
from demiflow import data
from demiflow.execution.pipeline.run_context import RunContext
import shout
try:
    os_open_root = __import__('os').open('/', __import__('os').O_RDONLY | __import__('os').O_DIRECTORY)
except PermissionError:
    confined = True
else:
    confined = False
with RunContext.start(work / 'run') as run, data.local_execution():
    data.from_items([{'v': 'a'}, {'v': 'b'}]).map(shout.loud).write_json(str(work / 'out' / 'rows.json'))
print(json.dumps({'confined': confined, 'rows': [json.loads(line) for line in (work / 'out' / 'rows.json').read_text().splitlines()]}))
"""


READS = r"""
import hashlib, json, sys
from pathlib import Path
from demiflow.execution.storage.model_store import open_regular_file
from demiflow.execution.storage.object_resources import object_name, verify_object
work = Path(sys.argv[1])
raw = b'object bytes'
sha = hashlib.sha256(raw).hexdigest()
resource = {'root_id': 'r1', 'physical_root': str(work / 'objects')}
path = work / 'objects' / sha[:2] / sha
class Store:
    def reference(self, digest):
        return digest
verify_object({'path': object_name(resource, path), 'bytes': len(raw), 'sha256': sha}, root=work / 'objects',
              resource=resource, store=Store(), maximum=1024)
with open_regular_file(work / 'model' / 'weights.bin') as stream:
    weights = stream.read()
print(json.dumps({'object': 'verified', 'weights': weights.decode()}))
"""


WALKS = r"""
import json, os, sys, time
from pathlib import Path
from demiflow.execution.native_queue.raw_objects import _directory
from demiflow.execution.journal.run_reader import read_run
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.forge.runs.storage import remove_attempt_work
work = Path(sys.argv[1])
fd = _directory(work / 'raw' / 'a' / 'b', create=True)
os.fsync(fd)
os.close(fd)
with RunContext.start(work / 'run'):
    pass
with read_run(work / 'run') as reader:
    observed = type(reader).__name__
(work / 'attempts' / 'w1' / 'deep').mkdir(parents=True)
remove_attempt_work(work / 'attempts' / 'w1', deadline=time.monotonic() + 60)
print(json.dumps({'raw': (work / 'raw' / 'a' / 'b').is_dir(), 'reader': bool(observed),
                  'removed': not (work / 'attempts' / 'w1').exists()}))
"""


def _like_sandbox(tmp_path, code):
    writable = [str(tmp_path)] + [value for key, value in sorted(os.environ.items())
                                  if key in ('HOME', 'TMPDIR', 'DEMIFLOW_RESOURCE_ROOT', 'DEMIFLOW_RESOURCE_HOME',
                                             'DEMIFLOW_FORGE_DOMAIN', 'DEMIFLOW_LOCATION_CACHE') and os.path.isdir(value)]
    env = dict(os.environ, PYTHONPATH=str(WORKTREE) + ':' + str(WORKTREE / 'tests'), PYTHONDONTWRITEBYTECODE='1')
    return subprocess.run([sys.executable, '-B', '-m', 'landlock_abi1', '--like-sandbox', ':'.join(writable), code,
                           str(tmp_path)], cwd=WORKTREE, env=env, capture_output=True, text=True, timeout=180)


def test_a_flow_runs_inside_the_real_development_sandbox(tmp_path):
    """The launcher of development sessions: inherited reads, project network, scoped writes."""
    from demiflow.forge.runtime.sandbox.sandbox import SandboxSpec, backend_readiness, launch_sandbox
    if not backend_readiness().get('available'):
        pytest.skip('The development sandbox is unavailable on this host')
    work, home = tmp_path / 'work', tmp_path / 'home'
    (work / 'project').mkdir(parents=True)
    (work / 'out').mkdir()
    home.mkdir(mode=0o700)
    (work / 'project' / 'shout.py').write_text('def loud(row):\n    return {"v": row["v"].upper()}\n')
    domains = {name: tmp_path / name for name in ('resources', 'forge', 'locations', 'tmp')}
    for path in domains.values():
        path.mkdir()
    runtime = [str(WORKTREE), *sorted({sys.prefix, sys.base_prefix})] + [path for path in ('/usr', '/lib', '/lib64')
                                                                        if os.path.isdir(path)]
    spec = SandboxSpec(read_paths=(), write_paths=(str(work), *map(str, domains.values())), runtime_paths=tuple(runtime),
                       protected_paths=(), private_home=str(home), read_policy='inherit_os', seconds=170, processes=64,
                       rss_bytes=8 * 1024**3, private_bytes=512 * 1024**2, file_bytes=64 * 1024**2, direct_network=True)
    env = {'PATH': '/usr/bin:/bin', 'LANG': 'C.UTF-8', 'HOME': str(home), 'TMPDIR': str(domains['tmp']),
           'DEMIFLOW_RESOURCE_ROOT': str(domains['resources']), 'DEMIFLOW_RESOURCE_HOME': str(home),
           'DEMIFLOW_FORGE_DOMAIN': str(domains['forge']), 'DEMIFLOW_LOCATION_CACHE': str(domains['locations'])}
    # The launcher may load an installed demiflow first; the child imports the tree under test.
    code = ('import sys\n'
            'sys.meta_path[:] = [f for f in sys.meta_path if "editable" not in type(f).__module__.lower()]\n'
            'for _name in [n for n in sys.modules if n == "demiflow" or n.startswith("demiflow.")]: del sys.modules[_name]\n'
            f'sys.path[:0] = [{str(WORKTREE)!r}, {str(WORKTREE / "tests")!r}]\n'
            'import demiflow\n'
            f'assert demiflow.__file__.startswith({str(WORKTREE) + "/"!r}), demiflow.__file__\n') + FLOW
    process = launch_sandbox([sys.executable, '-B', '-c', code, str(work)], spec=spec, env=env, cwd=str(work))
    out, err = process.communicate(timeout=175)
    assert process.returncode == 0, err.decode()[-4000:]
    assert json.loads(out.decode().splitlines()[-1]) == {'confined': True, 'rows': [{'v': 'A'}, {'v': 'B'}]}


@pytest.mark.skipif(landlock_abi1.abi() < 1, reason='Landlock is unavailable')
def test_object_verification_and_model_inputs_read_where_slash_is_not_readable(tmp_path):
    import hashlib
    raw = b'object bytes'
    sha = hashlib.sha256(raw).hexdigest()
    (tmp_path / 'objects' / sha[:2]).mkdir(parents=True)
    (tmp_path / 'objects' / sha[:2] / sha).write_bytes(raw)
    (tmp_path / 'model').mkdir()
    (tmp_path / 'model' / 'weights.bin').write_bytes(b'weights')
    done = _like_sandbox(tmp_path, READS)
    assert done.returncode == 0, done.stderr[-4000:]
    assert json.loads(done.stdout.splitlines()[-1]) == {'object': 'verified', 'weights': 'weights'}


@pytest.mark.skipif(landlock_abi1.abi() < 1, reason='Landlock is unavailable')
def test_storage_walks_from_root_work_where_slash_is_not_readable(tmp_path):
    done = _like_sandbox(tmp_path, WALKS)
    assert done.returncode == 0, done.stderr[-4000:]
    assert json.loads(done.stdout.splitlines()[-1]) == {'raw': True, 'reader': True, 'removed': True}


@pytest.mark.skipif(landlock_abi1.abi() < 1, reason='Landlock is unavailable')
def test_a_flow_with_a_business_callable_runs_where_slash_is_not_readable(tmp_path):
    project = tmp_path / 'project'
    project.mkdir()
    (project / 'shout.py').write_text('def loud(row):\n    return {"v": row["v"].upper()}\n')
    (tmp_path / 'out').mkdir()
    done = _like_sandbox(tmp_path, FLOW)
    assert done.returncode == 0, done.stderr[-4000:]
    result = json.loads(done.stdout.splitlines()[-1])
    assert result == {'confined': True, 'rows': [{'v': 'A'}, {'v': 'B'}]}
