"""GC quarantine, file output publication and runtime bundle installation where links and renames into another
directory are refused (Landlock before ABI 2, as in the development sandbox on Linux 5.15)."""
import errno
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import zipfile

import pytest

import landlock_abi1
from test_runtime_v3_artifact_accounting import consumed, store_fixture
from test_runtime_v3_artifact_recovery import _open
from test_runtime_v3_file_recovery import CHILD as FILE_CHILD
from test_runtime_v3_published_gc import collect, put
from test_runtime_v3_real_seams import PreparationOnly

WORKTREE = Path(__file__).resolve().parents[1]
ENV = dict(os.environ, PYTHONPATH=str(WORKTREE) + ':' + str(WORKTREE / 'tests'), PYTHONDONTWRITEBYTECODE='1')
landlock = pytest.mark.skipif(landlock_abi1.abi() < 1, reason='Landlock is unavailable')


def _refuse_reparenting(monkeypatch, name, refused):
    real = getattr(os, name)

    def call(source, target, *args, **kwargs):
        if Path(source).parent != Path(target).parent:
            refused.append((Path(source).name, Path(target).parent.name))
            raise OSError(errno.EXDEV, 'Invalid cross-device link', str(source))
        return real(source, target, *args, **kwargs)

    monkeypatch.setattr(os, name, call)


def _inside_landlock(code, *args, timeout=90):
    return subprocess.run([sys.executable, '-B', '-m', 'landlock_abi1', code, *map(str, args)],
                          cwd=WORKTREE, env=ENV, capture_output=True, text=True, timeout=timeout)


def test_gc_quarantines_beside_the_object_when_the_move_into_gc_is_refused(tmp_path, monkeypatch):
    refused = []
    with store_fixture(tmp_path) as (run, store, port):
        ref = put(store, b'garbage that may not move into gc/')
        before = consumed(run)
        _refuse_reparenting(monkeypatch, 'rename', refused)
        result = collect(store, port)
        monkeypatch.undo()
        objects = store.root / store.store_id / 'objects'
        assert refused == [(ref.digest, 'gc')]
        assert result == {'removed': 1, 'bytes': before, 'blocked': None}
        assert consumed(run) == 0 and not store.inspect(ref)
        assert not [path.name for path in objects.iterdir() if path.name == ref.digest or path.name.startswith('.gc-')]
        assert not run.journal.pending_dataflow_gc()


GC_CHILD = r"""
import os, sys
from pathlib import Path
from test_runtime_v3_artifact_recovery import _open, _store
from test_runtime_v3_published_gc import put
from demiflow.execution.storage import gc as dataflow_gc
root, point = Path(sys.argv[1]), sys.argv[2]
with _open(root) as run:
    store, port, bounds = _store(run, ceiling=1024 * 1024)
    put(store, b'crash-published-garbage')
    store.close()
    def fault(actual):
        if actual == point:
            os._exit(79)
    dataflow_gc._fault = fault
    dataflow_gc.collect_published_orphans(port._action, bounds=bounds)
    raise AssertionError('real GC fault window not reached')
"""


@landlock
@pytest.mark.parametrize('fault', ['after_rename', 'after_quarantine', 'after_unlink'])
def test_gc_crash_inside_landlock_recovers_the_sibling_quarantine_and_refunds_once(tmp_path, fault):
    from demiflow.execution.storage.gc import recover_published_gc
    directory = tmp_path / 'run'
    child = _inside_landlock(GC_CHILD, directory, fault)
    assert child.returncode == 79, child.stdout + child.stderr
    left = [path.name for path in directory.glob('.dataflow-store/*/objects/*')]
    if fault in ('after_rename', 'after_quarantine'):
        assert len(left) == 1 and left[0].startswith('.gc-'), left
    assert not list(directory.glob('.dataflow-store/*/gc/*'))
    with pytest.raises(PreparationOnly):
        with _open(directory) as run:
            assert consumed(run) == 0
            assert not run.journal.pending_dataflow_gc()
            assert recover_published_gc(run.journal, run.fence)['removed'] == 0
            raise PreparationOnly()
    assert not list(directory.glob('.dataflow-store/*/objects/*'))


@pytest.mark.parametrize('existing', [False, True])
def test_file_output_publishes_a_verified_copy_when_links_cannot_reparent(tmp_path, monkeypatch, existing):
    from demiflow import data
    from demiflow.execution.pipeline.run_context import RunContext
    target = tmp_path / 'out' / 'result.json'
    target.parent.mkdir()
    if existing:
        target.write_text('previous publication\n')
    refused = []
    _refuse_reparenting(monkeypatch, 'link', refused)
    _refuse_reparenting(monkeypatch, 'replace', refused)
    with RunContext.start(tmp_path / 'run') as run, data.local_execution():
        data.from_items([{'id': 1}, {'id': 2}]).write_json(str(target))
    monkeypatch.undo()
    assert refused
    assert [json.loads(line) for line in target.read_text().splitlines()] == [{'id': 1}, {'id': 2}]
    assert target.stat().st_nlink == 1
    # The journal's object namespace and the publication lock live beside the target by design.
    assert [path.name for path in target.parent.iterdir() if not path.name.startswith('.demiflow-')] == ['result.json']
    commits = run.journal.execution_commits('action-1')
    assert len(commits) == 1 and commits[0]['status'] == 'acked'


@landlock
@pytest.mark.parametrize('boundary', ['after_prepared', 'after_sink_commit_before_receipt', 'after_checkpoint_committed'])
def test_file_output_crash_and_resume_inside_landlock_does_not_republish(tmp_path, boundary):
    target = tmp_path / 'result.json'
    target.write_text('original protected destination\n')
    first = _inside_landlock(FILE_CHILD, tmp_path, boundary, 'crash', 'json')
    assert first.returncode == 79, first.stderr
    published = boundary != 'after_prepared'
    inode = target.stat().st_ino if published else None
    second = _inside_landlock(FILE_CHILD, tmp_path, boundary, 'resume', 'json')
    assert second.returncode == 0, second.stderr
    result = json.loads((tmp_path / 'resume.json').read_text())
    assert result['attempt'] == 2 and result['budgets']['output_rows'] == 3
    assert len(result['commits']) == 1 and result['commits'][0]['status'] == 'acked'
    if inode is not None:
        assert target.stat().st_ino == inode
    assert target.stat().st_nlink == 1
    assert [json.loads(line) for line in target.read_text().splitlines()] == [
        {'id': 2, 'v': 'b'}, {'id': 1, 'v': 'a'}, {'id': 1, 'v': 'a'}]
    assert not [path.name for path in tmp_path.iterdir() if path.name.endswith('.copy')]


def test_capacity_history_copies_released_records_when_links_cannot_reparent(tmp_path, monkeypatch):
    from test_runtime_v3_capacity_history import EFFECTIVE, SPEC, _assert_original_bytes, _seed
    root = tmp_path / 'pool'
    pool, originals = _seed(root, released=4, active=2)
    refused = []
    _refuse_reparenting(monkeypatch, 'link', refused)
    view = pool.reserve('new', SPEC, EFFECTIVE, 9999999999999)
    monkeypatch.undo()
    assert view['state'] == 'RESERVED' and len(refused) == 4
    assert sorted(path.name for path in (root / 'allocations').glob('*.json')) == [
        'active-0.json', 'active-1.json', 'new.json']
    _assert_original_bytes(root, originals)
    assert not list((root / 'released').glob('*/.*'))


def _bundle():
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, 'w') as archive:
        archive.writestr('manifest.json', '{}')
        archive.writestr('modules/one', 'print(1)')
    return buffer.getvalue()


def test_runtime_bundle_is_extracted_beside_its_final_name(tmp_path, monkeypatch):
    from demiflow.execution.seal.runtime_bundle import fetch_runtime_bundle
    refused, payload = [], _bundle()
    cache = tmp_path / 'cache'
    with store_fixture(tmp_path) as (run, store, port):
        ref = store.put(iter([payload]), max_bytes=len(payload), media_type='application/zip')
        _refuse_reparenting(monkeypatch, 'replace', refused)
        installed = fetch_runtime_bundle(ref, cache=cache, store=store, bounds=port._bounds)
        again = fetch_runtime_bundle(ref, cache=cache, store=store, bounds=port._bounds)
        monkeypatch.undo()
    assert refused == []
    assert installed == again == cache / ref.digest
    assert (installed / 'modules' / 'one').read_text() == 'print(1)'
    assert [path.name for path in cache.iterdir()] == [ref.digest]


BUNDLE_CHILD = r"""
import io, json, sys, zipfile
from pathlib import Path
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_reparent_sites import _bundle
from demiflow.execution.seal.runtime_bundle import fetch_runtime_bundle
work = Path(sys.argv[1])
payload = _bundle()
with store_fixture(work) as (run, store, port):
    ref = store.put(iter([payload]), max_bytes=len(payload), media_type='application/zip')
    installed = fetch_runtime_bundle(ref, cache=work / 'cache', store=store, bounds=port._bounds)
    print(json.dumps({'installed': installed.name, 'digest': ref.digest,
                      'cache': sorted(path.name for path in (work / 'cache').iterdir()),
                      'module': (installed / 'modules' / 'one').read_text()}))
"""


@landlock
def test_runtime_bundle_installs_inside_landlock(tmp_path):
    done = _inside_landlock(BUNDLE_CHILD, tmp_path)
    assert done.returncode == 0, done.stderr
    result = json.loads(done.stdout.splitlines()[-1])
    assert result['installed'] == result['digest'] and result['cache'] == [result['digest']]
    assert result['module'] == 'print(1)'
