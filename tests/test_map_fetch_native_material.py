"""The public destination-free fetch uses ordinary workers and run artifacts."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import hashlib
from pathlib import Path
from urllib.parse import unquote, urlsplit

import pytest

from demiflow import data
from demiflow.collect import FetchPolicy, HttpSource
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.storage.gc import _Trace
from demiflow.execution.storage.scratch import KernelScratch
from demiflow.objects import ObjectRef
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from test_raw_fetch import BODY, origin_server


def digest_download(row):
    output = row['result']
    payload = ObjectRef(**output['raw_ref']).read(max_bytes=128*1024) if output['status'] == 'ok' else None
    return {**row, 'downstream_sha': hashlib.sha256(payload).hexdigest() if payload is not None else None}


@pytest.mark.parametrize('worker_mode', ['thread', 'process'])
def test_map_fetch_downloads_through_the_regular_sdk_and_keeps_the_result(tmp_path, monkeypatch, worker_mode):
    stages = []
    if worker_mode == 'thread':
        promote = KernelScratch.promote

        def observe(scratch, **kwargs):
            inode = scratch.path.stat()
            ref = promote(scratch, **kwargs)
            final = local_path(scratch.store.object_uri(ref)).stat()
            stages.append((scratch.operation, (inode.st_dev, inode.st_ino), (final.st_dev, final.st_ino)))
            return ref

        monkeypatch.setattr(KernelScratch, 'promote', observe)
    with origin_server() as (url, calls), RunContext.start(tmp_path / 'run') as run:
        policy = FetchPolicy(max_object_bytes=128*1024, http=HttpSource(allow_private=True))
        with _local_execution(workers=2, partitions=1, worker_mode=worker_mode):
            dataset = data.from_items([{'request': url + '/file'}]).map_fetch(policy=policy, concurrency=1)
            result = dataset.repartition(2).map(digest_download).take_all(max_rows=4, max_bytes=4*1024**2)
        digest = hashlib.sha256(BODY).hexdigest()
        assert result[0]['downstream_sha'] == digest
        assert result[0]['result']['raw_ref']['sha256'] == digest and len(result) == 1
        assert calls == {'/file': 1}
        assert run.journal.budget_consumed('requests') == 1
        assert run.journal.budget_consumed('raw_wire_bytes') == len(BODY)
        assert run.journal.budget_consumed('raw_disk_bytes') == 0
        assert run.journal.execution_commits('action-1')[-1]['status'] == 'acked'
        assert ObjectRef(**result[0]['result']['raw_ref']).read(max_bytes=len(BODY)) == BODY
        runtime_policy, bounds = resolve_runtime_policy({}, run.limits, provider='local')
        assert (runtime_policy.store_id, digest) in _Trace(run.journal, bounds).walk()
        with run.journal._connection() as db:
            assert db.execute("SELECT name FROM sqlite_master WHERE name='runtime_commit_scopes'").fetchone() is None
            registered = db.execute('SELECT reservation_id FROM runtime_dataflow_settlements WHERE digest=?',
                                    (digest,)).fetchone()
            assert registered is not None
        if worker_mode == 'thread':
            assert len(stages) == 1 and stages[0][1] == stages[0][2]
            assert stages[0][0] == registered[0]
        assert not list((run.directory / '.dataflow-store' / runtime_policy.store_id / 'staging').glob('*'))


def local_path(uri):
    return Path(unquote(urlsplit(uri).path))


@pytest.mark.parametrize(('path', 'constraints', 'maximum', 'reason', 'requests', 'wire_bytes'), [
    ('/file', {'expected_sha256': 'f' * 64}, 128*1024, 'sha256_mismatch', 1, len(BODY)),
    ('/unframed', {}, 8*1024, 'object_too_large', 1, len(BODY)),
    ('/retry', {}, 128*1024, 'remote_transient', 2, 0),
])
def test_failed_bodies_and_real_http_retries_close_the_original_scratch(
        tmp_path, path, constraints, maximum, reason, requests, wire_bytes):
    with origin_server() as (url, calls), RunContext.start(tmp_path / 'run') as run:
        policy = FetchPolicy(max_object_bytes=maximum, max_attempts=2, backoff_initial_s=.001,
                             http=HttpSource(allow_private=True))
        with _local_execution(workers=1, partitions=1, worker_mode='thread'):
            rows = data.from_items([{'request': {'uri': url + path, **constraints}}]).map_fetch(
                policy=policy, concurrency=1).take_all(max_rows=4, max_bytes=4*1024**2)
        assert rows[0]['result']['status'] == 'error'
        assert rows[0]['result']['reason'] == reason and rows[0]['result']['raw_ref'] is None
        assert calls == {path: requests} and run.journal.budget_consumed('requests') == requests
        assert run.journal.budget_consumed('raw_disk_bytes') == 0
        observed = run.journal.budget_consumed('raw_wire_bytes')
        if path == '/unframed':
            assert maximum < observed <= wire_bytes  # One bounded read-ahead window can see the sentinel.
        else:
            assert observed == wire_bytes
        with run.journal._connection() as db:
            assert db.execute('SELECT count(*) FROM runtime_raw_attempts WHERE disk_closed=1').fetchone() == (requests,)


def test_acked_download_reopens_from_publication_without_resending(tmp_path):
    with origin_server() as (url, calls):
        policy = FetchPolicy(max_object_bytes=128*1024, http=HttpSource(allow_private=True))

        def action():
            return data.from_items([{'request': url + '/file'}]).map_fetch(
                policy=policy, concurrency=1).take_all(max_rows=4, max_bytes=4*1024**2)

        class Interrupted(Exception):
            pass

        with pytest.raises(Interrupted):
            with RunContext.start(tmp_path / 'run') as run, _local_execution(worker_mode='thread', partitions=1):
                original = action()
                commits = run.journal.execution_commits('action-1')
                assert commits[-1]['status'] == 'acked'
                ref = run.ref
                raise Interrupted
        with RunContext.resume(ref) as replay, _local_execution(worker_mode='thread', partitions=1):
            assert action() == original
            assert replay.journal.execution_commits('action-1') == commits
            assert calls == {'/file': 1}


def test_map_fetch_has_no_destination_and_rejects_undeclared_request_policy(tmp_path):
    with origin_server() as (url, calls):
        dataset = data.from_items([{'request': url + '/file'}])
        with pytest.raises(TypeError, match='store'):
            dataset.map_fetch(store='first-result')
        policy = FetchPolicy(http=HttpSource(allow_private=True))
        with pytest.raises(DataflowError, match='Unknown run request policy: undeclared'):
            with RunContext.start(tmp_path / 'run'), _local_execution(worker_mode='thread', partitions=1):
                dataset.map_fetch(policy=policy, request_policy='undeclared').take_all(max_rows=1, max_bytes=65536)
        assert calls == {}


def test_unknown_transport_drain_preserves_grant_and_fences_reopened_sdk(tmp_path, monkeypatch):
    import httpx
    from test_runtime_v3_native_rpc_replay import IntentionalInterruption

    original_close = httpx.Response.aclose

    async def lose_close(self):
        await original_close(self)
        if self.request.url.path == '/file':
            raise RuntimeError('No response closure proof observed')

    with origin_server() as (url, calls):
        policy = FetchPolicy(max_object_bytes=128*1024, http=HttpSource(allow_private=True))

        def action():
            return data.from_items([{'request': url + '/file'}]).map_fetch(
                policy=policy, concurrency=1).take_all(max_rows=4, max_bytes=4*1024**2)

        with pytest.raises(IntentionalInterruption):
            with RunContext.start(tmp_path / 'run') as run, _local_execution(worker_mode='thread', partitions=1):
                ref = run.ref
                with monkeypatch.context() as patch:
                    patch.setattr(httpx.Response, 'aclose', lose_close)
                    with pytest.raises(DataflowError, match='no confirmed transport drain'):
                        action()
                with run.journal._connection() as db:
                    assert db.execute('SELECT finalized,disk_closed FROM runtime_raw_attempts').fetchone() == (0, 1)
                reserved_wire = run.journal.budget_consumed('raw_wire_bytes')
                assert reserved_wire > len(BODY) and run.journal.budget_consumed('raw_disk_bytes') == 0
                raise IntentionalInterruption
        with pytest.raises(IntentionalInterruption):
            with RunContext.resume(ref) as replay, _local_execution(worker_mode='thread', partitions=1):
                with pytest.raises((DataflowError, ValueError)):
                    action()
                assert calls == {'/file': 1}
                assert replay.journal.budget_consumed('raw_wire_bytes') == reserved_wire
                raise IntentionalInterruption


def test_unsealed_ordinary_callback_cannot_attach_a_typed_material(tmp_path):
    from demiflow.execution.contracts.dataflow import MaterialOutput
    from test_runtime_v3_native_rpc_replay import interrupted_run

    async def forged(row):
        return MaterialOutput(row)

    with interrupted_run(tmp_path / 'run'), _local_execution(worker_mode='thread', partitions=1):
        rows = data.from_items([{'i': 1}]).map(forged)
        with pytest.raises(DataflowError, match='Ordinary callback cannot attach runtime materials'):
            rows.take_all(max_rows=4, max_bytes=4*1024**2)
