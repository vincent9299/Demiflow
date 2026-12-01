"""Grouping keeps original trusted download dependencies through its row output."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import hashlib

import pytest

from demiflow import data
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.storage.gc import _Trace
from demiflow.objects import ObjectRef
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from test_raw_fetch import BODY, origin_server, policy


@pytest.mark.parametrize('worker_mode', ['thread', 'process'])
def test_grouped_download_remains_readable_in_confirmed_output(tmp_path, worker_mode):
    with origin_server() as (url, calls), RunContext.start(tmp_path / 'run', limits={
            'max_row_bytes': 8192, 'max_batch_bytes': 65536}) as run:
        with _local_execution(workers=4, partitions=1, worker_mode=worker_mode):
            result = (data.from_items([{'key': 'a', 'request': url + '/file'}])
                .map_fetch(policy=policy(), concurrency=1)
                .group_batches('key', max_rows=2, flush_interval=1,
                               chunk_bytes=8192, buffer_bytes=16384)
                .take_all(max_rows=1, max_bytes=65536))
        assert len(result) == 1 and len(result[0]['items']) == 1
        ref = ObjectRef(**result[0]['items'][0]['result']['raw_ref'])
        assert ref.read(max_bytes=len(BODY)) == BODY
        runtime, bounds = resolve_runtime_policy({}, run.limits, provider='local')
        assert (runtime.store_id, hashlib.sha256(BODY).hexdigest()) in _Trace(run.journal, bounds).walk()
        assert calls == {'/file': 1}
        assert run.journal.budget_consumed('requests') == 1


def test_pending_group_materials_follow_original_checkpoint_and_cold_restore(tmp_path, monkeypatch):
    from demiflow.execution.checkpoint import commit
    from _runtime_v3_buffer_recovery import images_at, assert_prefix_unchanged
    holders, fired = [], []

    def interrupt(name, commit_id):
        if name != 'after_acked' or fired:
            return
        fact = holders[0].journal.execution_commit(commit_id)
        if fact['action_id'] != 'action-2' or 'dataflow-cut-v3' not in fact['prepared']['state']:
            return
        cut, images = images_at(holders[0], fact, 'StreamGroupBatchesOp')
        pending = [image for image in images if image['groups']]
        if not cut['cut']['final'] and pending:
            assert all(set(image['group_materials']) == set(image['groups']) for image in pending)
            assert any(refs for image in pending for members in image['group_materials'].values() for refs in members)
            fired.append(fact)
            raise RuntimeError('original grouped checkpoint interrupted')

    with origin_server() as (url, calls):
        def action():
            downloaded = data.from_items([{'key': 'a', 'id': n, 'request': url + '/file'} for n in range(3)]).map_fetch(
                policy=policy(), concurrency=1).materialize()
            return downloaded.group_batches('key', max_rows=8, flush_interval=30,
                chunk_bytes=32768, buffer_bytes=65536).take_all(max_rows=3, max_bytes=65536)

        with monkeypatch.context() as patch:
            patch.setattr(commit, 'fault_point', interrupt)
            with pytest.raises(RuntimeError, match='original grouped checkpoint interrupted'):
                with RunContext.start(tmp_path / 'run', limits={'checkpoint_rows': 1,
                        'checkpoint_interval_ms': 60000, 'max_row_bytes': 32768, 'max_batch_bytes': 65536}) as run, _local_execution(
                            workers=4, partitions=1, worker_mode='thread'):
                    holders.append(run)
                    original_ref = run.ref
                    action()
        assert fired
        before = holders[0].journal.execution_commits('action-2')
        assert calls == {'/file': 3}
        with RunContext.resume(original_ref) as resumed, _local_execution(workers=4, partitions=1, worker_mode='thread'):
            groups = action()
            assert_prefix_unchanged(before, resumed.journal.execution_commits('action-2'))
            rows = [row for group in groups for row in group['items']]
            assert [row['id'] for row in rows] == [0, 1, 2]
            for row in rows:
                assert ObjectRef(**row['result']['raw_ref']).read(max_bytes=len(BODY)) == BODY
            assert calls == {'/file': 3}


@pytest.mark.parametrize('corruption', ['missing', 'membership', 'forged'])
def test_pending_group_restore_requires_original_typed_material_membership(corruption):
    from demiflow.execution.contracts import state_codec
    from demiflow.execution.contracts.dataflow import ArtifactRef, clone_record
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.kernels.operator import OperatorKernel, IMAGE_MEDIA_TYPE
    from test_runtime_v3_k import services, spec, InputPort, rec
    svc = services()
    policy = spec('StreamGroupBatchesOp', {'on': ['key'], 'max_batch': 4,
        'output': 'items', 'flush_interval': 30, 'chunk_bytes': 8192,
        'buffer_bytes': 16384, 'max_groups': 2},
        inputs=[InputPort('main', 'incremental')], state='auto_json')
    first = OperatorKernel(policy, services=svc, partition_id='p0')
    first.start()
    material = ArtifactRef(digest='a'*64, key='a'*64, size_bytes=5,
                           store_id='local', media_type='application/octet-stream')
    try:
        assert list(first.push('main', clone_record(rec({'key': 'a', 'value': 'opaque address'}),
            material_refs=(material,)))) == []
        snapshot = state_codec.loads(first.snapshot(), max_bytes=svc.bounds.max_state_bytes)
    finally:
        first.close()
    key = next(iter(snapshot['groups']))
    if corruption == 'missing':
        snapshot.pop('group_materials')
    elif corruption == 'membership':
        snapshot['group_materials'][key] = []
    else:
        snapshot['group_materials'][key] = [({'uri': 'user supplied address'},)]
    raw = state_codec.dumps(snapshot, max_bytes=svc.bounds.max_state_bytes)
    ref = svc.store.put([raw], max_bytes=len(raw), media_type=IMAGE_MEDIA_TYPE)
    second = OperatorKernel(policy, services=svc, partition_id='p0')
    try:
        second.restore(ref)
        with pytest.raises(DataflowError):
            second.start()
    finally:
        second.close()
