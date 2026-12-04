from operator_test_callbacks import _slow_map
from relational_consumer_fixtures import execution_memory, funded_graph_memory
from demiflow.lance import LanceWriteSpec
"""Single-machine stage execution: semantics, real worker use, bounded cleanup."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import os
import time
from pathlib import Path

import pytest

from demiflow import data
from demiflow.data.api import DataAPI
from demiflow.execution.executors.local import LocalDatasetExecutor
from tests.test_local_relational import _oracle_join, assert_same_rows
from _worker_event_fixtures import emit, events
from runtime_v3_owned_crash import assert_released, run_capacity
from test_dataset_native import sealed_plan


_OBSERVED = {}


@pytest.fixture(autouse=True)
def actual_runtime_facts(monkeypatch):
    """Observe original worker/peak facts before final observation ownership exits."""
    from demiflow.execution.journal import run_telemetry as driver
    original = driver.record_execution_metadata
    _OBSERVED.clear()
    def record(request, execution):
        key = (str(request.action.context.directory), request.action.action_id)
        _OBSERVED[key] = dict(
            workers_used=[(value['worker_process_id'], value['runner_thread_id'])
                          for value in execution._observed_workers.values()],
            peak_active_workers=execution._peak_active_workers,
            stages=[{'name': node.kernel.kind} for node in execution._graph.nodes] if execution._graph is not None else [])
        return original(request, execution)
    monkeypatch.setattr(driver, 'record_execution_metadata', record)
    yield
    _OBSERVED.clear()


def execution_facts(local):
    return _OBSERVED[(str(local.run_ref.directory), local.stats['action_id'])]


def _assert_workers_returned(session, mode):
    """The action's workers exited and every allocation went back to the pool.

    `local_execution(temp_directory=...)` is not read by the v3 engine, so an
    empty temp directory proves nothing; the run's own allocations do.
    """
    directory = Path(session.run_ref.directory)
    if mode == 'process':
        assert_released(directory)
    else:
        held, released = run_capacity(directory)
        assert not held and released, (held, released)




def test_temp_directory_is_accepted_and_left_untouched(tmp_path):
    """The option is documented as unused: the action runs and nothing appears there."""
    scratch = tmp_path / 'scratch'
    scratch.mkdir()
    with _local_execution(workers=2, worker_mode='thread', temp_directory=str(scratch)):
        assert sorted(row['id'] for row in data.range(8).map(lambda row: row).take_all(max_rows=1_000_000, max_bytes=1024**3)) == list(range(8))
    assert list(scratch.iterdir()) == []
    with _local_execution(workers=2, worker_mode='thread', temp_directory=str(tmp_path / 'absent')):
        assert data.range(3).count().take(1) == [{'count': 3}]
    assert not (tmp_path / 'absent').exists()


@pytest.mark.slow
@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_fused_map_shuffle_reduce_uses_workers_and_preserves_fold_order(mode, tmp_path):
    # Preserve the original local payload windows; fund control independently.
    from demiflow.execution.pipeline.run_context import RunContext
    dataset = (data.range(120).map(_slow_map).filter(lambda r: r['v'] % 2 == 0)
               .reduce_by_key('k', lambda a,r: {'k':r['k'], 'values':(a or {}).get('values',[])+[r['v']],
                                             'pid':os.getpid()}, chunk_bytes=300))
    windows = {'max_row_bytes': 3*65536//4, 'max_batch_bytes': 3*65536//4}
    memory = funded_graph_memory(dataset, 3*65536, windows)
    with RunContext.start(tmp_path / 'run', limits={**windows, 'memory_bytes': memory}), \
            _local_execution(workers=3, worker_mode=mode, partitions=7, batch_rows=12,
                             memory_bytes=memory) as local:
        result = dataset.take_all(max_rows=1_000_000, max_bytes=1024**3)
        assert {r['k']:r['values'] for r in result} == {k:[i for i in range(120) if i%13==k and i%2==0] for k in range(13)}
        workers = execution_facts(local)['workers_used']
        assert len(workers) > 1
        if mode == 'process':
            assert len({pid for pid,_ in workers}) > 1 and all(pid != os.getpid() for pid,_ in workers)
        else:
            assert {pid for pid,_ in workers} == {os.getpid()}
        # Actual admitted worker residency is a different counter from retired
        # task-future prefetch. Assert the true capacity bound, never alias them.
        assert 0 < execution_facts(local)['peak_active_workers'] <= 3
        assert local.stats['engine'] == 'dataflow_v3'
        assert {'MapOp', 'FilterOp', 'reduce'} <= {s['name'] for s in execution_facts(local)['stages']}
    _assert_workers_returned(local, mode)


@pytest.mark.parametrize('how', ['inner','left','semi','anti'])
@pytest.mark.parametrize('mode', ['thread','process'])
def test_join_matches_legacy_canonical_semantics(how, mode, tmp_path):
    from datetime import datetime, timezone
    keys=[None,True,False,1,1.0,'1','中"文',['nested'],{'k':2}]
    left=[{'a':keys[i%len(keys)],'b':i%2,'v':i,'native':datetime(2026,1,1,tzinfo=timezone.utc),'bytes':b'\xff'} for i in range(36)]
    right=[{'x':keys[i%len(keys)],'y':i%2,'v':[i]} for i in range(29)]
    from demiflow.execution.pipeline.run_context import RunContext
    with RunContext.start(tmp_path / 'run', limits={'memory_bytes': execution_memory(2*65536),
            'max_row_bytes': 32768, 'max_batch_bytes': 32768}), \
            _local_execution(workers=2, worker_mode=mode, partitions=5, batch_rows=7,
                              memory_bytes=execution_memory(2*65536)) as local:
        result=data.from_items(left).join(data.from_items(right),on=['a','b'],right_on=['x','y'],how=how,chunk_bytes=150).take_all(max_rows=1_000_000, max_bytes=1024**3)
    assert_same_rows(result, _oracle_join(left,right,['a','b'],['x','y'],how))
    _assert_workers_returned(local, mode)


def test_join_fold_fusion_retains_hidden_key_and_unfuses_after_map():
    def build(api, change=False):
        d=api.from_items([{'k':2,'v':2},{'k':1,'v':1},{'k':2,'v':3}]).join(
            api.from_items([{'k':1,'r':7},{'k':2,'r':9},{'k':2,'r':8}]),on='k')
        if change: d=d.map(lambda r:{**r,'k':3-r['k']})
        return d.reduce_by_key('k',lambda a,r:{'sequence':(a or {}).get('sequence',[])+[(r['v'],r['r'])]})
    for change in [False,True]:
        expected=build(DataAPI(),change).take_all(max_rows=1_000_000, max_bytes=1024**3)
        with _local_execution(workers=2,worker_mode='thread',batch_rows=2,partitions=3) as local:
            result = build(data,change)
            assert result.take_all(max_rows=1_000_000, max_bytes=1024**3)==expected
            graph, _, _ = sealed_plan(result)
            kinds = [node.kernel.kind for node in graph.nodes]
            assert kinds.count('join') == kinds.count('reduce') == 1
            assert kinds.count('MapOp') == int(change)
            assert {'join', 'reduce'} <= {stage['name'] for stage in execution_facts(local)['stages']}
            if change:
                assert kinds.index('join') < kinds.index('MapOp') < kinds.index('reduce')


def test_group_batches_and_initial_state_are_isolated():
    def group(api):
        return api.range(12).map(lambda r:{'k':r['id']%3,'v':r['id']}).group_batches('k',max_rows=2).take_all(max_rows=1_000_000, max_bytes=1024**3)
    expected=group(DataAPI())
    with _local_execution(workers=2,worker_mode='thread',partitions=5,batch_rows=3):
        assert group(data)==expected
        initial={'values':[]}
        def append(acc,row):
            acc['values'].append(row['id']); return acc
        rows=data.range(3).reduce_by_key('id',append,initial=initial).take_all(max_rows=1_000_000, max_bytes=1024**3)
        assert rows == [{'values':[0]},{'values':[1]},{'values':[2]}] and initial=={'values':[]}


def test_narrow_chain_batch_boundaries_and_limit_match_serial():
    def chain(api):
        return (api.range(31).map(lambda r:{'a':r['id']}).flat_map(lambda r:[r,{'a':r['a']+100}])
                .filter(lambda r:r['a']%2==0).map_batches(lambda b:[{'n':len(b),'v':int(b['a'].sum())}],
                    batch_size=5,batch_format='pandas').limit(3).take_all(max_rows=1_000_000, max_bytes=1024**3))
    expected=chain(DataAPI())
    with _local_execution(workers=2,worker_mode='thread',batch_rows=7) as local:
        assert chain(data)==expected
        assert 0 < execution_facts(local)['peak_active_workers'] <= 2


@pytest.mark.parametrize('mode',['thread','process'])
def test_failure_and_early_consumer_close_cleanup_owned_work(tmp_path,mode):
    path = str(tmp_path / 'reads.jsonl')
    def source():
        for n in range(10000):
            emit(path, 'read', n=n)
            yield {'id':n}
    with _local_execution(workers=2,worker_mode=mode,batch_rows=5) as local:
        assert len(data.from_iter(source).map(lambda r:r).take(1))==1
        assert len(events(path)) <= 25
        assert local.stats['status']=='closed_early'
        _assert_workers_returned(local, mode)
    def fail(row):
        if row['id']==9: raise ValueError('worker failure')
        return row
    # Let the genuine failed action leave its RunContext. Swallowing it inside
    # that scope would separately request a false successful run completion.
    with pytest.raises(ValueError,match='worker failure'):
        with _local_execution(workers=2,worker_mode=mode,batch_rows=5) as local:
            try:
                data.range(20).map(fail).reduce_by_key('id',lambda a,r:r).take_all(max_rows=1_000_000, max_bytes=1024**3)
            finally:
                assert local.stats['status']=='failed'
    _assert_workers_returned(local, mode)


def test_lance_fixed_version_narrow_columns_and_normal_writer(tmp_path):
    lance=pytest.importorskip('lance'); import pyarrow as pa
    uri=str(tmp_path/'source.lance');out=str(tmp_path/'output.lance')
    lance.write_dataset(pa.table({'k':[i%3 for i in range(80)],'value':list(range(80)), 'unused':['wide'*100]*80}),uri,
                        max_rows_per_file=11)
    lance.write_dataset(pa.table({'k':[999],'value':[999],'unused':['changed']}),uri,mode='overwrite')
    with _local_execution(workers=2,worker_mode='process',batch_rows=7,partitions=5) as local:
        ds=data.read_lance(uri,version=1,columns=['k','value'])
        result=ds.reduce_by_key('k',lambda a,r:{'k':r['k'],'sum':(a or {}).get('sum',0)+r['value'],
                                              'values':(a or {}).get('values',[])+[r['value']]})
        result.write(LanceWriteSpec(out, mode='overwrite', schema=pa.schema([('k',pa.int64()),('sum',pa.int64()),('values',pa.list_(pa.int64()))])), mode='overwrite').run()
        assert local.stats['status']=='complete'
        assert local.stats['engine']=='dataflow_v3'
        assert any(s['name']=='reduce' for s in execution_facts(local)['stages'])
    assert lance.dataset(out).to_table().to_pylist()==[{'k':k,'sum':sum(range(k,80,3)), 'values':list(range(k,80,3))} for k in range(3)]


def test_hash_prefilter_cannot_replace_exact_keys_or_move_across_udf(tmp_path,monkeypatch):
    from types import SimpleNamespace
    from demiflow.operators import join_spool as kernel
    # The retired bloom hook is gone. Collide every real spool hash prefix,
    # forcing the current key-only index to prove equality after the UDF.
    hashed = []
    def collide(value):
        hashed.append(value)
        return SimpleNamespace(digest=lambda: b'\0' * 32)
    monkeypatch.setattr(kernel, 'hashlib', SimpleNamespace(sha256=collide))
    with _local_execution(workers=2,worker_mode='thread',batch_rows=3,partitions=5) as local:
        left=data.range(50).map(lambda r:{'k':r['id']+100,'value':r['id']})
        right=data.from_items([{'k':103},{'k':117}])
        assert_same_rows(left.join(right,on='k').take_all(max_rows=1_000_000, max_bytes=1024**3), [{'k':103,'value':3},{'k':117,'value':17}])
        assert local.stats['engine']=='dataflow_v3'
        assert any(s['name']=='join' for s in execution_facts(local)['stages'])
    assert len(hashed) == 52  # The real worker used the injected collision path.


def test_context_and_configuration_do_not_silently_change_existing_execution():
    ordinary=data.range(1)
    assert ordinary._executor._local_kernel is None
    with _local_execution(workers=2,worker_mode='thread'):
        d=data.range(10).map(lambda r:r)
        result = d.join(ordinary,on='id')
        assert d._executor is not ordinary._executor
        assert result._source.left.source is d._source and result._source.right.source is ordinary._source
        assert result.take_all(max_rows=1_000_000, max_bytes=1024**3) == [{'id': 0}]
        with pytest.raises(ValueError,match='nested'):
            with _local_execution(): pass
    with pytest.raises(RuntimeError,match='closed'):
        d.take_all(max_rows=1_000_000, max_bytes=1024**3)
    with pytest.raises(ValueError,match='worker_mode'):
        with _local_execution(worker_mode='magic'): pass
    assert data.range(1)._executor._local_kernel is None


def test_supported_shuffled_child_plan_is_lazy_and_keeps_distinct_sources(tmp_path):
    path = str(tmp_path / 'reads.jsonl')
    with _local_execution(workers=2,worker_mode='thread'):
        def source():
            emit(path, 'read')
            yield {'k':1}
        left=data.from_iter(source)
        right=data.from_iter(source).random_shuffle()
        plan = left.join(right,on='k')
        assert events(path) == []
        assert plan.take_all(max_rows=1_000_000, max_bytes=1024**3) == [{'k': 1}]
    assert len(events(path)) == 2  # Equal factories are two distinct declarations.


def test_worker_exception_cannot_publish_partial_lance_output(tmp_path):
    lance=pytest.importorskip('lance'); import pyarrow as pa
    uri=str(tmp_path/'output.lance')
    lance.write_dataset(pa.table({'id':[999]}),uri)
    def fail(row):
        if row['id']==9: raise RuntimeError('do not commit')
        return row
    with pytest.raises(RuntimeError,match='do not commit'):
        with _local_execution(workers=2,worker_mode='process',batch_rows=4):
            data.range(20).map(fail).write(LanceWriteSpec(uri, mode='overwrite', schema=pa.schema([('id',pa.int64())])), mode='overwrite').run()
    assert lance.dataset(uri).version==1
    assert lance.dataset(uri).to_table().to_pylist()==[{'id':999}]
