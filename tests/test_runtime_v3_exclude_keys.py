import pyarrow as pa
import lance
import pytest
from demiflow import data
from demiflow.execution.pipeline.run_context import RunContext


def test_exclude_keys_keeps_left_scan_order_duplicates_and_null(tmp_path):
    rows=[{'k':'b','v':3},{'k':'a','v':2},{'k':'b','v':3},{'k':None,'v':7}]
    uri=str(tmp_path/'source.lance')
    lance.write_dataset(pa.Table.from_pylist(rows),uri,mode='create')
    with RunContext.start(tmp_path/'run') as run, data.local_execution():
        result=data.read_lance(uri,version=1).exclude_keys(data.from_items([{'k':'a'},{'k':None}]),on='k').take_all()
        assert result==[rows[0],rows[2],rows[3]]
        assert run.journal.execution_commits('action-1')[-1]['status']=='acked'


def test_exclude_filters_only_keys_then_hydrates_pinned_fragment_row_ids(tmp_path):
    rows=[{'k':'drop','payload':'x'*200000},{'k':'b','payload':'keep-b'},
          {'k':'gone','payload':'deleted'},{'k':None,'payload':'keep-null'},
          {'k':'a','payload':'keep-a'},{'k':'drop','payload':'y'*200000}]
    uri=str(tmp_path/'many.lance')
    ds=lance.write_dataset(pa.Table.from_pylist(rows),uri,mode='create',max_rows_per_file=2,max_rows_per_group=2)
    ds.delete("k = 'gone'")
    pinned=ds.version
    lance.write_dataset(pa.Table.from_pylist([{'k':'later','payload':'new head'}]),uri,mode='append')
    with RunContext.start(tmp_path/'run',limits={'max_row_bytes':65536,'max_batch_bytes':262144}),data.local_execution():
        output=data.read_lance(uri,version=pinned).exclude_keys(data.from_items([{'k':'drop'}]),on='k').take_all()
    assert output==[rows[1],rows[3],rows[4]]


def test_exclude_empty_left_and_right_keep_public_semantics(tmp_path):
    uri=str(tmp_path/'rows.lance')
    schema=pa.schema([('k',pa.string()),('v',pa.int64())])
    lance.write_dataset(pa.Table.from_pylist([{'k':'b','v':2},{'k':'a','v':1}],schema=schema),uri,mode='create')
    with RunContext.start(tmp_path/'run'),data.local_execution():
        empty=data.from_arrow(pa.Table.from_pylist([],schema=pa.schema([('k',pa.string())])))
        assert data.read_lance(uri,version=1).exclude_keys(empty,on='k').take_all()==[{'k':'b','v':2},{'k':'a','v':1}]
        assert data.read_lance(uri,version=1,filter='v < 0').exclude_keys(data.from_items([{'k':'a'}]),on='k').take_all()==[]


def test_fixed_empty_key_scans_keep_the_declared_type_and_publish_empty(tmp_path):
    schema = pa.schema([('k', pa.int64())])
    paths = [str(tmp_path / side) for side in ('left', 'right')]
    for path in paths:
        lance.write_dataset(pa.Table.from_pylist([], schema=schema), path)
    with RunContext.start(tmp_path / 'run', limits={'memory_bytes': 1 << 30}) as run, data.local_execution(
            workers=1, partitions=1, worker_mode='thread', memory_bytes=1 << 30):
        assert list(data.read_lance(paths[0], version=1).exclude_keys(
            data.read_lance(paths[1], version=1), on='k').iter_rows()) == []
        assert run.journal.execution_commits('action-1')[-1]['status'] == 'acked'


def test_exclude_stream_total_may_exceed_individual_row_bound(tmp_path):
    rows=[{'k':str(i),'payload':'x'*40000} for i in range(3)]
    uri=str(tmp_path/'wide.lance')
    lance.write_dataset(pa.Table.from_pylist(rows),uri,mode='create')
    with RunContext.start(tmp_path/'run',limits={'max_row_bytes':65536,'max_batch_bytes':262144}),data.local_execution():
        assert data.read_lance(uri).exclude_keys(data.from_items([{'k':'absent'}]),on='k').take_all()==rows


def test_public_key_exclusion_uses_native_anti_join_and_bulk_hydrates_survivors(tmp_path, monkeypatch):
    from demiflow.execution.hosts import datafusion
    from demiflow.execution.seal.sealed_plans import load_sealed_plan
    from demiflow.execution.contracts.relational_region import KEY_SQL_SUFFIX
    from demiflow.operators.relational_sql import RelationalSQL

    keys = [None, *range(256), 127]
    source = str(tmp_path / 'fixed.lance')
    lance.write_dataset(pa.table({'k': keys, 'n': range(len(keys))}), source)
    reads, string_joins = [], []
    original_string_join = RelationalSQL.string_join
    def string_join(*args):
        string_joins.append(True)
        return original_string_join(*args)
    monkeypatch.setattr(RelationalSQL, 'string_join', string_join)
    take = lance.LanceDataset._take_rows

    def key_only(*args, **kwargs):
        raise AssertionError('native key exclusion invoked SQL offsets')

    def selected_rows(dataset, ids, *, columns, **kwargs):
        reads.append((len(ids), tuple(columns)))
        return take(dataset, ids, columns=columns, **kwargs)
    monkeypatch.setattr(datafusion, 'query_region_offsets', key_only)
    monkeypatch.setattr(lance.LanceDataset, '_take_rows', selected_rows)
    expected = [{'k': k, 'n': i} for i, k in enumerate(keys) if k not in (2, 20)]
    for grant in (64, 1024):
        reads.clear()
        string_joins.clear()
        with RunContext.start(tmp_path / str(grant), limits={'memory_bytes': grant << 20,
                'max_row_bytes': 65536, 'max_batch_bytes': 2 << 20}) as run, data.local_execution(
                workers=2, partitions=1, worker_mode='thread', memory_bytes=grant << 20):
            result = data.read_lance(source, version=1, batch_size=8192).exclude_keys(
                data.from_items([{'k': None}, {'k': 2}, {'k': 20}, {'k': 20}]), on='k').take_all()
            stages = load_sealed_plan(run.directory, 'action-1', version='v3')['physical'].stages
        assert result == expected
        assert all(not s.stage_id.endswith(KEY_SQL_SUFFIX) for s in stages)
        assert string_joins == []
        assert reads == [(256, ('k', 'n'))]


def test_fixed_native_key_exclusion_admits_wide_reads_only_for_survivors(tmp_path, monkeypatch):
    from demiflow.execution.hosts import datafusion
    from demiflow.execution.seal.sealed_plans import load_sealed_plan
    from demiflow.execution.contracts.relational_region import KEY_BATCH_ARROW_SUFFIX
    from demiflow.operators import relational
    from demiflow.operators.relational_sql import RelationalSQL

    left = str(tmp_path / 'left.lance')
    right = str(tmp_path / 'right.lance')
    raw = [{'k': k, 'position': i} for i, k in enumerate([4, None, 9, -1, 9, 6, 6, 17])]
    lance.write_dataset(pa.Table.from_pylist(raw), left, max_rows_per_file=3, max_rows_per_group=3)
    lance.write_dataset(pa.table({'k': [9, None, -1, 9]}), right)
    expected = [row for row in raw if row['k'] not in (9, -1)]
    membership, read = relational.key_membership, lance.LanceDataset._take_rows
    calls, inputs, constructors = [], [], []
    old_join = RelationalSQL.join
    def original_join(builder, left, right, source):
        constructors.append(source.how)
        return old_join(builder, left, right, source)
    monkeypatch.setattr(RelationalSQL, 'join', original_join)

    def query(*args, **kwargs):
        raise AssertionError('native typed key selection invoked SQL offsets')

    def contains(*args, **kwargs):
        calls.append('membership')
        return membership(*args, **kwargs)

    def hydrate(ds, ids, columns, **kwargs):
        inputs.extend(ids)
        return read(ds, ids, columns=columns, **kwargs)

    monkeypatch.setattr(datafusion, 'query_region_offsets', query)
    monkeypatch.setattr(relational, 'key_membership', contains)
    monkeypatch.setattr(lance.LanceDataset, '_take_rows', hydrate)
    for memory in (64, 1024):
        calls.clear()
        inputs.clear()
        constructors.clear()
        with RunContext.start(tmp_path / str(memory), limits={'memory_bytes': memory<<20,
                'max_row_bytes': 65536, 'max_batch_bytes': 2<<20}) as run, data.local_execution(
                workers=2, partitions=1, worker_mode='thread', memory_bytes=memory<<20):
            ds = data.read_lance(left, version=1).exclude_keys(data.read_lance(right,version=1), on='k')
            assert list(ds.iter_rows()) == expected
            physical = load_sealed_plan(run.directory,'action-1',version='v3')['physical']
        assert len(physical.stages) == 1 and physical.stages[0].stage_id.endswith(KEY_BATCH_ARROW_SUFFIX)
        assert calls and set(calls) == {'membership'}
        assert not constructors
        assert len(set(inputs)) == len(inputs) == len(expected)


def test_fixed_key_scan_resumes_a_real_partial_source_cut(tmp_path, monkeypatch):
    import pytest
    from demiflow.execution.action_driver.dataflow import DataflowExecution

    left, right = str(tmp_path/'left.lance'), str(tmp_path/'right.lance')
    lance.write_dataset(pa.table({'k': list(range(240))}), left, max_rows_per_file=100, max_rows_per_group=100)
    lance.write_dataset(pa.table({'k': list(range(240))}), right)
    def rows():
        return list(data.read_lance(left,version=1).exclude_keys(data.read_lance(right,version=1),on='k').iter_rows())

    class Interrupted(RuntimeError):
        pass

    original = DataflowExecution.pump
    def after_real_cut(engine, **kwargs):
        result = original(engine, **kwargs)
        image = engine._restore_image
        if image is not None and not image.cut.final and any(
                c.next_sequence for contribution in image.contributions for c in contribution.sources):
            raise Interrupted()
        return result
    run_dir = tmp_path/'run'
    with pytest.raises(Interrupted):
        with RunContext.start(run_dir, limits={'memory_bytes': 1024<<20, 'max_row_bytes':65536,
                'max_batch_bytes':2<<20,'checkpoint_rows':39}) as run, data.local_execution(
                workers=2,partitions=1,worker_mode='thread', memory_bytes=1024<<20):
            ref = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(DataflowExecution,'pump',after_real_cut)
                rows()
    with RunContext.resume(ref) as run, data.local_execution(
            workers=2,partitions=1,worker_mode='thread',memory_bytes=1024<<20):
        assert rows() == []
        assert run.attempt == 2


def test_ineligible_exclusion_keeps_ordinary_finite_input_fallback(tmp_path, monkeypatch):
    from demiflow.execution.kernels import join_spool
    from demiflow.operators.key_exclusion import BatchKeySelection
    left = str(tmp_path/'left.lance')
    lance.write_dataset(pa.table({'k': [1,2,2,None], 'body': ['a','b','c','d']}), left)
    seen = []
    original = join_spool.join_pairs
    def fallback(*args, **kwargs):
        seen.append(kwargs['how'])
        return original(*args, **kwargs)
    def unexpected(*args, **kwargs):
        raise AssertionError('a non-pinned right source must use the regular ports')
    monkeypatch.setattr(BatchKeySelection, 'append', unexpected)
    monkeypatch.setattr(join_spool, 'join_pairs', fallback)
    with RunContext.start(tmp_path/'run', limits={'memory_bytes':64<<20, 'max_row_bytes':65536,
            'max_batch_bytes':2<<20}), data.local_execution(workers=2,partitions=1,
            worker_mode='thread',memory_bytes=64<<20):
        right = data.from_items([{'k':1}, {'k':None}])
        assert list(data.read_lance(left,version=1).exclude_keys(right,on='k').iter_rows()) == [
            {'k':2,'body':'b'}, {'k':2,'body':'c'}, {'k':None,'body':'d'}]
    assert seen == ['anti']


def test_fixed_sources_with_string_keys_use_native_spool_exclusion(tmp_path, monkeypatch):
    from demiflow.execution.contracts.relational_region import KEY_BATCH_ARROW_SUFFIX
    from demiflow.execution.hosts import datafusion
    from demiflow.execution.seal.sealed_plans import load_sealed_plan
    from demiflow.operators.key_exclusion import BatchKeySelection

    left, right = [str(tmp_path / side) for side in ('left', 'right')]
    rows = [{'k': 'keep', 'n': 1}, {'k': 'drop', 'n': 2}, {'k': 'keep', 'n': 3}, {'k': None, 'n': 4}]
    lance.write_dataset(pa.Table.from_pylist(rows), left)
    lance.write_dataset(pa.table({'k': ['drop', 'drop', None]}), right)

    def unexpected(*args, **kwargs):
        raise AssertionError('string keys require ordinary native spool exclusion')

    monkeypatch.setattr(datafusion, 'query_region_offsets', unexpected)
    monkeypatch.setattr(BatchKeySelection, 'append', unexpected)
    with RunContext.start(tmp_path / 'run', limits={'memory_bytes': 1024 << 20}) as context, data.local_execution(
            workers=1, partitions=1, worker_mode='thread', memory_bytes=1024 << 20):
        dataset = data.read_lance(left, version=1).exclude_keys(data.read_lance(right, version=1), on='k')
        assert list(dataset.iter_rows()) == [rows[0], rows[2], rows[3]]
        physical = load_sealed_plan(context.directory, 'action-1', version='v3')['physical']
        assert all(not stage.stage_id.endswith(KEY_BATCH_ARROW_SUFFIX) for stage in physical.stages)


def test_unfinished_sql_key_plan_refuses_to_start_worker(tmp_path, monkeypatch):
    from dataclasses import replace
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.contracts.relational_region import KEY_BATCH_ARROW_SUFFIX, KEY_BATCH_SQL_SUFFIX
    from demiflow.planning import dataflow_relational_regions

    left, right = [str(tmp_path / side) for side in ('left', 'right')]
    for path in (left, right):
        lance.write_dataset(pa.table({'k': [1, 2]}), path)

    def run():
        return list(data.read_lance(left, version=1).exclude_keys(data.read_lance(right, version=1), on='k').iter_rows())

    place = dataflow_relational_regions.place_key_exclusion

    def legacy_marker(*args, **kwargs):
        stage, = place(*args, **kwargs)
        assert stage.stage_id.endswith(KEY_BATCH_ARROW_SUFFIX)
        marker = stage.stage_id.removesuffix(KEY_BATCH_ARROW_SUFFIX) + KEY_BATCH_SQL_SUFFIX
        return (replace(stage, stage_id=marker, partitions=(marker + '-p0',)),)

    def no_launch(*args, **kwargs):
        pytest.fail('retired SQL key plan reached worker launch')

    monkeypatch.setattr(DataflowExecution, '_launch_phase', no_launch)
    options = dict(workers=1, partitions=1, worker_mode='thread', memory_bytes=1024 << 20)
    with pytest.raises(DataflowError, match='Start a new run') as failure, \
            RunContext.start(tmp_path / 'run', limits={'memory_bytes': 1024 << 20}) as context, \
            data.local_execution(**options):
        ref = context.ref
        with monkeypatch.context() as patch:
            patch.setattr(dataflow_relational_regions, 'place_key_exclusion', legacy_marker)
            run()
    assert failure.value.code == 'INCOMPATIBLE_HISTORY'
    with pytest.raises(DataflowError) as failure, RunContext.resume(ref), data.local_execution(**options):
        run()
    assert failure.value.code in {'INCOMPATIBLE_HISTORY', 'RECOVERY_REQUIRED'}
