"""Typed matching through public Dataset actions and real source batches."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import pytest
import pyarrow as pa
import pyarrow.csv as pacsv

from demiflow import data
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.contracts.relational_region import TYPED_JOIN_SUFFIX
from demiflow.operators import typed_join
from demiflow.execution.seal.sealed_plans import load_execution_plan
from demiflow.execution.contracts.dataflow_errors import DataflowError


def csv_table(path, columns, rows):
    import csv
    with path.open('w', newline='') as stream:
        writer = csv.writer(stream)
        writer.writerow(columns)
        writer.writerows(rows)
    return data.read_csv(str(path), read_options=pacsv.ReadOptions(block_size=128),
        convert_options=pacsv.ConvertOptions(column_types={k: pa.string() for k in columns}))


@pytest.mark.parametrize('how', ['inner', 'left', 'semi', 'anti'])
@pytest.mark.parametrize('mixed', [False, True])
def test_string_join_uses_raw_columns_after_structural_chain(tmp_path, monkeypatch, how, mixed):
    import lance
    def build():
        left = csv_table(tmp_path/'left.csv', ['k','body','drop'],
                         [('x','first','z'), ('','empty','z'), ('x','second','z'), ('absent','tail','z'), ('x','limited','z')])
        left = left.drop_columns('drop').rename_columns({'k':'key'}).select_columns(['key','body']).limit(4)
        if mixed:
            lance.write_dataset(pa.table({'j':['x','x',''], 'r':['a','b','blank']}), str(tmp_path/'right'))
            right = data.read_lance(str(tmp_path/'right'), version=1)
        else:
            right = csv_table(tmp_path/'right.csv', ['j','r'], [('x','a'), ('x','b'), ('','blank')])
        return left.join(right, on="key", right_on="j", how=how)
    from demiflow.execution.sources import arrow_payload
    monkeypatch.setattr(arrow_payload, 'fallback_row', lambda *a, **k: pytest.fail('qualified typed source lost original batch'))
    selections = []
    original = typed_join.typed_join_positions
    def select(left, right, **kwargs):
        assert len(left) == len(right) == 1
        assert left[0].to_pylist() == ['x', '', 'x', 'absent']
        selections.append(kwargs['how'])
        return original(left, right, **kwargs)
    monkeypatch.setattr(typed_join, 'typed_join_positions', select)
    with RunContext.start(tmp_path/'run', limits={'memory_bytes': 1<<30, 'max_row_bytes':8192,
                                                 'max_batch_bytes':65536}) as run, _local_execution(
            workers=1, partitions=1, worker_mode='thread', memory_bytes=1<<30):
        rows = build().take_all(max_rows=1_000_000, max_bytes=1024**3)
        plan = load_execution_plan(run.directory, 'action-1')['physical']
        assert any(stage.stage_id.endswith(TYPED_JOIN_SUFFIX) for stage in plan.stages)
    assert selections == [how]
    expected = []
    for key, body in [('x','first'), ('','empty'), ('x','second'), ('absent','tail')]:
        matches = [r for j,r in [('x','a'), ('x','b'), ('','blank')] if j == key]
        if how in ('inner','left'):
            expected.extend([{'key':key,'body':body,'j':key,'r':r} for r in matches])
            if how == 'left' and not matches:
                expected.append({'key':key,'body':body})
        elif bool(matches) == (how == 'semi'):
            expected.append({'key':key,'body':body})
    assert rows == expected


def test_fixed_typed_lance_join_admits_keys_when_right_payload_exceeds_index(tmp_path, monkeypatch):
    import lance
    for name, keys in [('left', [1,1,2,None,123]), ('right', [2,1,1,3,4,None] + list(range(200,550)))]:
        columns = {'k':pa.array(keys, type=pa.int32()), name:list(range(len(keys)))}
        if name == 'right':
            columns['body'] = ['r' * 2048] * len(keys)
        lance.write_dataset(pa.table(columns), str(tmp_path/name))
    from demiflow.execution.sources import arrow_payload
    monkeypatch.setattr(arrow_payload, 'fallback_row', lambda *a, **k: pytest.fail('qualified typed source lost original batch'))
    selections = []
    original = typed_join.typed_join_positions
    def select(left, right, **kwargs):
        assert len(left) == len(right) == 1
        assert left[0].type == right[0].type == pa.int32()
        result = original(left, right, **kwargs)
        assert result is not None
        pairs, peak = result
        def counted():
            count = 0
            for pair in pairs:
                count += 1
                yield pair
            selections.append(count)
        return counted(), peak
    monkeypatch.setattr(typed_join, 'typed_join_positions', select)
    with RunContext.start(tmp_path/'run', limits={'memory_bytes':1<<30,'max_row_bytes':8192,'max_batch_bytes':65536}), \
            _local_execution(workers=1, partitions=1, worker_mode='thread', memory_bytes=1<<30):
        rows = data.read_lance(str(tmp_path/'left'), version=1).join(
            data.read_lance(str(tmp_path/'right'), version=1), on='k', how='left'
        ).take_all(max_rows=7, max_bytes=65536)
    assert selections == [7]
    assert sorted((r['left'],r.get('right',-1)) for r in rows) == [(0,1),(0,2),(1,1),(1,2),(2,0),(3,-1),(4,-1)]


def test_typed_projection_preserves_schema_and_field_metadata_at_both_public_terminals(tmp_path):
    import lance
    schema = pa.schema([pa.field('k', pa.int32(), nullable=False, metadata={b'unit':b'key'}),
                        pa.field('v', pa.int16(), metadata={b'unit':b'metric'})],
                       metadata={b'contract':b'logical-table-metadata'})
    lance.write_dataset(pa.table({'k':[1,2], 'v':[11,22]}, schema=schema), str(tmp_path/'left'))
    lance.write_dataset(pa.table({'key':pa.array([1], type=pa.int32())}), str(tmp_path/'right'))
    expected_schema = pa.schema([schema.field('k'), schema.field('v').with_name('value')],
                                metadata=schema.metadata)
    with RunContext.start(tmp_path/'run', limits={'memory_bytes':1<<30, 'max_batch_bytes':65536,
                                                 'max_row_bytes':8192}), _local_execution(
            workers=1, partitions=1, memory_bytes=1<<30, worker_mode='thread'):
        left = data.read_lance(str(tmp_path/'left'), version=1).select_columns(['k','v']).rename_columns({'v':'value'})
        result = left.join(data.read_lance(str(tmp_path/'right'), version=1), on='k', right_on='key', how='semi')
        taken = result.take(5, format='pyarrow')
        from demiflow.lance import LanceWriteSpec
        result.write(LanceWriteSpec(str(tmp_path/'target'), mode='create'), mode='create').run()
    written = lance.dataset(str(tmp_path/'target')).to_table()
    for table in (taken, written):
        assert table.to_pylist() == [{'k':1, 'value':11}]
        assert table.schema.equals(expected_schema, check_metadata=True)


@pytest.mark.parametrize('reason', ['udf', 'native_grant'])
def test_typed_join_ineligible_conditions_keep_the_original_input(tmp_path, monkeypatch, reason):
    def no_typed_match(*args, **kwargs):
        pytest.fail('ineligible join requested a typed match')
    monkeypatch.setattr(typed_join, 'typed_join_positions', no_typed_match)
    grant = 32 << 20 if reason == 'native_grant' else 1 << 30
    with RunContext.start(tmp_path/'run', limits={'memory_bytes':grant, 'max_row_bytes':8192,
                                                 'max_batch_bytes':65536}), _local_execution(
            workers=1, partitions=1, worker_mode='thread', memory_bytes=grant):
        left = csv_table(tmp_path/'left.csv', ['k','v'], [('a','1'),('b','2'),('a','3')])
        right = csv_table(tmp_path/'right.csv', ['k','r'], [('a','4')])
        if reason == 'udf':
            left = left.map(lambda row: row)
        rows = left.join(right, on='k').take_all(max_rows=1_000_000, max_bytes=1024**3)
    assert sorted(rows, key=lambda row:row['v']) == [{'k':'a','v':'1','r':'4'}, {'k':'a','v':'3','r':'4'}]


def test_typed_join_completed_resume_does_not_scan_or_match(tmp_path, monkeypatch):
    left_path, right_path = tmp_path/'left.csv', tmp_path/'right.csv'
    csv_table(left_path, ['k','v'], [('x','a'), ('x','b'), ('z','c')])
    csv_table(right_path, ['k','r'], [('x','c')])
    def build():
        def read(path, fields):
            return data.read_csv(str(path), read_options=pacsv.ReadOptions(block_size=128),
                convert_options=pacsv.ConvertOptions(column_types={k:pa.string() for k in fields}))
        return read(left_path, ['k','v']).limit(2).join(read(right_path, ['k','r']), on='k')
    class Interrupted(Exception):
        pass
    with pytest.raises(Interrupted):
        with RunContext.start(tmp_path/'run', limits={'memory_bytes':1<<30}) as run, _local_execution(
                workers=1, partitions=1, worker_mode='thread', memory_bytes=1<<30):
            ref = run.ref
            expected = build().take_all(max_rows=1_000_000, max_bytes=1024**3)
            commits = run.journal.execution_commits('action-1')
            raise Interrupted()
    def forbidden(*args, **kwargs):
        pytest.fail('completed result re-executed')
    monkeypatch.setattr(typed_join, 'typed_join_positions', forbidden)
    monkeypatch.setattr(pacsv, 'open_csv', forbidden)
    with RunContext.resume(ref) as run, _local_execution(workers=1, partitions=1, worker_mode='thread', memory_bytes=1<<30):
        assert build().take_all(max_rows=1_000_000, max_bytes=1024**3) == expected
        assert run.journal.execution_commits('action-1') == commits


@pytest.mark.parametrize('illegal_satisfaction', [False, True])
def test_partial_terminal_close_preserves_demand_and_recovery(tmp_path, monkeypatch, illegal_satisfaction):
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.journal.run_journal import RunJournal
    original = DataflowExecution.satisfy_terminal
    def legacy_close(execution):
        original(execution)
        # Reproduce the old command, not forged recovery bytes: closing an
        # unbounded iterator incorrectly satisfied and pruned the whole graph.
        for endpoint in execution._endpoints.values():
            endpoint.send_business({'kind':'satisfy'})
    csv_table(tmp_path/'left.csv', ['k','v'], [('x', str(i)) for i in range(20)])
    csv_table(tmp_path/'right.csv', ['k','r'], [('x', str(i)) for i in range(3)])
    def build():
        options = pacsv.ConvertOptions(column_types={'k':pa.string(),'v':pa.string()})
        left = data.read_csv(str(tmp_path/'left.csv'), read_options=pacsv.ReadOptions(block_size=128),
                             convert_options=options).limit(17)
        right = data.read_csv(str(tmp_path/'right.csv'), read_options=pacsv.ReadOptions(block_size=128),
                              convert_options=pacsv.ConvertOptions(column_types={'k':pa.string(),'r':pa.string()}))
        return left.join(right, on='k')
    class Interrupted(Exception):
        pass
    failure = (pytest.raises(DataflowError, match='Terminal input closed without satisfying its declared demand')
               if illegal_satisfaction else pytest.raises(Interrupted))
    with monkeypatch.context() as patch:
        if illegal_satisfaction:
            patch.setattr(DataflowExecution, 'satisfy_terminal', legacy_close)
        with failure:
            with RunContext.start(tmp_path/'run', limits={'memory_bytes':1<<30}) as run, _local_execution(
                    workers=1, partitions=1, worker_mode='thread', memory_bytes=1<<30):
                ref = run.ref
                stream = build().iter_rows()
                next(stream)
                # Keep every already confirmed prefix unchanged. The injected
                # old command must now fail at its original event admission,
                # before a whole-work completion can erase the stopped-input
                # evidence and turn this 51-row result into a final prefix.
                commits = [fact for fact in run.journal.execution_commits('action-1') if fact['status'] == 'acked']
                stream.close()
                manifest = run.journal.execution_commits('action-1')[-1]['prepared']['sinks']['iter_rows']['manifest']
                assert not manifest['final'] and 0 < manifest['total_rows'] < 51
                raise Interrupted()
    if illegal_satisfaction:
        assert [fact for fact in RunJournal(ref.directory).execution_commits('action-1') if fact['status'] == 'acked'] == commits
    else:
        with RunContext.resume(ref), _local_execution(workers=1, partitions=1, worker_mode='thread', memory_bytes=1<<30):
            resumed = list(build().iter_rows())
        assert resumed == [{'k': 'x', 'v': str(left), 'r': str(right)}
                           for left in range(17) for right in range(3)]


def test_csv_shared_batch_cursor_and_projection_keep_authenticated_occurrences(tmp_path):
    from dataclasses import replace
    from demiflow.data.sources import FileSource
    from demiflow.execution.sources.source_readers import FileReader
    from demiflow.execution.storage.arrow_payload import ArrowBatchCache
    from demiflow.execution.contracts.record_codec import is_arrow_record
    from demiflow.execution.storage.record_schema import RecordSchemas
    from test_runtime_v3_s import FakeStore, make_bounds, make_snapshot, first_split, make_services, drain
    path = tmp_path/'rows.csv'
    path.write_text('k,v\na,1\nb,2\nc,3\nd,4\n')
    source = FileSource('csv', (str(path),), {'read_options':pacsv.ReadOptions(block_size=128),
        'convert_options':pacsv.ConvertOptions(column_types={'k':pa.string(),'v':pa.string()})})
    bounds = make_bounds(max_row_bytes=8192, max_batch_bytes=65536)
    store = FakeStore()
    snapshot = make_snapshot(source, store, bounds=bounds)
    from demiflow.execution.contracts.dataflow_codec import _thaw_json
    snapshot = replace(snapshot, immutable_identity={**_thaw_json(snapshot.immutable_identity),'record_carrier_v1':'mapped_arrow'})
    split = first_split(snapshot, source, bounds=bounds)
    services = make_services(store, source, snapshot.source_id, bounds=bounds)
    reader = FileReader(snapshot, services=services)
    reader.open(split, None)
    first = [reader.next_record().record for _ in range(2)]
    assert all(is_arrow_record(r) for r in first)
    cursor = reader.snapshot()
    reader.close()
    restored = FileReader(snapshot, services=services)
    restored.open(split, cursor)
    tail = drain(restored)
    restored.close()
    cache = ArrowBatchCache(store, bounds, assignment=getattr(services, 'assignment', None))
    assert [cache.row(r) for r in tail] == [{'k':'b','v':'2'},{'k':'c','v':'3'},{'k':'d','v':'4'}]
    assert (tail[0].record_id, tail[0].sequence) == (first[-1].record_id, first[-1].sequence)
    schemas = RecordSchemas(services)
    projected = cache.project(tail[0], (1,0), ('value','key'), schemas)
    assert projected.record_id == tail[0].record_id and projected.payload_ref != tail[0].payload_ref
    assert ArrowBatchCache(store, bounds).row(projected) == {'value':'2','key':'b'}
    with pytest.raises(DataflowError, match='schema differs'):
        ArrowBatchCache(store, bounds).row(replace(projected, schema_ref=tail[0].schema_ref))


def test_typed_join_key_workspace_bound_falls_back_on_the_same_finite_inputs(tmp_path, monkeypatch):
    opened = []
    original = pacsv.open_csv
    selections = []
    original_match = typed_join.typed_join_positions

    def opening(*args, **kwargs):
        opened.append(args[0])
        return original(*args, **kwargs)

    def constrained(*args, **kwargs):
        assert kwargs['retained_bytes'] < kwargs['max_resident_bytes']
        kwargs['max_resident_bytes'] = kwargs['retained_bytes']
        result = original_match(*args, **kwargs)
        selections.append(result)
        return result

    monkeypatch.setattr(pacsv, 'open_csv', opening)
    monkeypatch.setattr(typed_join, 'typed_join_positions', constrained)
    with RunContext.start(tmp_path/'run', limits={'memory_bytes':1<<30}), _local_execution(
            workers=1, partitions=1, worker_mode='thread', memory_bytes=1<<30):
        left = csv_table(tmp_path/'left.csv', ['k', 'v'], [('x', 'a'), ('x', 'b'), ('z', 'c')])
        right = csv_table(tmp_path/'right.csv', ['k', 'r'], [('x', '1'), ('x', '2')])
        assert left.join(right, on='k', how='left').take_all(max_rows=1_000_000, max_bytes=1024**3) == [
            {'k': 'x', 'v': 'a', 'r': '1'}, {'k': 'x', 'v': 'a', 'r': '2'},
            {'k': 'x', 'v': 'b', 'r': '1'}, {'k': 'x', 'v': 'b', 'r': '2'},
            {'k': 'z', 'v': 'c'}]
    assert len(opened) == 2
    assert selections == [None]


def test_typed_join_failure_is_not_retried_through_a_second_algorithm(tmp_path, monkeypatch):
    from demiflow.execution.kernels import join_spool
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    calls = []
    def failing(*args, **kwargs):
        calls.append(kwargs['how'])
        raise DataflowError('INTERNAL_PROTOCOL', 'injected typed matching failure')
    monkeypatch.setattr(typed_join, 'typed_join_positions', failing)
    monkeypatch.setattr(join_spool, 'join_pairs', lambda *a, **k: pytest.fail('typed matching failure retried'))
    with pytest.raises(DataflowError, match='injected typed matching failure'):
        with RunContext.start(tmp_path/'run', limits={'memory_bytes':1<<30}) as run, _local_execution(
                workers=1, partitions=1, worker_mode='thread', memory_bytes=1<<30):
            left = csv_table(tmp_path/'left.csv', ['k'], [('x',)])
            right = csv_table(tmp_path/'right.csv', ['k'], [('x',)])
            try:
                left.join(right, on='k').take_all(max_rows=1_000_000, max_bytes=1024**3)
            except DataflowError:
                assert not run.journal.execution_commits('action-1')
                raise
    assert calls == ['inner']


@pytest.mark.parametrize('how', ['inner', 'left', 'semi', 'anti'])
@pytest.mark.parametrize('dtype,left_keys,right_keys,matches', [
    (pa.float64(), [float('nan'), -0.0, 0.0, None],
     [0.0, -float('nan'), -0.0, None], {0: [1], 1: [2], 2: [0]}),
    (pa.list_(pa.int64()), [[None], [], None, [0, None], [0]],
     [[0], None, [None], [0, None], []], {0: [2], 1: [4], 3: [3], 4: [0]}),
    (pa.struct([('b', pa.int64()), ('a', pa.string())]),
     [{'b': None, 'a': 'é'}, None, {'a': None, 'b': None}],
     [None, {'b': None, 'a': None}, {'a': 'é', 'b': None}], {0: [2], 2: [1]}),
])
def test_unproven_typed_keys_keep_complete_canonical_fallback(
        tmp_path, monkeypatch, how, dtype, left_keys, right_keys, matches):
    import lance
    for name, keys in [('left', left_keys), ('right', right_keys)]:
        lance.write_dataset(pa.table({'k': pa.array(keys, type=dtype),
            name: list(range(len(keys)))}), str(tmp_path/name))
    original = typed_join.typed_join_positions
    def select(left, right, **kwargs):
        result = original(left, right, **kwargs)
        assert result is None
        return result
    monkeypatch.setattr(typed_join, 'typed_join_positions', select)
    with RunContext.start(tmp_path/'run', limits={'memory_bytes': 1 << 30,
            'max_row_bytes': 8192, 'max_batch_bytes': 65536}), _local_execution(
            workers=1, partitions=1, worker_mode='thread', memory_bytes=1 << 30):
        rows = data.read_lance(str(tmp_path/'left'), version=1).join(
            data.read_lance(str(tmp_path/'right'), version=1), on='k', how=how
        ).take_all(max_rows=100, max_bytes=65536)
    expected = []
    for index in range(len(left_keys)):
        right = matches.get(index, [])
        if how in ('inner', 'left'):
            expected.extend((index, member) for member in right)
            if how == 'left' and not right:
                expected.append((index, None))
        elif bool(right) == (how == 'semi'):
            expected.append((index, None))
    assert [(row['left'], row.get('right')) for row in rows] == expected
    # Full left business values survive the fallback, including nested nulls,
    # signed zeros and NaNs (whose direct Python equality is not reflexive).
    import json
    assert [json.dumps(row['k'], sort_keys=True) for row in rows] == [
        json.dumps(pa.scalar(left_keys[index], type=dtype).as_py(), sort_keys=True)
        for index, _ in expected]
