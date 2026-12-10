"""Original native file rows retain their cursor and backing through local saves."""
import json
from collections import Counter
from pathlib import Path

import pytest
import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from test_operator_checkpoint_execution import operator_store_capability
from test_operator_checkpoint_remote import independent_unfused


def file_source(tmp_path, kind, rows):
    path = tmp_path / ('input.' + kind)
    table = pa.Table.from_pylist(rows)
    if kind == 'text':
        path.write_text(''.join(row['text'] + '\n' for row in rows))
        return lambda: data.read_text(str(path), drop_empty_lines=False)
    if kind == 'json':
        path.write_text(''.join(json.dumps(row, ensure_ascii=False) + '\n' for row in rows))
        return lambda: data.read_json(str(path))
    if kind == 'lance':
        import lance
        lance.write_dataset(table, str(path))
        return lambda: data.read_lance(str(path))
    if kind == 'csv':
        pacsv.write_csv(table, path)
        return lambda: data.read_csv(str(path), read_options=pacsv.ReadOptions(block_size=4096))
    pq.write_table(table, path, row_group_size=4)
    return lambda: data.read_parquet(str(path))


def limits():
    return dict(memory_bytes=4 << 30, max_scratch_bytes=2 << 30,
        max_state_bytes=1 << 20, max_control_bytes=64 << 20,
        max_row_bytes=4096, max_batch_bytes=65536, timeout_s=90,
        checkpoint_unconfirmed_rows=2, checkpoint_unconfirmed_bytes=8192)


@pytest.mark.parametrize('default_resources', [False, True])
@pytest.mark.parametrize(('kind', 'mode'), [('csv', 'thread'), ('parquet', 'process'), ('lance', 'thread'), ('json', 'thread')])
def test_native_files_keep_original_rows_and_confirm_independent_source_cursor(
        tmp_path, monkeypatch, operator_store_capability, kind, mode, default_resources):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_unfused)
    def forbidden(*args, **kwargs):
        raise AssertionError('Native file checkpoint requested a common cut')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    expected = [dict(id=i // 2, text='原值-' + str(i // 2)) for i in range(9)]
    source = file_source(tmp_path, kind, expected)
    with RunContext.start(tmp_path / 'run', limits={} if default_resources else limits(),
            execution=ExecutionConfig(workers=3, partitions=1, worker_mode=mode)) as run:
        rows = source().select_columns(['id', 'text']).take_all(max_rows=12, max_bytes=1048576)
        assert Counter((row['id'], row['text']) for row in rows) == Counter(
            (row['id'], row['text']) for row in expected)
        physical = load_execution_plan(run.directory, 'action-1', purpose='confirmed_results')['physical']
        if default_resources:
            assert run.limits['memory_bytes'] == 256 << 20
            assert physical.bounds.max_row_bytes == run.limits['max_row_bytes'] == 16 << 20
            assert all(unit['limits'].get('format_capacity_bytes')
                for unit in physical.operator_checkpoint['units'].values())
        assert physical.operator_checkpoint and physical.sources[0].kind == ('lance' if kind == 'lance' else 'file')
        if kind != 'lance':
            assert physical.sources[0].immutable_identity['format'] == kind
        with run.journal._connection() as db:
            heads = [json.loads(row[0]) for row in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
            head, = [head for head in heads if head['source_cursor'] is not None]
            assert head['source_cursor']['next_sequence'] == len(expected)
            assert head['source_cursor']['end_of_input']
            assert all(head['completion'] is not None for head in heads)
            assert db.execute('SELECT count(*) FROM runtime_commits').fetchone() == (1,)


def test_independent_planner_retries_narrower_readers_without_changing_protocol(
        tmp_path, monkeypatch, operator_store_capability):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    from demiflow.planning import dataflow_place, dataflow_chunks
    from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    compile_whole, attempts = dataflow_place._compile_whole_physical, []
    def refuse_widest(graph, sources, splits, **kwargs):
        assert kwargs['_operator_checkpoints'] is True
        attempts.append(kwargs.get('_source_width'))
        if kwargs.get('_source_width') is None:
            raise DataflowError('RESOURCE_INFEASIBLE', 'Injected original widest-reader refusal')
        return compile_whole(graph, sources, splits, **kwargs)
    def forbidden(*args, **kwargs):
        raise AssertionError('Independent plan used an unproved old chunk transform')
    monkeypatch.setattr(dataflow_place, '_compile_whole_physical', refuse_widest)
    monkeypatch.setattr(dataflow_chunks, '_compile_chunk_candidate', forbidden)
    paths, expected = [], []
    for part, count in enumerate((3, 4)):
        path = tmp_path / ('input' + str(part) + '.json')
        rows = [dict(id=part * 10 + index) for index in range(count)]
        path.write_text(json.dumps(rows))
        paths.append(str(path))
        expected.extend(rows)
    with RunContext.start(tmp_path / 'run', limits=limits(),
            execution=ExecutionConfig(workers=2, partitions=1, worker_mode='thread')) as run:
        result = data.read_json(paths).select_columns(['id']).take_all(max_rows=8, max_bytes=1048576)
        assert sorted(result, key=lambda row: row['id']) == expected
        physical = load_execution_plan(run.directory, 'action-1', purpose='confirmed_results')['physical']
        assert physical.operator_checkpoint and not physical.chunk_policies
        assert len(physical.splits) == 2
        with run.journal._connection() as db:
            assert db.execute("SELECT count(*) FROM runtime_operator_checkpoints "
                "WHERE json_extract(unit,'$.scope_kind')='source' AND head IS NOT NULL").fetchone() == (2,)
    assert attempts[:2] == [None, 1]


def test_multiple_file_cold_recovery_keeps_each_original_cursor(
        tmp_path, monkeypatch, operator_store_capability):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.sources import snapshots
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    paths, expected = [], []
    for part, count in enumerate((13, 17)):
        directory = tmp_path / str(part)
        directory.mkdir()
        rows = [dict(id=i // 2, text='原值-' + str(i // 2)) for i in range(count)]
        file_source(directory, 'json', rows)
        paths.append(str(directory / 'input.json'))
        expected.extend(rows)
    execution = ExecutionConfig(workers=4, partitions=1, worker_mode='thread')
    original, observed = dataflow.DataflowExecution._pump_once, {}
    def interrupt(owner, **kwargs):
        result = original(owner, **kwargs)
        with owner._action.context.journal._connection() as db:
            heads = [json.loads(row[0]) for row in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
        for head in heads:
            cursor = head['source_cursor']
            if cursor is not None and cursor['next_sequence'] and not cursor['end_of_input']:
                observed[cursor['split_id']] = cursor['next_sequence']
        if observed:
            raise RuntimeError('interrupt independent file splits')
        return result
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
    with pytest.raises(RuntimeError, match='independent file splits') as interrupted:
        with RunContext.start(tmp_path / 'run', limits=limits(), execution=execution) as run:
            reference = run.ref
            data.read_json(paths).select_columns(['id', 'text']).take_all(max_rows=40, max_bytes=1048576)
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(10)
    assert run._lease is None, getattr(interrupted.value, '__notes__', ())
    assert observed
    opened, opening = {}, snapshots.open_source_reader
    def observe(snapshot, split, *, cursor, **kwargs):
        if snapshot.kind == 'file':
            opened[split.split_id] = cursor
        return opening(snapshot, split, cursor=cursor, **kwargs)
    monkeypatch.setattr(snapshots, 'open_source_reader', observe)
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', original)
    def forbidden(*args, **kwargs):
        raise AssertionError('Multiple file recovery requested a common cut or recompilation')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    with RunContext.resume(reference, execution=execution):
        rows = data.read_json(paths).select_columns(['id', 'text']).take_all(max_rows=40, max_bytes=1048576)
    assert Counter((row['id'], row['text']) for row in rows) == Counter(
        (row['id'], row['text']) for row in expected)
    assert len(opened) == 2
    for split, sequence in observed.items():
        assert opened[split] is not None and not opened[split].end_of_input
        assert opened[split].next_sequence >= sequence


@pytest.mark.parametrize('default_resources', [False, True])
@pytest.mark.parametrize('kind', ['csv', 'parquet', 'lance', 'json'])
def test_native_file_cold_resume_reuses_confirmed_paid_rows(
        tmp_path, monkeypatch, operator_store_capability, kind, default_resources, execution=None,
        fixed_width=False):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_unfused)
    expected = [dict(id=i, text=i * 3 if fixed_width else '原值-' + str(i))
                for i in range(40 if fixed_width else 9)]
    source = file_source(tmp_path, kind, expected)
    audit = str(tmp_path / 'paid.jsonl')
    def paid(row):
        import json, time, uuid
        time.sleep(0.2)
        result = dict(row, answer=uuid.uuid4().hex)
        with open(audit, 'a') as target:
            target.write(json.dumps(result) + '\n')
        return result
    def pipeline():
        return source().map(paid, concurrency=1, node_concurrency=1)
    execution = execution or ExecutionConfig(workers=3, partitions=1, worker_mode='process')
    original, confirmed = dataflow.DataflowExecution._pump_once, set()
    def interrupt(owner, **kwargs):
        result = original(owner, **kwargs)
        paid_occurrence, = (node.occurrence_id for node in owner._graph.nodes
                            if node.kernel.kind == 'MapOp')
        with owner._action.context.journal._connection() as db:
            heads = [json.loads(row[0]) for row in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
        head = next((head for head in heads
            if head['candidate']['unit']['occurrence_id'] == paid_occurrence
            and ('kernel' in head['state_refs'] or 'kernel' in head)
            and head['completion'] is None and any(item['completed'] for item in head['inputs'])), None)
        if head is not None:
            for item in head['inputs']:
                confirmed.update(ordinal for start, end in item['completed'] for ordinal in range(start, end))
            raise RuntimeError('interrupt confirmed original file results')
        return result
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
    from test_operator_checkpoint_state import hold_source_after
    release_source = (hold_source_after(monkeypatch, 2, max_grant_rows=2)
        if default_resources or fixed_width else lambda: None)
    with pytest.raises(RuntimeError, match='confirmed original file results') as interrupted:
        with RunContext.start(tmp_path / 'run', limits={} if default_resources else limits(), execution=execution) as run:
            reference = run.ref
            pipeline().take_all(max_rows=len(expected) + 3, max_bytes=1048576)
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(10)
    assert run._lease is None, getattr(interrupted.value, '__notes__', ())
    before = [json.loads(line) for line in Path(audit).read_text().splitlines()]
    assert confirmed
    release_source()
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', original)
    def forbidden(*args, **kwargs):
        raise AssertionError('Native file recovery requested a common cut or recompilation')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    with RunContext.resume(reference, execution=execution):
        rows = pipeline().take_all(max_rows=len(expected) + 3, max_bytes=1048576)
    assert sorted((row['id'], row['text']) for row in rows) == [(row['id'], row['text']) for row in expected]
    after = [json.loads(line) for line in Path(audit).read_text().splitlines()]
    for index in confirmed:
        saved, = [row for row in before if row['id'] == index]
        assert [row for row in rows if row['id'] == index] == [saved]
        assert [row for row in after if row['id'] == index] == [saved]


@pytest.mark.parametrize('default_resources', [False, True])
@pytest.mark.parametrize('kind', ['csv', 'parquet', 'lance', 'json', 'text'])
def test_native_file_reopens_its_unfinished_original_cursor(
        tmp_path, monkeypatch, operator_store_capability, kind, default_resources):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.sources import snapshots
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_unfused)
    expected = ([dict(text='' if i % 3 == 0 else '原值-' + str(i)) for i in range(17)]
                if kind == 'text' else [dict(id=i, text='原值-' + str(i)) for i in range(17)])
    columns = list(expected[0])
    source = file_source(tmp_path, kind, expected)
    execution = ExecutionConfig(workers=3, partitions=1, worker_mode='thread')
    original, selected = dataflow.DataflowExecution._pump_once, []
    def interrupt(owner, **kwargs):
        result = original(owner, **kwargs)
        with owner._action.context.journal._connection() as db:
            heads = [json.loads(row[0]) for row in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
        cursor = next((head['source_cursor'] for head in heads if head['source_cursor'] is not None
            and not head['source_cursor']['end_of_input'] and head['source_cursor']['next_sequence'] > 0), None)
        if cursor is not None:
            selected.append(cursor)
            raise RuntimeError('interrupt unfinished original file cursor')
        return result
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
    from test_operator_checkpoint_state import hold_source_after
    release_source = (hold_source_after(monkeypatch, 2, max_grant_rows=2)
        if default_resources else lambda: None)
    with pytest.raises(RuntimeError, match='unfinished original file cursor') as interrupted:
        with RunContext.start(tmp_path / 'run', limits={} if default_resources else limits(), execution=execution) as run:
            reference = run.ref
            source().select_columns(columns).take_all(max_rows=20, max_bytes=1048576)
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(10)
    assert run._lease is None, getattr(interrupted.value, '__notes__', ())
    assert selected and 0 < selected[0]['next_sequence'] < len(expected)
    release_source()
    # Stop cleanup may finish another already captured local source version.
    # The true cold reader must receive an unfinished retained cursor at least
    # as new as the observed one, never an invented zero replay position.
    opened, opening = [], snapshots.open_source_reader
    def observe(snapshot, split, *, cursor, **kwargs):
        if snapshot.kind in ('file', 'lance'):
            opened.append(cursor)
        return opening(snapshot, split, cursor=cursor, **kwargs)
    monkeypatch.setattr(snapshots, 'open_source_reader', observe)
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', original)
    def forbidden(*args, **kwargs):
        raise AssertionError('File cursor recovery requested a common cut or recompilation')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    with RunContext.resume(reference, execution=execution):
        rows = source().select_columns(columns).take_all(max_rows=20, max_bytes=1048576)
    assert rows == expected
    assert opened and all(cursor is not None and not cursor.end_of_input
        and selected[0]['next_sequence'] <= cursor.next_sequence < len(expected) for cursor in opened)


@pytest.mark.parametrize('kind', ['json', 'text'])
def test_scalar_file_proof_keeps_the_original_default_protocol(tmp_path, operator_store_capability, kind):
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    expected = [dict(text='') if i % 3 == 0 else dict(text='row-' + str(i)) for i in range(7)]
    source = file_source(tmp_path, kind, expected)
    with RunContext.start(tmp_path / 'run', limits=limits(),
            execution=ExecutionConfig(workers=3, partitions=1, worker_mode='thread')) as run:
        assert source().select_columns(['text']).take_all(max_rows=10, max_bytes=1048576) == expected
        physical = load_execution_plan(run.directory, 'action-1', purpose='confirmed_results')['physical']
        assert physical.operator_checkpoint is not None


@pytest.mark.parametrize(('kind', 'workers', 'mode'), [
    ('json', 4, 'thread'), ('parquet', 4, 'process'), ('json', 1, 'thread')])
def test_multiple_original_files_keep_independent_split_cursors(
        tmp_path, monkeypatch, operator_store_capability, kind, workers, mode):
    from dataclasses import replace
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.scheduler import native_limits
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    if workers == 1:
        resolve = native_limits.resolve_runtime_policy
        def durable(*args, **kwargs):
            policy, bounds = resolve(*args, **kwargs)
            return replace(policy, durability='durable'), bounds
        monkeypatch.setattr(native_limits, 'resolve_runtime_policy', durable)
    def forbidden(*args, **kwargs):
        raise AssertionError('Independent file splits requested a common cut')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    paths, expected = [], []
    for part, count in enumerate((5, 9)):
        directory = tmp_path / str(part)
        directory.mkdir()
        rows = [dict(id=i // 2, text='原值-' + str(i // 2)) for i in range(count)]
        file_source(directory, kind, rows)
        paths.append(str(directory / ('input.' + kind)))
        expected.extend(rows)
    source = lambda: (data.read_json(paths) if kind == 'json' else data.read_parquet(paths))
    with RunContext.start(tmp_path / 'run', limits=limits(),
            execution=ExecutionConfig(workers=workers, partitions=1, worker_mode=mode)) as run:
        rows = source().select_columns(['id', 'text']).take_all(max_rows=20, max_bytes=1048576)
        assert Counter((row['id'], row['text']) for row in rows) == Counter(
            (row['id'], row['text']) for row in expected)
        physical = load_execution_plan(run.directory, 'action-1', purpose='confirmed_results')['physical']
        assert len(physical.splits) == 2
        source_stage, = [stage for stage in physical.stages
            if physical.sources[0].source_id in stage.occurrences]
        assert len(source_stage.partitions) == 2
        with run.journal._connection() as db:
            heads = [json.loads(row[0]) for row in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
            cursors = [head['source_cursor'] for head in heads if head['source_cursor'] is not None]
            assert sorted(cursor['next_sequence'] for cursor in cursors) == [5, 9]
            assert len({cursor['split_id'] for cursor in cursors}) == 2
            assert all(cursor['end_of_input'] for cursor in cursors)
            assert all(head['completion'] is not None for head in heads)
            assert db.execute('SELECT count(*) FROM runtime_commits').fetchone() == (1,)
