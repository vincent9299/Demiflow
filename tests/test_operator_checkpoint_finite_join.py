"""Independent two-input state retains the original finite join multiplicity."""
import json

import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from test_operator_checkpoint_execution import operator_store_capability
from test_operator_checkpoint_file_sources import limits
from test_operator_checkpoint_finite_sealed import independent_finite


def join_rows(left_count=9):
    left = [dict(k=i % 3, a=i) for i in range(left_count)]
    right = [dict(k=i % 3, b=i) for i in range(6)]
    result = data.from_items(left).join(data.from_items(right), on='k').take_all(
        max_rows=max(1, 2 * left_count), max_bytes=1 << 20)
    return sorted((row['k'], row['a'], row['b']) for row in result)


def expected(left_count=9):
    return sorted((a % 3, a, b) for a in range(left_count) for b in range(6) if a % 3 == b % 3)


@pytest.mark.parametrize('fused', [False, True])
@pytest.mark.parametrize(('mode', 'workers', 'restore', 'left_count'), [
    # The restore case seals a small output window below; it must observe
    # partial output independently of the compiler's current optional window.
    ('thread', 4, False, 9), ('thread', 1, False, 0), ('process', 1, True, 40)])
def test_join_retains_both_original_ports_and_partial_output(
        tmp_path, monkeypatch, operator_store_capability, mode, workers, restore, left_count,
        fused, execution=None):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow',
        compile_operator_checkpoint_dataflow if fused else independent_finite)
    if restore:
        from demiflow.execution.worker import operator_plan
        original_limits = operator_plan.operator_checkpoint_limits
        def bounded_output(*args, **kwargs):
            return original_limits(*args, **{**kwargs, 'output_rows': 8})
        monkeypatch.setattr(operator_plan, 'operator_checkpoint_limits', bounded_output)
    def forbidden(*args, **kwargs):
        raise AssertionError('Independent join requested a common cut')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    declared = {**limits(), 'max_batch_bytes': 32 << 20, 'max_state_bytes': 2 << 20,
                'max_control_bytes': 32 << 20}
    execution = execution or ExecutionConfig(workers=workers, partitions=1, worker_mode=mode)
    def assert_layout():
        sealed = load_execution_plan(tmp_path / 'run', 'action-1', purpose='confirmed_results')
        graph, physical = sealed['graph'], sealed['physical']
        occurrence, = [node.occurrence_id for node in graph.nodes if node.kernel.kind == 'join']
        stage, = [stage for stage in physical.stages if occurrence in stage.occurrences]
        assert len(stage.occurrences) == (2 if fused else 1)
        assert not set(stage.occurrences).intersection(graph.sources)
        assert physical.operator_checkpoint is not None
        if fused:
            assert set(stage.occurrences) == {occurrence, *graph.terminals}
        incoming = {edge.edge_id for edge in graph.edges if edge.consumer == occurrence}
        assert all(edge.mode == 'finite_sealed' for edge in physical.exchanges if edge.edge_id in incoming)
    selected = []
    pump = dataflow.DataflowExecution._pump_once
    def interrupt(owner, **kwargs):
        result = pump(owner, **kwargs)
        occurrence, = [node.occurrence_id for node in owner._graph.nodes if node.kernel.kind == 'join']
        with owner._action.context.journal._connection() as db:
            heads = [json.loads(row[0]) for row in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
        for head in heads:
            if head['candidate']['unit']['occurrence_id'] != occurrence:
                continue
            emitted = sum(end - start for item in head['outputs'] for start, end in item['coverage'])
            if head['completion'] is None and 0 < emitted < 2 * left_count:
                assert {item['input_port'] for item in head['inputs']} == {'left', 'right'}
                assert sorted(sum(end - start for start, end in item['completed']) for item in head['inputs']) == [6, left_count]
                selected.append(head)
                raise RuntimeError('interrupt independently saved join output')
        return result
    if not restore:
        with RunContext.start(tmp_path / 'run', limits=declared, execution=execution):
            assert join_rows(left_count) == (expected() if left_count else [])
        assert_layout()
        return
    with pytest.raises(RuntimeError, match='independently saved join output') as failure:
        with RunContext.start(tmp_path / 'run', limits=declared, execution=execution) as run:
            reference = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
                join_rows(left_count)
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(10)
    assert selected and run._lease is None, getattr(failure.value, '__notes__', ())
    assert_layout()
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    with RunContext.resume(reference, execution=execution):
        assert join_rows(left_count) == expected(left_count)


@pytest.mark.parametrize(('second_key', 'early'), [('k', False), ('other', False), ('k', True)])
def test_two_partition_join_resume(tmp_path, monkeypatch, operator_store_capability, second_key, early):
    """A cold restore can reinstall a partial output while other seals are registered."""
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.worker import operator_plan

    def source(name, rows):
        key = second_key if name == 'c' else 'k'
        return data.from_items([{key: i % 8, name: i, **({'other': i % 8} if name == 'a' and second_key == 'other' else {})}
                                for i in range(rows)])

    def task():
        joined = source('a', 16).join(source('b', 8), on='k').join(source('c', 16), on=second_key)
        rows = joined.take(3) if early else joined.take_all(max_rows=40, max_bytes=1 << 20)
        return sorted((row['k'], row['a'], row['b'], row['c']) for row in rows)

    original_limits = operator_plan.operator_checkpoint_limits
    def small_output(*args, **kwargs):
        return original_limits(*args, **{**kwargs, 'output_rows': 8})

    pump = dataflow.DataflowExecution._pump_once
    def interrupt(owner, **kwargs):
        result = pump(owner, **kwargs)
        joins = {n.occurrence_id for n in owner._graph.nodes if n.kernel.kind == 'join'}
        edge, = [e for e in owner._graph.edges if {e.producer, e.consumer} == joins]
        spec, = [e for e in owner._physical.exchanges if e.edge_id == edge.edge_id]
        assert spec.mode == 'finite_sealed'
        assert spec.routing == ('forward' if second_key == 'k' else 'hash')
        assert len(spec.consumer_partitions) == 2
        with owner._action.context.journal._connection() as db:
            heads = [json.loads(row[0]) for row in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
        if early:
            if any(h['candidate']['unit']['occurrence_id'] in owner._graph.terminals
                   and h['completion'] and h['completion']['reason'] == 'demand_satisfied' for h in heads):
                assert owner._terminal_seen == 3
                raise RuntimeError('interrupt second join after confirmed take')
            return result
        for head in heads:
            if head['candidate']['unit']['occurrence_id'] != edge.consumer:
                continue
            if head['completion'] is None and any(o['coverage'] for o in head['outputs']):
                assert {i['input_port'] for i in head['inputs']} == {'left', 'right'}
                raise RuntimeError('interrupt second join')
        return result

    config = ExecutionConfig(workers=8, partitions=2, worker_mode='thread',
        block_size=4, native_resources={'max_row_bytes': 8192})
    if not early:
        monkeypatch.setattr(operator_plan, 'operator_checkpoint_limits', small_output)
    with pytest.raises(RuntimeError, match='interrupt second join'):
        with RunContext.start(tmp_path / 'run', limits={'memory_bytes': 1 << 30},
                              execution=config) as run:
            reference = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
                task()
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(10)
    assert run._lease is None

    def forbidden(*args, **kwargs):
        raise AssertionError('resume must use the original sealed plan')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    with RunContext.resume(reference, execution=config):
        rows = task()
    expected = sorted((a % 8, a, a % 8, c) for a in range(16) for c in range(16) if a % 8 == c % 8)
    if early:
        assert len(rows) == len(set(rows)) == 3
        assert set(rows) <= set(expected)
    else:
        assert rows == expected


def test_same_key_left_join_preserves_nulls_empty_buckets_and_collisions(tmp_path, operator_store_capability):
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    config = ExecutionConfig(workers=4, partitions=3, worker_mode='thread',
                             native_resources={'max_row_bytes': 8192})
    with RunContext.start(tmp_path / 'run', limits={'memory_bytes': 2 << 30}, execution=config) as run:
        a = data.from_items([{'k': None, 'v': 'null'}, {'k': 1, 'v': 'x'}])
        b = data.from_items([{'k': None, 'v': 'no'}, {'k': 1, 'v': 'y'}])
        c = data.from_items([{'k': 1, 'w': 3}, {'k': 1, 'w': 4}])
        rows = a.join(b, on='k', how='left').join(c, on='k', how='left').take_all(
            max_rows=4, max_bytes=1 << 20)
        assert sorted(rows, key=lambda row: row.get('w', 0)) == [
            {'k': None, 'v': 'null'},
            {'k': 1, 'v': 'x', 'v_right': 'y', 'w': 3},
            {'k': 1, 'v': 'x', 'v_right': 'y', 'w': 4}]
        physical = load_execution_plan(run.directory, 'action-1', purpose='confirmed_results')['physical']
        edge, = [spec for spec in physical.exchanges if spec.mode == 'finite_sealed' and spec.routing == 'forward']
        assert len(edge.producer_partitions) == len(edge.consumer_partitions) == 3
