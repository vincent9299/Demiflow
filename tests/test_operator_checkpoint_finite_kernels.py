"""Original finite algorithms share independent input and finish images."""
import json

import pytest

from demiflow import data
from demiflow.data.aggregate import Count, Sum
from demiflow.execution import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from test_operator_checkpoint_execution import operator_store_capability
from test_operator_checkpoint_file_sources import limits
from test_operator_checkpoint_finite_sealed import independent_finite


def declared():
    return {**limits(), 'max_batch_bytes': 32 << 20, 'max_state_bytes': 2 << 20,
            'max_control_bytes': 32 << 20}


def forbid_cuts(monkeypatch):
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    def forbidden(*args, **kwargs):
        raise AssertionError('Independent finite algorithm requested a common cut')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    return forbidden


def test_confirmed_aggregate_result_replays_without_another_finalize(tmp_path, monkeypatch, operator_store_capability):
    from demiflow.execution.action_driver import dataflow, operator_execution
    from demiflow.execution.kernels import aggregate
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_finite)
    forbidden = forbid_cuts(monkeypatch)
    finish, calls = aggregate.finish_aggregate, []
    def counted(*args, **kwargs):
        result = finish(*args, **kwargs)
        calls.append(result.record_id)
        return result
    monkeypatch.setattr(aggregate, 'finish_aggregate', counted)
    def pipeline():
        return data.range(9).aggregate(Sum('id', alias_name='total')).take_all(max_rows=1, max_bytes=1048576)
    execution = ExecutionConfig(workers=1, partitions=1, worker_mode='thread')
    def interrupted(owner, heads, capacity):
        assert all(head['completion'] is not None for head in heads)
        raise RuntimeError('interrupt after independent aggregate confirmation')
    with pytest.raises(RuntimeError, match='independent aggregate confirmation') as failure:
        with RunContext.start(tmp_path / 'run', limits=declared(), execution=execution) as run:
            reference = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(operator_execution, '_publish', interrupted)
                pipeline()
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(10)
    assert run._lease is None, getattr(failure.value, '__notes__', ())
    assert len(calls) == 1
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    with RunContext.resume(reference, execution=execution):
        assert pipeline() == [{'total': 36}]
    assert len(calls) == 1


@pytest.mark.parametrize(('mode', 'count'), [('thread', 9), ('process', 0)])
def test_aggregate_uses_original_finite_input_and_public_names(tmp_path, monkeypatch, operator_store_capability, mode, count):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_finite)
    forbid_cuts(monkeypatch)
    with RunContext.start(tmp_path / 'run', limits=declared(),
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode=mode)) as run:
        result = data.range(count).aggregate(Count(), Sum('id', alias_name='total')).take_all(
            max_rows=1, max_bytes=1048576)
        assert result == [{'count()': count, 'total': sum(range(count)) if count else None}]
        sealed = load_execution_plan(run.directory, 'action-1', purpose='confirmed_results')
        assert sealed['physical'].operator_checkpoint
        occurrence, = [node.occurrence_id for node in sealed['graph'].nodes if node.kernel.kind == 'AggregateOp']
        with run.journal._connection() as db:
            heads = [json.loads(row[0]) for row in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
        aggregate, = [head for head in heads if head['candidate']['unit']['occurrence_id'] == occurrence]
        assert aggregate['completion']['reason'] == 'input_exhausted'
        assert sum(end - start for item in aggregate['inputs'] for start, end in item['completed']) == count


@pytest.mark.parametrize('kind', ['repartition', 'shuffle', 'block_order'])
def test_finite_layout_resumes_original_partial_output(tmp_path, monkeypatch, operator_store_capability, kind):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.worker import operator_plan
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_finite)
    limits_for = operator_plan.operator_checkpoint_limits
    def narrow(*args, **kwargs):
        return limits_for(*args, **{**kwargs, 'output_rows': 1})
    monkeypatch.setattr(operator_plan, 'operator_checkpoint_limits', narrow)
    forbidden = forbid_cuts(monkeypatch)
    count = 11
    def pipeline():
        value = data.range(count).repartition(3)
        if kind == 'shuffle':
            value = value.random_shuffle(seed=31, num_blocks=3)
        elif kind == 'block_order':
            value = value.randomize_block_order(seed=31)
        return value.take_all(max_rows=count, max_bytes=1048576)
    execution = ExecutionConfig(workers=1, partitions=1, worker_mode='process')
    with RunContext.start(tmp_path / 'reference', limits=declared(), execution=execution):
        expected = pipeline()
    assert sorted(row['id'] for row in expected) == list(range(count))
    if kind == 'repartition':
        assert expected == [dict(id=i) for i in range(count)]
    name = {'repartition': 'RepartitionOp', 'shuffle': 'RandomShuffleOp', 'block_order': 'RandomizeBlockOrderOp'}[kind]
    pump, selected = dataflow.DataflowExecution._pump_once, []
    def interrupted(owner, **kwargs):
        result = pump(owner, **kwargs)
        occurrence, = [node.occurrence_id for node in owner._graph.nodes if node.kernel.kind == name]
        with owner._action.context.journal._connection() as db:
            heads = [json.loads(row[0]) for row in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
        for head in heads:
            emitted = sum(end - start for item in head['outputs'] for start, end in item['coverage'])
            if head['candidate']['unit']['occurrence_id'] == occurrence and head['completion'] is None and 0 < emitted < count:
                selected.append(head)
                raise RuntimeError('interrupt original finite layout')
        return result
    with pytest.raises(RuntimeError, match='original finite layout') as failure:
        with RunContext.start(tmp_path / 'run', limits=declared(), execution=execution) as run:
            reference = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(dataflow.DataflowExecution, '_pump_once', interrupted)
                pipeline()
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(10)
    assert selected and run._lease is None, getattr(failure.value, '__notes__', ())
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    with RunContext.resume(reference, execution=execution):
        assert pipeline() == expected
