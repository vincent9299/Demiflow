"""Original finite kernels save their own inputs and replayable finish cursor."""
import json

import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from test_operator_checkpoint_execution import operator_store_capability
from test_operator_checkpoint_file_sources import limits


@pytest.mark.parametrize(('independent', 'count'), [(True, 24), (True, 0), (False, 24)])
def test_sort_uses_its_original_inputs_and_finishes_without_a_common_cut(
        tmp_path, monkeypatch, operator_store_capability, independent, count):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
    if independent:
        monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
        def forbidden(*args, **kwargs):
            raise AssertionError('Finite operator requested a common cut')
        monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    else:
        from _checkpoint_protocol_fixtures import select_legacy_checkpoint
        select_legacy_checkpoint(monkeypatch)
    declared = {**limits(), 'max_batch_bytes': 256 << 20, 'max_state_bytes': 2 << 20}
    with RunContext.start(tmp_path / 'run', limits=declared,
            execution=ExecutionConfig(workers=3, partitions=1, worker_mode='thread')) as run:
        rows = data.range(count).sort('id', descending=True).take_all(max_rows=24, max_bytes=1048576)
        assert rows == [dict(id=i) for i in reversed(range(count))]
        sealed = load_execution_plan(run.directory, 'action-1', purpose='confirmed_results')
        physical, graph = sealed['physical'], sealed['graph']
        assert bool(physical.operator_checkpoint) is independent
        if independent:
            occurrence, = [node.occurrence_id for node in graph.nodes if node.kernel.kind == 'SortOp']
            with run.journal._connection() as db:
                heads = [json.loads(row[0]) for row in db.execute(
                    'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
            head, = [head for head in heads if head['candidate']['unit']['occurrence_id'] == occurrence]
            assert head['completion']
            if count:
                assert len(head['inputs']) == 1
                assert head['inputs'][0]['completed'] == [[0, count]]
                assert head['inputs'][0]['pending'] == []
            else:
                assert head['inputs'] == []


@pytest.mark.parametrize(('mode', 'phase'), [('thread', 'input'), ('thread', 'output'), ('process', 'output')])
def test_sort_cold_restore_keeps_original_partial_input_and_output_cursor(
        tmp_path, monkeypatch, operator_store_capability, mode, phase):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.kernels.operator import OperatorKernel
    from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    if phase == 'output':
        # A real finite window forces a nonfinal confirmed output version;
        # ordinary small sorts can finish inside one background save batch.
        from demiflow.execution.worker import operator_plan
        limits_for = operator_plan.operator_checkpoint_limits
        def narrow(*args, **kwargs):
            return limits_for(*args, **{**kwargs, 'output_rows': 1})
        monkeypatch.setattr(operator_plan, 'operator_checkpoint_limits', narrow)
    pump, selected = dataflow.DataflowExecution._pump_once, []
    def interrupt(owner, **kwargs):
        result = pump(owner, **kwargs)
        occurrence, = [node.occurrence_id for node in owner._graph.nodes if node.kernel.kind == 'SortOp']
        with owner._action.context.journal._connection() as db:
            heads = [json.loads(row[0]) for row in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
        for head in heads:
            if head['candidate']['unit']['occurrence_id'] != occurrence or head['completion'] is not None:
                continue
            consumed = sum(end - start for item in head['inputs'] for start, end in item['completed'])
            emitted = sum(end - start for item in head['outputs'] for start, end in item['coverage'])
            if (phase == 'input' and 0 < consumed < 24 or phase == 'output' and 0 < emitted < 24):
                selected.append((consumed, emitted))
                raise RuntimeError('interrupt original finite boundary')
        return result
    execution = ExecutionConfig(workers=3, partitions=1, worker_mode=mode)
    declared = {**limits(), 'max_batch_bytes': 256 << 20, 'max_state_bytes': 2 << 20}
    def pipeline():
        return data.range(24).sort('id', descending=True).take_all(max_rows=24, max_bytes=1048576)
    with pytest.raises(RuntimeError, match='original finite boundary') as failure:
        with RunContext.start(tmp_path / 'run', limits=declared, execution=execution) as run:
            reference = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
                pipeline()
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(10)
    assert run._lease is None, getattr(failure.value, '__notes__', ())
    assert selected
    restored, restore = [], OperatorKernel.restore
    def observed(kernel, reference):
        result = restore(kernel, reference)
        if kernel._spec.kind == 'SortOp':
            restored.append((kernel._ports['main'].count,
                None if kernel._finish_cursor is None else dict(kernel._finish_cursor)))
        return result
    monkeypatch.setattr(OperatorKernel, 'restore', observed)
    def forbidden(*args, **kwargs):
        raise AssertionError('Finite recovery requested a common cut or recompilation')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    with RunContext.resume(reference, execution=execution):
        assert pipeline() == [dict(id=i) for i in reversed(range(24))]
    if mode == 'thread':
        assert len(restored) == 1 and restored[0][0] >= selected[0][0]
        if phase == 'output':
            assert restored[0][1]['emitted'] >= selected[0][1] > 0
