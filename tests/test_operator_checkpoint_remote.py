"""Independent prefixes across real original forward transport channels."""
from dataclasses import replace
import json

import pytest

from demiflow import data
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
from test_operator_checkpoint_execution import operator_store_capability


def independent_unfused(graph, snapshots, splits, **kwargs):
    kwargs['policy'] = replace(kwargs['policy'], fusion=False)
    return compile_operator_checkpoint_dataflow(graph, snapshots, splits, **kwargs)


@pytest.mark.parametrize(('mode', 'count'), [('thread', 0), ('thread', 7), ('process', 7)])
def test_forward_workers_keep_exact_independent_input_and_output_positions(
        tmp_path, monkeypatch, operator_store_capability, mode, count):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_unfused)
    def forbidden(*args, **kwargs):
        raise AssertionError('Independent transport requested a global checkpoint round')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    with RunContext.start(tmp_path / 'run', limits={
            'memory_bytes': 768 << 20, 'max_scratch_bytes': 256 << 20,
            'max_state_bytes': 1 << 20, 'max_control_bytes': 8 << 20,
            'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'timeout_s': 90,
            'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192},
            execution=ExecutionConfig(workers=3, partitions=1, worker_mode=mode)) as run:
        assert data.range(count).select_columns(['id']).take_all(max_rows=10, max_bytes=1048576) == [
            {'id': index} for index in range(count)]
        from demiflow.execution.seal.sealed_plans import load_execution_plan
        physical = load_execution_plan(run.directory, 'action-1', purpose='confirmed_results')['physical']
        assert len(physical.stages) == 3 and len(physical.exchanges) == 2
        with run.journal._connection() as db:
            heads = [json.loads(row[0]) for row in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
            assert len(heads) == 3 and all(head['completion'] is not None for head in heads)
            assert sorted(len(head['inputs']) for head in heads) == ([0, 1, 1] if count else [0, 0, 0])
            assert all(item['completed'] == [[0, count]] for head in heads for item in head['inputs'])
            assert db.execute('SELECT count(*) FROM runtime_commits').fetchone() == (1,)


@pytest.mark.parametrize(('mode', 'source_finished'), [('thread', False), ('process', True)])
def test_forward_cold_resume_replays_original_results_and_restores_target_tail(
        tmp_path, monkeypatch, operator_store_capability, mode, source_finished):
    from pathlib import Path
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_unfused)
    audit = str(tmp_path / 'paid-results.jsonl')
    def paid(row):
        import json
        import time
        import uuid
        # Keep source completion distinct from terminal completion.
        time.sleep(0.15)
        value = dict(id=row['id'], answer=uuid.uuid4().hex)
        with open(audit, 'a') as target:
            target.write(json.dumps(value) + '\n')
        return value
    def pipeline():
        return data.range(9).map(paid, concurrency=1, node_concurrency=1)
    execution = ExecutionConfig(workers=3, partitions=1, worker_mode=mode)
    original, selected = dataflow.DataflowExecution._pump_once, []
    def interrupt(owner, **kwargs):
        result = original(owner, **kwargs)
        with owner._action.context.journal._connection() as db:
            heads = [json.loads(row[0]) for row in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
        source = next((head for head in heads if head['source_cursor'] is not None), None)
        if (source is not None and source['source_cursor']['next_sequence'] > 0
                and (source['completion'] is not None) == source_finished
                and not (len(heads) == 3 and all(head['completion'] is not None for head in heads))):
            selected.extend(heads)
            raise RuntimeError('interrupt independent forward prefix')
        return result
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
    with pytest.raises(RuntimeError, match='independent forward prefix') as interrupted:
        with RunContext.start(tmp_path / 'run', limits={
                'memory_bytes': 768 << 20, 'max_scratch_bytes': 256 << 20,
                'max_state_bytes': 1 << 20, 'max_control_bytes': 8 << 20,
                'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'timeout_s': 90,
                'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192},
                execution=execution) as run:
            reference = run.ref
            pipeline().take_all(max_rows=10, max_bytes=1048576)
    # Thread callbacks may still own original cleanup after bounded context
    # exit. Recovery must await real retirement, never bypass the run lease.
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(10)
        assert not finalizer.is_alive(), getattr(interrupted.value, '__notes__', ())
    assert run._lease is None, getattr(interrupted.value, '__notes__', ())
    before = [json.loads(line) for line in Path(audit).read_text().splitlines()] if Path(audit).exists() else []
    def forbidden(*args, **kwargs):
        raise AssertionError('Independent cold transport requested global recovery or recompilation')
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', original)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    from demiflow.execution.exchange.deliveries import DeliveryExchange
    replay_eoi, delayed = DeliveryExchange.replay_edge_eoi, []
    def delay_old_eoi(exchange, *args, **kwargs):
        delayed.extend(replay_eoi(exchange, *args, **kwargs))
        return iter(())
    # Selected durable facts, not arrival of a previous-attempt control
    # message, must make a restored finished consumer complete legally.
    monkeypatch.setattr(DeliveryExchange, 'replay_edge_eoi', delay_old_eoi)
    with RunContext.resume(reference, execution=execution) as run:
        rows = pipeline().take_all(max_rows=10, max_bytes=1048576)
        with run.journal._connection() as db:
            assert db.execute('SELECT count(*) FROM runtime_commits').fetchone() == (1,)
    assert sorted(row['id'] for row in rows) == list(range(9))
    if source_finished:
        assert delayed
    after = [json.loads(line) for line in Path(audit).read_text().splitlines()]
    for head in selected:
        if 'kernel' not in head['state_refs']:
            continue
        for item in head['inputs']:
            for start, end in item['completed']:
                for index in range(start, end):
                    saved, = [row for row in before if row['id'] == index]
                    assert [row for row in rows if row['id'] == index] == [saved]
                    assert [row for row in after if row['id'] == index] == [saved]
