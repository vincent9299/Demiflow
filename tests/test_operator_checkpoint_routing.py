"""Original multi-target routing uses dense per-stream recovery coordinates."""
import json
from collections import Counter

import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from test_operator_checkpoint_execution import operator_store_capability
from test_operator_checkpoint_remote import independent_unfused


def routed_plan(monkeypatch, routing):
    """Select a legal physical route before original layout validation/sealing."""
    from demiflow.execution.action_driver import dataflow
    from demiflow.planning import dataflow_place
    original = dataflow_place._routing
    def select(node, input_port='main'):
        if node.kernel.kind == 'SelectColumnsOp':
            return routing, ('id',) if routing == 'hash' else ()
        return original(node, input_port)
    monkeypatch.setattr(dataflow_place, '_routing', select)
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_unfused)


@pytest.mark.parametrize(('routing', 'mode', 'workers'), [
    ('rebalance', 'thread', 5), ('hash', 'process', 5), ('broadcast', 'thread', 5),
    ('hash', 'process', 1)])
def test_actual_multi_target_streams_finish_without_fragmented_history(
        tmp_path, monkeypatch, operator_store_capability, routing, mode, workers):
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    routed_plan(monkeypatch, routing)
    if workers == 1:
        from test_checkpoint_window_sdk import separated
        separated(monkeypatch, 'durable')
    def forbidden(*args, **kwargs):
        raise AssertionError('Routed operator progress requested a common cut')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    count = 9 if workers == 1 else 19
    with RunContext.start(tmp_path / 'run', limits={
            'memory_bytes': 1536 << 20, 'max_scratch_bytes': 1024 << 20,
            'max_state_bytes': 1 << 20, 'max_control_bytes': 32 << 20,
            'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'timeout_s': 90,
            'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192},
            execution=ExecutionConfig(workers=workers, partitions=2, worker_mode=mode)) as run:
        rows = data.range(count).select_columns(['id']).take_all(max_rows=40, max_bytes=1048576)
        multiplicity = 2 if routing == 'broadcast' else 1
        assert Counter(row['id'] for row in rows) == Counter({i: multiplicity for i in range(count)})
        physical = load_execution_plan(run.directory, 'action-1', purpose='confirmed_results')['physical']
        assert any(spec.routing == routing and len(spec.consumer_partitions) == 2 for spec in physical.exchanges)
        with run.journal._connection() as db:
            heads = [json.loads(row[0]) for row in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
            assert all(head['completion'] is not None for head in heads)
            assert db.execute('SELECT count(*) FROM runtime_commits').fetchone() == (1,)
        for head in heads:
            for output in head['outputs']:
                assert len(output['coverage']) <= 1
                assert not output['coverage'] or output['coverage'][0][0] == 0
            for entry in head['inputs']:
                assert not entry['pending'] and entry['represented'] == entry['completed']
                assert len(entry['completed']) <= 1


@pytest.mark.parametrize('routing', ['hash', 'rebalance'])
def test_cold_routed_resume_preserves_confirmed_paid_outputs(
        tmp_path, monkeypatch, operator_store_capability, routing):
    from pathlib import Path
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.contracts.operator_checkpoint import operator_unit_id
    routed_plan(monkeypatch, routing)
    audit = str(tmp_path / 'paid.jsonl')
    def paid(row):
        import json, time, uuid
        time.sleep(0.15)
        result = dict(id=row['id'], answer=uuid.uuid4().hex)
        with open(audit, 'a') as target:
            target.write(json.dumps(result) + '\n')
        return result
    def pipeline():
        return data.range(17).map(paid, concurrency=1, node_concurrency=1).select_columns(['id', 'answer'])
    execution = ExecutionConfig(workers=6, partitions=2, worker_mode='process')
    original, confirmed, shapes = dataflow.DataflowExecution._pump_once, set(), []
    def interrupt(owner, **kwargs):
        result = original(owner, **kwargs)
        with owner._action.context.journal._connection() as db:
            heads = [json.loads(row[0]) for row in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
        paid_occ = next(node.occurrence_id for node in owner._graph.nodes if node.kernel.kind == 'MapOp')
        head = next((head for head in heads if head['candidate']['unit']['occurrence_id'] == paid_occ), None)
        if (head is not None and head['completion'] is None and len(head['outputs']) == 2
                and all(item['coverage'] for item in head['outputs'])):
            starts = {operator_unit_id(head['candidate']['unit'], bounds=owner._bounds): next(
                split.locator['start'] for split in owner._physical.splits
                if split.split_id == head['candidate']['unit']['scope_id'])
                for head in heads if head['source_cursor'] is not None}
            for item in head['inputs']:
                confirmed.update(starts[item['stream']['producer_unit_id']] + ordinal
                    for start, end in item['completed'] for ordinal in range(start, end))
            shapes.extend(spec.routing for spec in owner._physical.exchanges if len(spec.consumer_partitions) == 2)
            raise RuntimeError('interrupt original routed paid results')
        return result
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
    with pytest.raises(RuntimeError, match='original routed paid results') as interrupted:
        with RunContext.start(tmp_path / 'run', limits={
                'memory_bytes': 2048 << 20, 'max_scratch_bytes': 1536 << 20,
                'max_state_bytes': 1 << 20, 'max_control_bytes': 64 << 20,
                'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'timeout_s': 90,
                'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192},
                execution=execution) as run:
            reference = run.ref
            pipeline().take_all(max_rows=20, max_bytes=1048576)
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(10)
    assert run._lease is None, getattr(interrupted.value, '__notes__', ())
    assert confirmed and routing in shapes
    before = [json.loads(line) for line in Path(audit).read_text().splitlines()]
    def forbidden(*args, **kwargs):
        raise AssertionError('Routed cold recovery requested a common checkpoint or recompilation')
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', original)
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    with RunContext.resume(reference, execution=execution):
        rows = pipeline().take_all(max_rows=20, max_bytes=1048576)
    assert sorted(row['id'] for row in rows) == list(range(17))
    after = [json.loads(line) for line in Path(audit).read_text().splitlines()]
    for index in confirmed:
        saved, = [row for row in before if row['id'] == index]
        assert [row for row in rows if row['id'] == index] == [saved]
        assert [row for row in after if row['id'] == index] == [saved]


def test_hash_streams_keep_exact_completion_when_limit_withdraws_demand(
        tmp_path, monkeypatch, operator_store_capability):
    routed_plan(monkeypatch, 'hash')
    with RunContext.start(tmp_path / 'run', limits={
            'memory_bytes': 2048 << 20, 'max_scratch_bytes': 2048 << 20,
            'max_state_bytes': 1 << 20, 'max_control_bytes': 128 << 20,
            'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'timeout_s': 90,
            'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192},
            execution=ExecutionConfig(workers=6, partitions=2, worker_mode='thread')) as run:
        rows = data.range(17).select_columns(['id']).limit(3).take_all(max_rows=4, max_bytes=1048576)
        assert len({row['id'] for row in rows}) == len(rows) == 3
        assert {row['id'] for row in rows} <= set(range(17))
        with run.journal._connection() as db:
            heads = [json.loads(row[0]) for row in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
            assert all(head['completion'] is not None for head in heads)
            assert any(head['completion']['reason'] == 'demand_satisfied' for head in heads)
            assert db.execute('SELECT count(*) FROM runtime_commits').fetchone() == (1,)


def test_routed_demand_rejects_an_undersized_receive_lane_before_dispatch(
        tmp_path, monkeypatch, operator_store_capability):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    routed_plan(monkeypatch, 'hash')
    def forbidden(*args, **kwargs):
        raise AssertionError('Infeasible control layout reached physical dispatch')
    monkeypatch.setattr(dataflow.DataflowExecution, '_dispatch_work', forbidden)
    with pytest.raises(DataflowError, match='Original control reservation|Independent control requests') as refused:
        with RunContext.start(tmp_path / 'run', limits={
                'memory_bytes': 2048 << 20, 'max_scratch_bytes': 2048 << 20,
                'max_state_bytes': 1 << 20, 'max_control_bytes': 96 << 20,
                'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'timeout_s': 90,
                'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192},
                execution=ExecutionConfig(workers=6, partitions=2, worker_mode='thread')):
            data.range(17).select_columns(['id']).limit(3).take_all(max_rows=4, max_bytes=1048576)
    assert refused.value.code == 'RESOURCE_INFEASIBLE'
