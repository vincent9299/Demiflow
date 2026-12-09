"""Original partition membership survives independent save and recovery."""
import json

import pytest

from demiflow import data
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from test_operator_checkpoint_execution import operator_store_capability
from test_operator_checkpoint_remote import independent_unfused


@pytest.mark.parametrize(('mode', 'workers'), [('thread', 5), ('process', 5), ('process', 1)])
def test_partitioned_sources_and_gather_preserve_every_original_row(
        tmp_path, monkeypatch, operator_store_capability, mode, workers):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_unfused)
    if workers == 1:
        from test_checkpoint_window_sdk import separated
        separated(monkeypatch, 'durable')
    def forbidden(*args, **kwargs):
        raise AssertionError('Independent partitions requested a common checkpoint')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    with RunContext.start(tmp_path / 'run', limits={
            'memory_bytes': 1536 << 20, 'max_scratch_bytes': 768 << 20,
            'max_state_bytes': 1 << 20, 'max_control_bytes': 16 << 20,
            'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'timeout_s': 90,
            'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192},
            execution=ExecutionConfig(workers=workers, partitions=2, worker_mode=mode)) as run:
        rows = data.range(9).select_columns(['id']).take_all(max_rows=12, max_bytes=1048576)
        assert sorted(row['id'] for row in rows) == list(range(9))
        physical = load_execution_plan(run.directory, 'action-1', purpose='confirmed_results')['physical']
        assert any(len(stage.partitions) == 2 for stage in physical.stages)
        with run.journal._connection() as db:
            heads = [json.loads(row[0]) for row in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
            assert len(heads) == sum(len(stage.partitions) for stage in physical.stages)
            assert all(head['completion'] is not None for head in heads)
            assert db.execute('SELECT count(*) FROM runtime_commits').fetchone() == (1,)
        source_units = [head['candidate']['unit'] for head in heads if head['source_cursor'] is not None]
        assert len(source_units) == 2 and len({unit['scope_id'] for unit in source_units}) == 2


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_cold_restore_keeps_separate_original_results_from_both_partitions(
        tmp_path, monkeypatch, operator_store_capability, mode):
    from pathlib import Path
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.contracts.operator_checkpoint import operator_unit_id
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_unfused)
    audit = str(tmp_path / 'paid.jsonl')
    def paid(row):
        import json, time, uuid
        time.sleep(0.3 if row['id'] < 9 else 0.1)
        result = dict(id=row['id'], answer=uuid.uuid4().hex)
        with open(audit, 'a') as target:
            target.write(json.dumps(result) + '\n')
        return result
    def pipeline():
        return data.range(18).map(paid, concurrency=1, node_concurrency=1)
    execution = ExecutionConfig(workers=5, partitions=2, worker_mode=mode)
    original, confirmed = dataflow.DataflowExecution._pump_once, set()
    def interrupt(owner, **kwargs):
        result = original(owner, **kwargs)
        with owner._action.context.journal._connection() as db:
            heads = [json.loads(row[0]) for row in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
        kernels = [head for head in heads if ('kernel' in head['state_refs'] or 'kernel' in head)
                   and any(item['completed'] for item in head['inputs'])]
        # This ordinary callback has one original semantic owner. Both source
        # partitions feed that owner; do not invent extra callable replicas.
        if (len(kernels) == 1 and kernels[0]['completion'] is None
                and sum(bool(item['completed']) for item in kernels[0]['inputs']) == 2):
            starts = {operator_unit_id(head['candidate']['unit'], bounds=owner._bounds): next(
                split.locator['start'] for split in owner._physical.splits
                if split.split_id == head['candidate']['unit']['scope_id'])
                for head in heads if head['source_cursor'] is not None}
            for head in kernels:
                for item in head['inputs']:
                    start = starts[item['stream']['producer_unit_id']]
                    confirmed.update(start + ordinal for first, end in item['completed'] for ordinal in range(first, end))
            raise RuntimeError('interrupt both independent partitions')
        return result
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
    with pytest.raises(RuntimeError, match='both independent partitions') as error:
        with RunContext.start(tmp_path / 'run', limits={
                'memory_bytes': 1536 << 20, 'max_scratch_bytes': 768 << 20,
                'max_state_bytes': 1 << 20, 'max_control_bytes': 16 << 20,
                'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'timeout_s': 90,
                'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192},
                execution=execution) as run:
            reference = run.ref
            pipeline().take_all(max_rows=20, max_bytes=1048576)
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(10)
    assert run._lease is None, getattr(error.value, '__notes__', ())
    assert any(index < 9 for index in confirmed) and any(index >= 9 for index in confirmed)
    before = [json.loads(line) for line in Path(audit).read_text().splitlines()]
    def forbidden(*args, **kwargs):
        raise AssertionError('Independent cold partitions requested global recovery or recompilation')
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', original)
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    with RunContext.resume(reference, execution=execution):
        rows = pipeline().take_all(max_rows=20, max_bytes=1048576)
    assert sorted(row['id'] for row in rows) == list(range(18))
    after = [json.loads(line) for line in Path(audit).read_text().splitlines()]
    for index in confirmed:
        saved, = [row for row in before if row['id'] == index]
        assert [row for row in rows if row['id'] == index] == [saved]
        assert [row for row in after if row['id'] == index] == [saved]


@pytest.mark.parametrize(('kind', 'workers', 'mode'),
    [('take', 1, 'thread'), ('take', 1, 'process'), ('limit', 6, 'thread')])
def test_partitioned_early_demand_closes_all_original_work(tmp_path, monkeypatch, operator_store_capability, kind, workers, mode):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_unfused)
    if workers == 1:
        from test_checkpoint_window_sdk import separated
        separated(monkeypatch, 'durable')
    def forbidden(*args, **kwargs):
        raise AssertionError('Early partition demand requested a coordinated cut')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    with RunContext.start(tmp_path / 'run', limits={
            'memory_bytes': 1536 << 20, 'max_scratch_bytes': (2048 if workers > 1 else 768) << 20,
            # Six simultaneous owners retain the original downstream stop
            # evidence plus final replies (~82 MiB at the sealed ceilings).
            'max_state_bytes': 1 << 20, 'max_control_bytes': (96 if workers > 1 else 16) << 20,
            'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'timeout_s': 90,
            'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192},
            execution=ExecutionConfig(workers=workers, partitions=2, worker_mode=mode)) as run:
        source = data.range(12).select_columns(['id'])
        rows = source.take(2) if kind == 'take' else source.limit(2).take_all(max_rows=3, max_bytes=1048576)
        assert len(rows) == len({row['id'] for row in rows}) == 2
        assert all(0 <= row['id'] < 12 for row in rows)
        from demiflow.execution.seal.sealed_plans import load_execution_plan
        physical = load_execution_plan(run.directory, 'action-1', purpose='confirmed_results')['physical']
        with run.journal._connection() as db:
            heads = [json.loads(row[0]) for row in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
            assert len(heads) == sum(len(stage.partitions) for stage in physical.stages)
            assert all(head['completion'] is not None for head in heads)
            assert any(head['completion']['reason'] == 'demand_satisfied' for head in heads)
            assert db.execute('SELECT count(*) FROM runtime_commits').fetchone() == (1,)


@pytest.mark.parametrize('kind', ['all', 'take', 'limit'])
def test_stable_protocol_keeps_partitioned_forward_completion(tmp_path, monkeypatch, operator_store_capability, kind):
    from _checkpoint_protocol_fixtures import select_legacy_checkpoint
    select_legacy_checkpoint(monkeypatch)
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    early = kind != 'all'
    with RunContext.start(tmp_path / 'run', limits={
            'memory_bytes': (2048 if kind == 'limit' else 1536) << 20,
            'max_scratch_bytes': (2048 if early else 768) << 20,
            'max_state_bytes': 1 << 20,
            # Original global-cut Limit proof retains ~232 MiB at these
            # sealed ceilings, within the original M/8 control share.
            'max_control_bytes': (256 if kind == 'limit' else 96 if early else 16) << 20,
            'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'timeout_s': 90},
            execution=ExecutionConfig(workers=6 if kind == 'limit' else 5,
                partitions=2, worker_mode='thread')) as run:
        source = data.range(30 if early else 9).select_columns(['id'])
        rows = (source.take(2) if kind == 'take' else source.limit(2).take_all(max_rows=3, max_bytes=1048576)
                if kind == 'limit' else source.take_all(max_rows=12, max_bytes=1048576))
        assert len(rows) == len({row['id'] for row in rows}) == (2 if early else 9)
        assert all(0 <= row['id'] < (30 if early else 9) for row in rows)
        assert load_execution_plan(run.directory, 'action-1', purpose='confirmed_results')['physical'].operator_checkpoint is None
