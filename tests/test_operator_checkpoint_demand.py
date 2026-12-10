"""Early demand closes without claiming consumption of an unused suffix."""
from demiflow import data
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
from test_operator_checkpoint_execution import operator_store_capability
import pytest


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_take_keeps_exact_consumption_without_a_final_cut(tmp_path, monkeypatch, operator_store_capability, mode):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    def forbidden(*args, **kwargs):
        raise AssertionError('Independent early completion invoked a global cut')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    with RunContext.start(tmp_path / 'run', limits={
            'max_scratch_bytes': 256 << 20, 'max_state_bytes': 1 << 20, 'max_control_bytes': 8 << 20,
            'max_row_bytes': 4096, 'max_batch_bytes': 4096, 'timeout_s': 45,
            'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192},
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode=mode)) as run:
        assert data.range(30).select_columns(['id']).take(3) == [{'id': i} for i in range(3)]
        import json
        with run.journal._connection() as db:
            heads = [json.loads(row[0]) for row in db.execute(
                "SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL")]
        source, = [head for head in heads if head['source_cursor'] is not None]
        assert not source['source_cursor']['end_of_input']
        assert source['completion']['reason'] == 'demand_satisfied'
        terminal, = [head for head in heads if 'terminal' in head['state_refs']]
        assert terminal['inputs'][0]['completed'] == [[0, 3]]
        assert terminal['inputs'][0]['pending'] == []
        assert terminal['completion']['reason'] == 'demand_satisfied'


def test_local_limit_uses_original_demand_authority(tmp_path, monkeypatch, operator_store_capability):
    from demiflow.execution.action_driver import dataflow
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    with RunContext.start(tmp_path / 'run', limits={
            'max_scratch_bytes': 256 << 20, 'max_state_bytes': 1 << 20, 'max_control_bytes': 8 << 20,
            'max_row_bytes': 4096, 'max_batch_bytes': 4096, 'timeout_s': 45,
            'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192},
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread')):
        assert data.range(30).limit(3).select_columns(['id']).take_all(
            max_rows=50, max_bytes=1048576) == [{'id': i} for i in range(3)]


@pytest.mark.parametrize(('kind', 'remote'), [('take', False), ('limit', False), ('take', True),
    ('limit', True), ('shared', False), ('shared', True)])
def test_take_recovers_independently_confirmed_stop_before_other_units_finish(
        tmp_path, monkeypatch, operator_store_capability, kind, remote):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.journal.operator_checkpoints import OperatorCheckpointJournal
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    if remote:
        from test_checkpoint_window_sdk import separated
        from test_operator_checkpoint_remote import independent_unfused
        separated(monkeypatch, 'durable')
        monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_unfused)
    confirm, saved = OperatorCheckpointJournal.confirm, OperatorCheckpointJournal.saved
    interrupted = []
    def after_confirmation(ledger, candidate_id, result):
        if result and not interrupted:
            import json
            with ledger.journal._connection() as db:
                row = db.execute("SELECT head FROM runtime_operator_checkpoints WHERE head_candidate_id=?",
                                 (candidate_id,)).fetchone()
            head = None if row is None else json.loads(row[0])
            if head is not None and head['completion'] is not None and head['completion']['reason'] == 'demand_satisfied':
                interrupted.append(head)
                raise RuntimeError('injected lost checkpoint reply')
        return result
    def interrupt(ledger, candidate_id, **kwargs):
        if interrupted:
            raise RuntimeError('injected lost checkpoint reply')
        return after_confirmation(ledger, candidate_id, confirm(ledger, candidate_id, **kwargs))
    def interrupt_saved(ledger, manifest, **kwargs):
        if interrupted:
            raise RuntimeError('injected lost checkpoint reply')
        result = saved(ledger, manifest, **kwargs)
        # The combined save/confirm transaction can publish the same head.
        # Lose its reply only after commit, never inside the transaction.
        from demiflow.execution.contracts.operator_checkpoint import operator_candidate_id
        return after_confirmation(ledger,
            operator_candidate_id(manifest['candidate'], bounds=ledger.bounds), result)
    monkeypatch.setattr(OperatorCheckpointJournal, 'confirm', interrupt)
    monkeypatch.setattr(OperatorCheckpointJournal, 'saved', interrupt_saved)
    execution = ExecutionConfig(workers=1, partitions=1, worker_mode='thread')
    def pipeline():
        if kind == 'shared':
            source = data.range(9)
            return source.limit(3).union(source).take_all(max_rows=50, max_bytes=1048576)
        source = data.range(30).select_columns(['id'])
        return source.take(3) if kind == 'take' else source.limit(3).take_all(max_rows=50, max_bytes=1048576)
    # The original authority exception is transported intact; a generic
    # UNKNOWN_EFFECT is reserved for a reply without its original failure.
    with pytest.raises(RuntimeError, match='injected lost checkpoint reply'):
        with RunContext.start(tmp_path / 'run', limits={
                'memory_bytes': (1536 if remote and kind != 'take' else 768) << 20,
                'max_scratch_bytes':
                    (1280 if remote and kind == 'limit' else 768 if remote and kind == 'shared' else 384) << 20,
                # Four serial stages with multi-hop Limit authority require
                # 42 MiB for full retained control + completion/reply proofs.
                'max_state_bytes': 1 << 20, 'max_control_bytes':
                    (64 if remote and kind == 'limit' else 32 if remote and kind == 'shared' else 16) << 20,
                'max_row_bytes': 4096, 'max_batch_bytes': 4096, 'timeout_s': 45,
                'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192}, execution=execution) as run:
            reference = run.ref
            pipeline()
    assert interrupted
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(timeout=10)
        assert not finalizer.is_alive()
    assert run._lease is None
    monkeypatch.setattr(OperatorCheckpointJournal, 'confirm', confirm)
    monkeypatch.setattr(OperatorCheckpointJournal, 'saved', saved)
    def forbidden(*args, **kwargs):
        raise AssertionError('Cold independent recovery recompiled the current pipeline')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    with RunContext.resume(reference, execution=execution):
        rows = pipeline()
        assert sorted(row['id'] for row in rows) == sorted([*range(3), *(range(9) if kind == 'shared' else ())])


@pytest.mark.parametrize(('count', 'limit'), [(0, 3), (30, 0), (3, 3)])
def test_take_empty_and_exact_end(tmp_path, monkeypatch, operator_store_capability, count, limit):
    from demiflow.execution.action_driver import dataflow
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    with RunContext.start(tmp_path / 'run', limits={
            'max_scratch_bytes': 256 << 20, 'max_state_bytes': 1 << 20, 'max_control_bytes': 8 << 20,
            'max_row_bytes': 4096, 'max_batch_bytes': 4096, 'timeout_s': 45,
            'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192},
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread')):
        assert data.range(count).select_columns(['id']).take(limit) == [{'id': i} for i in range(min(count, limit))]


@pytest.mark.parametrize(('exchange', 'workers'), [('ephemeral', 3), ('durable', 1)])
def test_take_closes_real_remote_work(tmp_path, monkeypatch, operator_store_capability, exchange, workers):
    from demiflow.execution.action_driver import dataflow
    from test_checkpoint_window_sdk import separated
    from test_operator_checkpoint_remote import independent_unfused
    separated(monkeypatch, exchange)
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_unfused)
    with RunContext.start(tmp_path / 'run', limits={
            'memory_bytes': 768 << 20, 'max_scratch_bytes': 384 << 20,
            'max_state_bytes': 1 << 20, 'max_control_bytes': 16 << 20,
            'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'timeout_s': 90,
            'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192},
            execution=ExecutionConfig(workers=workers, partitions=1, worker_mode='thread')):
        assert data.range(30).select_columns(['id']).take(3) == [{'id': i} for i in range(3)]


@pytest.mark.parametrize('remote', [False, True])
def test_local_limit_does_not_close_a_shared_live_branch(tmp_path, monkeypatch, operator_store_capability, remote):
    from collections import Counter
    from demiflow.execution.action_driver import dataflow
    from test_checkpoint_window_sdk import separated
    from test_operator_checkpoint_remote import independent_unfused
    if remote:
        separated(monkeypatch, 'durable')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow',
        independent_unfused if remote else compile_operator_checkpoint_dataflow)
    with RunContext.start(tmp_path / 'run', limits={
            'memory_bytes': (1536 if remote else 768) << 20, 'max_scratch_bytes': (768 if remote else 384) << 20,
            'max_state_bytes': 1 << 20, 'max_control_bytes': (32 if remote else 16) << 20,
            'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'timeout_s': 90,
            'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192},
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread')):
        source = data.range(9)
        rows = source.limit(3).union(source).take_all(max_rows=50, max_bytes=1048576)
        assert Counter(row['id'] for row in rows) == Counter([*range(3), *range(9)])
