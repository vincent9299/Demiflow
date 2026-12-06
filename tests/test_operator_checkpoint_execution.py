"""Execute explicit independent plans through actual original SDK services."""
from demiflow import data
from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
import pytest


@pytest.mark.parametrize('worker_mode,count', [('thread', 0), ('thread', 3), ('process', 19)])
def test_original_worker_runs_and_publishes_without_a_global_cut(tmp_path, monkeypatch, worker_mode, count):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    def forbidden(*args, **kwargs):
        raise AssertionError('Independent execution requested a global cut')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    with pytest.raises(RuntimeError, match='interrupt after confirmed action'), RunContext.start(tmp_path / 'run', limits={
            'max_scratch_bytes': 128 << 20, 'max_state_bytes': 1 << 20, 'max_control_bytes': 8 << 20,
            'max_row_bytes': 4096, 'max_batch_bytes': 4096, 'timeout_s': 60,
            'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192},
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode=worker_mode)) as run:
        rows = data.range(count).select_columns(['id']).take_all(max_rows=100, max_bytes=1048576)
        assert rows == [{'id': index} for index in range(count)]
        facts = run.journal.execution_commits('action-1')
        assert len(facts) == 1 and facts[0]['status'] == 'acked'
        with run.journal._connection() as db:
            heads = db.execute("SELECT status,json_extract(head,'$.completion.reason') FROM runtime_operator_checkpoints").fetchall()
        assert heads == [('idle', 'input_exhausted')] * 3
        reference = run.ref
        raise RuntimeError('interrupt after confirmed action')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    with RunContext.resume(reference, execution=ExecutionConfig(workers=1, partitions=1, worker_mode=worker_mode)) as run:
        assert data.range(count).select_columns(['id']).take_all(max_rows=100, max_bytes=1048576) == rows
        assert len(run.journal.execution_commits('action-1')) == 1


def test_interruption_retires_only_exited_candidates_and_keeps_confirmed_heads(tmp_path, monkeypatch):
    from demiflow.execution.action_driver import dataflow
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    original = dataflow.DataflowExecution._pump_once
    observed = []
    def interrupt(execution, **kwargs):
        result = original(execution, **kwargs)
        with execution._action.context.journal._connection() as db:
            saved = db.execute("SELECT head_version FROM runtime_operator_checkpoints WHERE "
                "json_extract(unit,'$.scope_kind')='source' AND head IS NOT NULL "
                "AND json_extract(head,'$.completion') IS NULL "
                "AND json_extract(head,'$.source_cursor.next_sequence')>0 LIMIT 1").fetchone()
        if saved is not None:
            observed.append(execution)
            raise RuntimeError('interrupt after independent source confirmation')
        return result
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
    with pytest.raises(RuntimeError, match='interrupt after independent source confirmation'):
        with RunContext.start(tmp_path / 'run', limits={
                'max_scratch_bytes': 128 << 20, 'max_state_bytes': 1 << 20, 'max_control_bytes': 8 << 20,
                'max_row_bytes': 4096, 'max_batch_bytes': 4096, 'timeout_s': 60,
                'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192},
                execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread')):
            data.range(30).select_columns(['id']).take_all(max_rows=100, max_bytes=1048576)
    assert len(observed) == 1
    execution = observed[0]
    assert execution._control_physically_closed, "\n".join(getattr(execution._failure, "__notes__", ()))
    with execution._action.context.journal._connection() as db:
        assert db.execute('SELECT count(*) FROM runtime_operator_checkpoints WHERE candidate_id IS NOT NULL').fetchone() == (0,)
        assert db.execute('SELECT count(*) FROM runtime_operator_checkpoints WHERE head IS NOT NULL').fetchone()[0] > 0
        assert db.execute('SELECT count(*) FROM runtime_commits').fetchone() == (0,)
