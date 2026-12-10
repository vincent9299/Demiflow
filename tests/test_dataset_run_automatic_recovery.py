"""Actual worker loss continues the same run once, under original recovery."""
import json
from pathlib import Path
import pickle

import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.contracts.dataflow_errors import DataflowError, _WorkerConnectionLost
from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution.pipeline.run_context import RunContext
from test_dataset_run_entry import independent, operator_store_capability


@pytest.mark.parametrize('repeated,managed,stopped', [
    (False, False, False), (True, False, False), (False, True, False), (False, False, True)])
def test_real_process_loss_keeps_confirmed_answers_and_limits_continuation(
        tmp_path, monkeypatch, independent, repeated, managed, stopped, execution=None, lose_worker=None):
    from demiflow.execution.action_driver import dataflow
    from test_operator_checkpoint_state import hold_source_after

    audit = str(tmp_path / 'calls.jsonl')
    def paid(row):
        import json
        import uuid
        result = dict(id=row['id'], answer=uuid.uuid4().hex)
        with open(audit, 'a') as out:
            out.write(json.dumps(result) + '\n')
        return result
    def flow():
        return data.from_items([dict(id=i) for i in range(8)]).map(paid)
    release = hold_source_after(monkeypatch, 2, max_grant_rows=2)
    pump, deaths, confirmed, killed = dataflow.DataflowExecution._pump_once, [], [], []
    def kill_after_confirmation(owner, **kwargs):
        result = pump(owner, **kwargs)
        attempt = owner._action.context.attempt
        if attempt in deaths or deaths and not repeated:
            return result
        occurrence, = [node.occurrence_id for node in owner._graph.nodes if node.kernel.kind == 'MapOp']
        with owner._action.context.journal._connection() as db:
            row = db.execute("SELECT head FROM runtime_operator_checkpoints WHERE "
                "json_extract(head,'$.candidate.unit.occurrence_id')=? AND "
                "json_extract(head,'$.inputs[0].completed[0][1]')>0 AND "
                "json_extract(head,'$.completion') IS NULL", (occurrence,)).fetchone()
        if row:
            confirmed.append(json.loads(row[0]))
            endpoint, = owner._endpoints.values()
            if lose_worker is None:
                process = endpoint._provider._spawned[endpoint._allocation_id]
                process.kill()
                assert process.wait(5) == -9
            else:
                lose_worker(endpoint)
            killed.append(endpoint)
            deaths.append(attempt)
            if stopped:
                (tmp_path / 'stop').touch()
            release()
        return result
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', kill_after_confirmation)
    cfg = execution or ExecutionConfig(workers=1, partitions=1, worker_mode='process')
    if managed:
        with pytest.raises(_WorkerConnectionLost) as caught:
            with RunContext.start(tmp_path/'run', execution=cfg):
                flow().run()
    elif repeated or stopped:
        from demiflow.services.request_limits import ServiceStopped
        with pytest.raises(ServiceStopped if stopped else _WorkerConnectionLost) as caught:
            flow().run(directory=tmp_path/'run', execution=cfg, stop_file=tmp_path/'stop')
    else:
        result = flow().run(directory=tmp_path/'run', execution=cfg)
        assert result.committed_output_rows == 8
        assert result.run_ref.directory == str(tmp_path/'run')
    journal = RunJournal(tmp_path/'run')
    assert deaths == ([1, 2] if repeated else [1])
    assert all(endpoint._receive_buffers_retired for endpoint in killed)
    assert all(not endpoint._cleanup_completed for endpoint in killed)
    assert journal.execution_status()['attempt'] == (1 if managed or stopped else 2)
    calls = [json.loads(line) for line in Path(audit).read_text().splitlines()]
    for start, end in confirmed[0]['inputs'][0]['completed']:
        for index in range(start, end):
            assert len([value for value in calls if value['id'] == index]) == 1
    if not repeated and not managed and not stopped:
        assert sorted(value['id'] for value in calls) == list(range(8))
        assert journal.execution_status()['status'] == 'succeeded'
        assert journal.recovery_identity()['run_id'] == result.run_ref.run_id
    elif not managed:
        assert caught.value.run_ref.run_id == journal.recovery_identity()['run_id']


def test_unknown_business_outcome_is_never_automatically_reinvoked(tmp_path, independent):
    def unknown(row):
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        raise DataflowError('UNKNOWN_EFFECT', 'original paid outcome unknown')
    with pytest.raises(DataflowError, match='original paid outcome unknown') as caught:
        data.range(1).map(unknown).run(directory=tmp_path/'run',
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode='process'))
    assert type(caught.value) is DataflowError and not caught.value.retryable
    assert RunJournal(caught.value.run_ref.directory).execution_status()['attempt'] == 1


def test_transport_marker_is_local_and_never_makes_a_command_retryable():
    from demiflow.execution.contracts.dataflow_failures import failure_payload, restore_failure
    original = _WorkerConnectionLost('original worker closed')
    assert original.code == 'UNKNOWN_EFFECT' and not original.retryable
    for restored in (pickle.loads(pickle.dumps(original)), restore_failure(failure_payload(original))):
        assert type(restored) is DataflowError
        assert restored.code == 'UNKNOWN_EFFECT' and not restored.retryable


def test_automatic_admission_rejects_changed_original_state_before_new_attempt(tmp_path):
    with pytest.raises(RuntimeError, match='original failure'):
        with RunContext.start(tmp_path/'run') as run:
            reference = run.ref
            raise RuntimeError('original failure')
    state = RunJournal(reference.directory).execution_status()
    with pytest.raises(RecoveryContractError, match='changed before automatic continuation'):
        with RunContext.resume(reference, _expected_state=(state['attempt'], state['revision'] + 1, 'failed')):
            pytest.fail('changed state entered a new attempt')
    assert RunJournal(reference.directory).execution_status() == state
