"""Actual SDK Worker storage handoff on an original confirmed generation."""
from demiflow.execution.pipeline.execution_config import ExecutionConfig
import pytest

from demiflow import data
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.action_driver.checkpoint_storage import StoragePauseRound
from demiflow.execution.pipeline.run_context import RunContext
from test_checkpoint_automatic_capture import LIMITS, pipeline


@pytest.mark.parametrize('worker_mode', ['thread', 'process'])
def test_active_worker_yields_and_reacquires_original_store_without_losing_rows(tmp_path, monkeypatch, worker_mode):
    continued = DataflowExecution._continue_after_cut
    handle = DataflowExecution._handle_event
    rounds, observations = [], []

    def pause_once(execution):
        continued(execution)
        if not rounds:
            assert execution._physical.checkpoint_storage_bytes is not None
            generation = execution._action.context.journal.recovery_generation(execution._action.action_id)
            assert generation and execution._publication_future is None
            assert execution._capture_round is None and execution._cut is None
            pause = StoragePauseRound(execution, generation)
            assert pause.bindings and all(binding[2] is not None for binding in pause.bindings)
            rounds.append(pause)
            execution._storage_pause_round = pause
            pause.dispatch_pause()

    def observe(execution, event):
        result = handle(execution, event)
        if event.kind in {'checkpoint_storage_quiesced', 'checkpoint_storage_resumed'}:
            observations.append(event)
        return result

    monkeypatch.setattr(DataflowExecution, '_continue_after_cut', pause_once)
    monkeypatch.setattr(DataflowExecution, '_handle_event', observe)
    # This test enters the reserved-plan reclamation path. The shared capture
    # fixture's 64 MiB deliberately admits no P with its 32 MiB control lane;
    # use a funded original plan, without changing either execution deadline.
    limits = {**LIMITS, 'max_scratch_bytes': 512 << 20}
    with RunContext.start(tmp_path / 'run', limits=limits,
            execution=ExecutionConfig(worker_mode=worker_mode, workers=1, partitions=1)):
        assert pipeline(32).take_all(max_rows=32, max_bytes=65536) == [{'id': i} for i in range(32)]
    assert len(rounds) == 1
    pause = rounds[0]
    assert pause.complete and not pause.invalidated and pause.failure is None
    assert pause.result is not None and pause.result['blocked'] is None
    assert pause.quiesced == pause.resumed == pause.commands.keys()
    for allocation in pause.commands:
        events = [event for event in observations if event.allocation_id == allocation]
        assert [event.kind for event in events] == ['checkpoint_storage_quiesced', 'checkpoint_storage_resumed']
        assert events[0].payload['lease_identity'] == events[1].payload['lease_identity']
        assert events[0].work_id == events[1].work_id == pause.commands[allocation]['work_id']
