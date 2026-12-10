"""Independent pending-call recovery through the original native HTTP owner."""
import json
import threading
import uuid

import pytest

from demiflow import data
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.operator_llm.parser import parse_prompt_pack
from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
from test_map_prompt_async import PACK, server
from test_operator_checkpoint_execution import operator_store_capability
from test_checkpoint_window_sdk import separated


@pytest.mark.parametrize(('mode', 'durability'), [
    ('thread', 'ephemeral'), ('thread', 'durable'), ('process', 'ephemeral'), ('process', 'durable'),
])
def test_out_of_order_prompt_restores_pending_input_and_preserves_confirmed_answer(
        tmp_path, monkeypatch, server, operator_store_capability, mode, durability):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    separated(monkeypatch, durability)
    def forbidden(*args, **kwargs):
        raise AssertionError('Independent model capture requested a global cut')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    release, calls, saved = threading.Event(), [], []
    def respond(body, index):
        item = json.loads(next(message['content'] for message in body['messages'] if message['role'] == 'user'))
        answer = uuid.uuid4().hex
        calls.append((item, answer))
        if item == 0 and not release.wait(60):
            raise AssertionError('Independent model progress never confirmed while neighbor was pending')
        return {'result': answer}
    server['respond'] = respond
    def pipeline():
        return data.from_items([{'item': i} for i in range(6)]).map_prompt(
            'enrich', config=parse_prompt_pack(PACK), inputs={'payload': 'item'}, output='answer',
            concurrency=2, node_concurrency=2, max_requests=12,
            options={'trust_env': False, 'timeout_s': 70, 'max_request_bytes': 8192,
                     'max_response_bytes': 8192, 'max_event_bytes': 8192})
    original = dataflow.DataflowExecution._pump_once
    def interrupt(execution, **kwargs):
        result = original(execution, **kwargs)
        with execution._action.context.journal._connection() as db:
            head = db.execute("SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL "
                "AND (json_extract(head,'$.state_refs.kernel') IS NOT NULL OR json_extract(head,'$.kernel') IS NOT NULL) "
                "AND json_array_length(head,'$.inputs[0].completed')>0 "
                "AND json_array_length(head,'$.inputs[0].pending')>0 LIMIT 1").fetchone()
        if head:
            assert len(execution._physical.stages) == 3
            expected = 'durable_incremental' if durability == 'durable' else 'memory_incremental'
            assert {spec.mode for spec in execution._physical.exchanges} == {expected}
            saved.append(json.loads(head[0]))
            release.set()  # Let the real HTTP owner exit during normal stop cleanup.
            raise RuntimeError('interrupt with independently confirmed pending prompt')
        return result
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
    try:
        with pytest.raises(RuntimeError, match='independently confirmed pending prompt') as interrupted:
            with RunContext.start(tmp_path / 'run', limits={
                    'memory_bytes': 768 << 20, 'max_scratch_bytes': 256 << 20, 'max_state_bytes': 1 << 20,
                    'max_control_bytes': 16 << 20, 'max_row_bytes': 4096, 'max_batch_bytes': 8192,
                    'max_requests': 12, 'timeout_s': 90,
                    'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192},
                    execution=ExecutionConfig(workers=3, partitions=1, worker_mode=mode)) as run:
                reference = run.ref
                pipeline().take_all(max_rows=10, max_bytes=1048576)
    finally:
        release.set()
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(10)
    assert run._lease is None, getattr(interrupted.value, '__notes__', ())
    assert len(saved) == 1 and server['peak'] == 2
    assert any(start == 0 and end >= 1 for start, end in saved[0]['inputs'][0]['pending'])
    confirmed = {index for start, end in saved[0]['inputs'][0]['completed'] for index in range(start, end)}
    assert 1 in confirmed and 0 not in confirmed
    originals = {index: answer for index, answer in calls if index in confirmed}
    assert len(originals) == len(confirmed)
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', original)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    with RunContext.resume(reference,
            execution=ExecutionConfig(workers=3, partitions=1, worker_mode=mode)) as run:
        rows = pipeline().take_all(max_rows=10, max_bytes=1048576)
        # Admission precedes HTTP send; an interrupted reserved call is not
        # refunded merely because the server did not observe its outcome.
        assert len(server['requests']) <= run.journal.budget_consumed('requests') <= 12
    assert sorted(row['item'] for row in rows) == list(range(6))
    for index, original_answer in originals.items():
        assert [answer for item, answer in calls if item == index] == [original_answer]
        assert next(row['answer'] for row in rows if row['item'] == index) == original_answer
