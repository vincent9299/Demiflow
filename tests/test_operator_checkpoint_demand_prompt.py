"""Withdrawn native calls keep unfinished membership distinct from completion."""
import json
import threading
from contextlib import nullcontext
import pytest

from demiflow import data
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.operator_llm.parser import parse_prompt_pack
from test_map_prompt_async import PACK, server
from test_operator_checkpoint_execution import operator_store_capability


@pytest.mark.parametrize('recover', [False, True])
def test_take_does_not_reclassify_cancelled_native_input_as_completed(
        tmp_path, monkeypatch, server, operator_store_capability, recover):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.kernels.concurrent_calls import ConcurrentCalls
    from test_checkpoint_window_sdk import separated
    from test_operator_checkpoint_remote import independent_unfused
    separated(monkeypatch, 'ephemeral')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_unfused)
    release, stopped = threading.Event(), []
    def respond(body, index):
        item = json.loads(next(message['content'] for message in body['messages'] if message['role'] == 'user'))
        if item == 0:
            assert release.wait(45), 'Original pending call never received the directed stop'
        return {'result': str(item)}
    server['respond'] = respond
    original = ConcurrentCalls.stop_output
    def stop(calls):
        tokens = calls.pending_input_tokens()
        if tokens:
            stopped.extend(tokens)
        try:
            return original(calls)
        finally:
            release.set()  # The real owner must finish cleanup; no timeout bypass.
    monkeypatch.setattr(ConcurrentCalls, 'stop_output', stop)
    from demiflow.execution.checkpoint.operator_control import OperatorCheckpointControl
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    dispatch, interrupted = OperatorCheckpointControl.dispatch, []
    def interrupt(control, request, **kwargs):
        if interrupted:
            raise RuntimeError('injected lost final prompt save reply')
        # Lose the actual reply after either save-and-confirm or a later
        # confirmation request has durably adopted the original candidate.
        result = dispatch(control, request, **kwargs)
        if result['status'] == 'confirmed':
            ledger, candidate_id = control.ledger, result['candidate_id']
            with ledger.journal._connection() as db:
                row = db.execute('SELECT head FROM runtime_operator_checkpoints WHERE head_candidate_id=?',
                                 (candidate_id,)).fetchone()
            head = None if row is None else json.loads(row[0])
            if (head is not None and head['completion'] is not None
                    and any(item['pending'] for item in head['inputs'])):
                interrupted.append(head)
                raise RuntimeError('injected lost final prompt save reply')
        return result
    if recover:
        monkeypatch.setattr(OperatorCheckpointControl, 'dispatch', interrupt)
    execution = ExecutionConfig(workers=3, partitions=1, worker_mode='thread')
    def pipeline():
        return data.from_items([{'item': i} for i in range(6)]).map_prompt(
            'enrich', config=parse_prompt_pack(PACK), inputs={'payload': 'item'}, output='answer',
            concurrency=2, node_concurrency=2, max_requests=12,
            options={'trust_env': False, 'timeout_s': 50, 'max_request_bytes': 8192,
                     'max_response_bytes': 8192, 'max_event_bytes': 8192}).take(1)
    try:
        expected = pytest.raises(RuntimeError, match='injected lost final prompt save reply') if recover else nullcontext()
        with expected, RunContext.start(tmp_path / 'run', limits={
                'memory_bytes': 1536 << 20, 'max_scratch_bytes': 768 << 20,
                'max_state_bytes': 1 << 20, 'max_control_bytes': 32 << 20,
                'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'max_requests': 12, 'timeout_s': 60,
                'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192},
                execution=execution) as run:
            reference = run.ref
            rows = pipeline()
            assert rows == [{'item': 1, 'answer': '1'}]
            with run.journal._connection() as db:
                heads = [json.loads(row[0]) for row in db.execute(
                    "SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL")]
            transform, = [head for head in heads if 'kernel' in head['state_refs']]
            assert not any(start <= 0 < end for item in transform['inputs'] for start, end in item['completed'])
            assert any(start <= 0 < end for item in transform['inputs'] for start, end in item['pending'])
            assert transform['completion']['reason'] == 'demand_satisfied'
        assert any(ordinal == 0 for _, ordinal in stopped)
        if recover:
            assert interrupted
            finalizer = getattr(run, '_drain_finalizer', None)
            if finalizer is not None:
                finalizer.join(timeout=10)
                assert not finalizer.is_alive()
            assert run._lease is None
            sent = len(server['requests'])
            monkeypatch.setattr(OperatorCheckpointControl, 'dispatch', dispatch)
            def forbidden(*args, **kwargs):
                raise AssertionError('Independent resume recompiled the current graph')
            monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
            with RunContext.resume(reference, execution=execution):
                assert pipeline() == [{'item': 1, 'answer': '1'}]
            assert len(server['requests']) == sent
    finally:
        release.set()
