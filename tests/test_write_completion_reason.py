"""Early terminal demand is not proof of a write operator's true input EOI."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import time
from pathlib import Path

import lance
import pyarrow as pa
import pytest

from demiflow import data
from demiflow.lance.model import LanceWriteSpec
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.pipeline.execution_config import ExecutionConfig


def slow_source(row, trace):
    with open(trace, 'a') as stream:
        stream.write(str(row['id']) + '\n')
    time.sleep(.02)
    return row


def test_early_limit_reuses_confirmed_write_prefix_without_inventing_finish(tmp_path, monkeypatch):
    from demiflow.execution.outputs.write_operator import GraphWriteService
    from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id, decode_wire
    from demiflow.execution.action_driver.dataflow import DataflowExecution

    target = LanceWriteSpec(str(tmp_path / 'rows.lance'), mode='create', schema=pa.schema([('id', pa.int64())]))
    trace = tmp_path / 'source.calls'
    reasons = []
    original = GraphWriteService.verify_completed
    def observed(self, image, **kwargs):
        for batch in self._batches.values():
            work = compute_whole_work_id(self.action.action_id, self.execution._physical.plan_revision,
                                          batch.stage.stage_id, batch.stage.partitions[0])
            ref = image.completed_work.get(work)
            if ref is not None:
                completion = decode_wire(b''.join(self.store.read(ref, max_bytes=self.bounds.max_control_bytes)),
                    type_name='WorkCompletion', bounds=self.bounds)
                reasons.append(completion.completion_reason)
        return original(self, image, **kwargs)
    monkeypatch.setattr(GraphWriteService, 'verify_completed', observed)
    def execute():
        with _local_execution(workers=4, worker_mode='thread', batch_rows=1):
            return data.range(1000).map(slow_source, fn_kwargs={'trace': str(trace)}).write(
                target, mode='create', commit_scope='batch').limit(1).take_all(max_rows=1, max_bytes=65536)
    with pytest.raises(OSError, match='after confirmed prefix'):
        with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(batch_rows=1)) as run:
            reference = run.ref
            assert execute() == [{'id': 0}]
            raise OSError('after confirmed prefix')
    assert 'terminal_satisfied' in reasons
    original_calls, version = trace.read_bytes(), lance.dataset(target.uri).version
    assert 0 < len(original_calls.splitlines()) < 1000
    from test_stream_checkpoint_contract import native_scopes
    scopes = native_scopes(run.journal)
    assert scopes and not any(declaration['batch']['finish'] for _, declaration in scopes)
    original_facts = {key: run.journal.execution_commits(key) for key, _ in scopes}
    def forbidden(*args, **kwargs):
        pytest.fail('Cold read of an acknowledged prefix started business work')
    monkeypatch.setattr(DataflowExecution, '_prepare_launch', forbidden)
    monkeypatch.setattr(GraphWriteService, 'request', forbidden)
    with RunContext.resume(reference):
        assert execute() == [{'id': 0}]
    assert trace.read_bytes() == original_calls and lance.dataset(target.uri).version == version
    assert {key: run.journal.execution_commits(key) for key, _ in scopes} == original_facts
