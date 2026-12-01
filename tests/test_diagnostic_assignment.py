"""Diagnostic choices reach deployments without entering sealed computation."""
import json
from dataclasses import replace

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow_codec import encode_wire, decode_wire, validate_dataflow_record
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.run_context import ExecutionConfig, RunContext
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from test_runtime_v3_c import make


def test_assignment_v6_roundtrips_current_diagnostics_and_rejects_malformed_selection():
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    assignment = make('WorkerAssignment', schema='demiflow.dataflow_assignment.v6',
        diagnostics=(('callback_timing', .5),), diagnostic_buffer_bytes=65536)
    raw = encode_wire(assignment, type_name='WorkerAssignment', bounds=bounds)
    restored = decode_wire(raw, type_name='WorkerAssignment', bounds=bounds)
    assert restored == assignment
    with pytest.raises(DataflowError, match='v6'):
        replace(assignment, schema='demiflow.dataflow_assignment.v5')
    for fields in ({'diagnostic_buffer_bytes': True}, {'diagnostics': [['unknown', .5]]},
                   {'diagnostics': [], 'diagnostic_buffer_bytes': 1}, {'diagnostics': 'wrong'}):
        payload = dict(json.loads(raw)['payload'], **fields)
        with pytest.raises(DataflowError):
            validate_dataflow_record(payload, type_name='WorkerAssignment', bounds=bounds)


def test_current_job_config_reaches_real_worker_without_changing_durable_identity(tmp_path, monkeypatch):
    from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
    seen = []
    original = DataflowWorkerExecutor._validate_assignment
    def capture(worker, assignment):
        seen.append((assignment.diagnostics, assignment.diagnostic_buffer_bytes, assignment.schema))
        return original(worker, assignment)
    monkeypatch.setattr(DataflowWorkerExecutor, '_validate_assignment', capture)
    base = ExecutionConfig(workers=2, worker_mode='thread')
    config = replace(base, diagnostics=(('callback_timing', .5),), diagnostic_buffer_bytes=65536)
    assert config.durable_value() == base.durable_value()
    with RunContext.start(tmp_path / 'run', execution=config):
        assert data.range(2).take_all(max_rows=2, max_bytes=65536) == [{'id': 0}, {'id': 1}]
    assert seen and all(item == (config.diagnostics, 65536, 'demiflow.dataflow_assignment.v6') for item in seen)
