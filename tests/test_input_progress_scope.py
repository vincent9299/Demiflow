"""Only actual callback/stall consumers enable attempt-local input counting."""
from dataclasses import replace
import json

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow_codec import encode_wire, decode_wire, validate_dataflow_record
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.run_context import ExecutionConfig, RunContext
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from test_runtime_v3_c import make


def test_deployment_flag_has_an_explicit_version_and_cannot_change_old_shape():
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    assignment = make('WorkerAssignment', schema='demiflow.dataflow_assignment.v8', track_input_progress=True)
    raw = encode_wire(assignment, type_name='WorkerAssignment', bounds=bounds)
    assert decode_wire(raw, type_name='WorkerAssignment', bounds=bounds) == assignment
    with pytest.raises(DataflowError, match='v8'):
        replace(assignment, schema='demiflow.dataflow_assignment.v7')
    payload = json.loads(raw)['payload']
    for invalid in (0, 1, None, 'true'):
        with pytest.raises(DataflowError):
            validate_dataflow_record(dict(payload, track_input_progress=invalid),
                                     type_name='WorkerAssignment', bounds=bounds)
    old = replace(assignment, schema='demiflow.dataflow_assignment.v7', track_input_progress=False)
    old_raw = encode_wire(old, type_name='WorkerAssignment', bounds=bounds)
    assert 'track_input_progress' not in json.loads(old_raw)['payload']
    assert not decode_wire(old_raw, type_name='WorkerAssignment', bounds=bounds).track_input_progress


@pytest.mark.parametrize('worker_mode', ['thread', 'process'])
def test_real_input_count_is_optional_and_does_not_enter_computation_identity(tmp_path, monkeypatch, worker_mode):
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    events = []
    original = DataflowExecution._handle_event
    def capture(execution, event):
        result = original(execution, event)
        if event.kind == 'progress':
            events.append(dict(event.payload['metrics']))
        return result
    monkeypatch.setattr(DataflowExecution, '_handle_event', capture)
    identities = []
    for enabled in (False, True):
        events.clear()
        observed = []
        with RunContext.start(tmp_path / str(enabled), execution=ExecutionConfig(worker_mode=worker_mode)) as run:
            result = data.range(5).run(on_drain=observed.append if enabled else None)
            assert result.committed_output_rows == 5
            seal = run.journal.source_binding('action-1-dataflow-sealed')
            identities.append((seal['dag_id'], seal['plan_id']))
        assert events
        assert all((v['rows_input'] is not None) == enabled for v in events)
        if enabled:
            stats, = observed
            assert stats.emitted == 5
            assert all(stage['input_scope'] == 'attempt' for stage in stats.stages.values())
            assert max(stage['in'] for stage in stats.stages.values()) == 5
        else:
            assert not observed
    assert identities[0] == identities[1]
