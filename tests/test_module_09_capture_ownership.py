"""Completed context is read-only at active Worker capture, never another save."""
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor


def test_active_capture_preserves_completed_context_without_borrowing_or_saving_it(monkeypatch):
    from demiflow.execution.worker import snapshot, chunk_completed_capture
    completion = object()
    command = NS(cut=NS(handoff_completions={'completed-work': completion}))
    handle = NS(command=command, chunk_progress={'read_position': 0}, completed_handles=())
    def captured(runner, actual, *, deadline, captures):
        assert actual is command
        return handle
    monkeypatch.setattr(snapshot, '_capture_snapshot', captured)
    monkeypatch.setattr(chunk_completed_capture, 'attach_completed',
                        lambda *a, **kw: pytest.fail('active Worker duplicated completed save'))
    result = snapshot.capture_snapshot(NS(), command, deadline=1)
    assert result is handle and result.completed_handles == ()
    assert result.command.cut.handoff_completions['completed-work'] is completion


def test_completed_chunk_cannot_reopen_a_worker_business_capture(monkeypatch):
    from demiflow.execution.contracts import checkpoint_control
    from demiflow.execution.contracts.chunk_checkpoint import CUT_SCHEMA
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    bounds = resolve_runtime_policy({}, {}, provider='local')[1]
    command = NS(work_id='completed', cut=NS(schema=CUT_SCHEMA,
                                         handoff_completions={'completed': object()}))
    monkeypatch.setattr(checkpoint_control, 'decode_checkpoint_capture_command',
                        lambda value, *, bounds: command)
    worker = DataflowWorkerExecutor.__new__(DataflowWorkerExecutor)
    worker._instance_services = NS(bounds=bounds)
    worker._request_completed_material_capture = lambda *a: pytest.fail('opened second saver')
    with pytest.raises(DataflowError, match='admitted driver save slot'):
        worker._request_checkpoint_capture({})
