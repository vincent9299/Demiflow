"""Completed context is read-only at active Worker capture, never another save."""
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor


def test_active_capture_preserves_completed_context_without_borrowing_or_saving_it(monkeypatch):
    from demiflow.execution.worker import snapshot
    completion = object()
    command = NS(cut=NS(handoff_completions={'completed-work': completion}))
    handle = NS(command=command, chunk_progress={'read_position': 0})
    def captured(runner, actual, *, deadline, captures):
        assert actual is command
        return handle
    monkeypatch.setattr(snapshot, '_capture_snapshot', captured)
    result = snapshot.capture_snapshot(NS(), command, deadline=1)
    assert result is handle and not hasattr(result, 'completed_handles')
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
    assert not hasattr(worker, '_request_completed_material_capture')
    with pytest.raises(DataflowError, match='admitted driver save slot'):
        worker._request_checkpoint_capture({})


def test_natural_memory_completion_notifies_same_capture_without_starting_worker_save():
    from dataclasses import replace
    from test_runtime_v3_c import make
    from test_chunk_contract import done, work, policy
    from test_runtime_v3_x import make_bounds
    from demiflow.execution.contracts.checkpoint_control import decode_checkpoint_completed
    from demiflow.execution.contracts.dataflow_codec import wire_digest, encode_wire, decode_wire
    from demiflow.execution.contracts.recovery_contract import identity
    bounds, original, completion = make_bounds(), work(), done()
    lease = replace(make('WorkerLease'), allocation_id=completion.allocation_id, boot_id=completion.boot_id,
                    stage_id=original.stage_id, partition_ids=(original.partition_id,))
    assignment = make('WorkerAssignment', lease=lease, bounds=bounds, **{key: getattr(completion, key)
        for key in ('run_id', 'action_id', 'attempt', 'fence', 'plan_id', 'plan_revision')})
    notices = []
    worker = DataflowWorkerExecutor(services=NS(bounds=bounds, assignment=assignment, store=NS()),
                                  mailbox=NS(send=notices.append))
    worker.assignment = assignment
    worker._physical = NS(chunk_policies={original.chunk.domain_id: policy()})
    command = NS(capture_id=identity('capture'), cut=NS(cut_id=identity('cut')),
                 assignment_epoch=completion.assignment_epoch)
    worker._checkpoint_completion_waiter = command, original
    worker._publish_checkpoint_work_completion((original, completion.assignment_epoch), completion)
    assert worker._checkpoint_handle is None and worker._checkpoint_saver is None
    assert worker._checkpoint_completion_waiter is None
    assert worker._checkpoint_completed == (command, original, completion)
    assert len(notices) == 1 and notices[0].schema == 'demiflow.dataflow_event.v6'
    notice = notices[0]
    assert notice.work_id == original.work_id and notice.assignment_epoch == completion.assignment_epoch
    assert decode_checkpoint_completed(notice, bounds=bounds) == wire_digest(completion, 'WorkCompletion', bounds)
    wire = encode_wire(notice, type_name='WorkerEvent', bounds=bounds)
    assert b'demiflow.runtime_wire.v8' in wire
    assert decode_wire(wire, type_name='WorkerEvent', bounds=bounds) == notice
    worker._emit_checkpoint_completed(command, original, completion)
    assert notices[1].payload == notice.payload  # Retry retains the same immutable result.
    with pytest.raises(DataflowError, match='original physical work'):
        worker._emit_checkpoint_completed(command, original, replace(completion, boot_id='other-boot'))
    assert len(notices) == 2


def test_capture_cleanup_retries_failed_root_without_releasing_aliases_twice():
    from types import SimpleNamespace
    from demiflow.execution.worker.snapshot import SnapshotHandle
    calls = []
    class Root:
        def __init__(self, name, fail=False):
            self.name, self.fail = name, fail
        def close(self):
            calls.append(self.name)
            if self.fail:
                self.fail = False
                raise RuntimeError('original root remains held')
    failed, success = Root('failed', True), Root('success')
    handle = SimpleNamespace(chunk_input=failed, chunk_output=success, chunk_retained=success,
        gaps=(success,), terminal_blocks=None, finite_blocks=(('same', success),), closed_roots=set())
    with pytest.raises(RuntimeError, match='remains held'):
        SnapshotHandle.close_roots(handle)
    assert calls == ['failed', 'success']
    SnapshotHandle.close_roots(handle)
    SnapshotHandle.close_roots(handle)
    assert calls == ['failed', 'success', 'failed']
