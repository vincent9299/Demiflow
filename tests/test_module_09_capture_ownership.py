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
    command = NS(role='business', work_id='completed', cut=NS(schema=CUT_SCHEMA,
                                         handoff_completions={'completed': object()}))
    monkeypatch.setattr(checkpoint_control, 'decode_checkpoint_capture_command',
                        lambda value, *, bounds: command)
    worker = DataflowWorkerExecutor.__new__(DataflowWorkerExecutor)
    worker._physical = None  # Historical completed-chunk capture boundary.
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
        gaps=(success,), terminal_blocks=None, finite_blocks=(('same', success),), source_captures=(), closed_roots=set())
    with pytest.raises(RuntimeError, match='remains held'):
        SnapshotHandle.close_roots(handle)
    assert calls == ['failed', 'success']
    SnapshotHandle.close_roots(handle)
    SnapshotHandle.close_roots(handle)
    assert calls == ['failed', 'success', 'failed']


def test_partial_capture_preserves_primary_failure_and_original_failed_roots(monkeypatch):
    from demiflow.execution.worker import snapshot
    calls = []
    class Root:
        retained_bytes = 128
        fail = True
        def close(self):
            calls.append('failed')
            if self.fail:
                raise RuntimeError('release pending')
    failed = Root()
    successful = NS(retained_bytes=32, close=lambda: calls.append('success'))
    runner, primary = NS(), ValueError('invalid original capture')
    def capture(owner, command, *, deadline, captures):
        calls.append('capture')
        captures.extend((failed, successful, successful))
        raise primary
    monkeypatch.setattr(snapshot, '_capture_snapshot', capture)
    with pytest.raises(ValueError) as error:
        snapshot.capture_snapshot(runner, object(), deadline=1)
    assert error.value is primary and 'cleanup remains pending' in primary.__notes__[0]
    assert calls == ['capture', 'failed', 'success']
    assert runner._capture_cleanup_roots == [failed]
    # A second request cannot construct a new image while the original failed
    # release still owns memory. Successful independent roots are not retried.
    with pytest.raises(RuntimeError, match='release pending'):
        snapshot.capture_snapshot(runner, object(), deadline=1)
    assert calls == ['capture', 'failed', 'success', 'failed']
    failed.fail = False
    snapshot.close_capture_cleanup_roots(runner)
    assert runner._capture_cleanup_roots == []


def test_runner_exit_keeps_failed_capture_and_closes_business_roots_once():
    from test_module_09_direct_fixture import direct_runner
    runner, worker, release, _, closed = direct_runner()
    runner._dirty_metrics = set()
    release.set()
    worker.join(1)
    attempts = []
    class Root:
        retained_bytes = 128
        def close(self):
            attempts.append(True)
            if len(attempts) == 1:
                raise RuntimeError('original capture release pending')
    root = Root()
    runner._capture_cleanup_roots = [root]
    with pytest.raises(RuntimeError, match='capture release pending'):
        runner.close()
    assert runner._capture_cleanup_roots == [root]
    assert not getattr(runner, '_closed_locally', False) and closed == [True, True]
    runner.close()
    assert runner._capture_cleanup_roots == [] and runner._closed_locally
    assert attempts == [True, True] and closed == [True, True]


def test_source_material_keeps_original_logical_facts_and_shared_cut_ceiling(monkeypatch):
    from test_chunk_contract import chunk
    from test_transport_contracts import peer
    from test_runtime_v3_x import make_bounds
    from demiflow.execution.contracts.dataflow import ArtifactRef, TransferBlock
    from demiflow.execution.worker import chunk_snapshot
    from demiflow.execution.exchange import gap_capture
    block = TransferBlock('demiflow.transfer_block.v1', 'e' * 64, 2, 64,
                          None, peer(None, format='record_frames'))
    original = chunk(input_ref=block, encoded_bytes=64)
    root = ArtifactRef('f' * 64, 128, 'run', 'f' * 64, 'application/octet-stream')
    handle = NS(physical=NS(checkpoint_storage_bytes=512), services=NS(bounds=make_bounds()), frame_call=object())
    held, records, seen = object(), object(), []
    def borrowed(value, **kw):
        assert value is held and kw['row_count'] == original.row_count
        return records
    def save(value, **kw):
        assert value is records
        seen.append(kw)
        return root, 2, 128
    monkeypatch.setattr(gap_capture, 'borrowed_records', borrowed)
    monkeypatch.setattr(chunk_snapshot, 'save_records', save)
    capture = chunk_snapshot.CapturedSourceRetained((original,), (held,), 64)
    result, = chunk_snapshot.persist_source_retained(capture, handle=handle)
    assert seen == [dict(rows=2, logical_bytes=64, handle=handle, maximum_frame_bytes=512)]
    assert result.encoded_bytes == 128 and original.encoded_bytes == 64
    assert result.start_cursor == original.start_cursor and result.end_cursor == original.end_cursor
    assert result.input_ref is root and original.input_ref is block
    for invalid in (None, True, 0, -1, 2**63):
        handle.physical.checkpoint_storage_bytes = invalid
        with pytest.raises(DataflowError, match='original checkpoint storage grant'):
            chunk_snapshot.persist_source_retained(capture, handle=handle)
    assert len(seen) == 1
