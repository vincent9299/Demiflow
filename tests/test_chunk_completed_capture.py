"""Completed-material permission is distinct from both live work and recovery."""
from dataclasses import replace
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow import ArtifactCommand
from demiflow.execution.contracts.dataflow_codec import wire_digest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.checkpoint_control import checkpoint_capture_command, decode_checkpoint_capture_command
from demiflow.execution.contracts.chunk_boundary import completed_identity
from demiflow.execution.contracts.local_boundary import checkpoint_capture_key, checkpoint_storage_key
from demiflow.execution.worker.runtime import WorkerJournalClient
from test_chunk_contract import work, chunk, done
from test_chunk_cut_contract import cut
from test_runtime_v3_x import make_bounds


def test_completed_worker_save_authority_is_retired_before_any_transport():
    from test_runtime_v3_c import make
    from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
    from demiflow.execution.contracts import checkpoint_control
    w = work()
    lease = replace(make('WorkerLease'), stage_id=w.stage_id, partition_ids=(w.partition_id,))
    root = WorkerJournalClient(transport=object(), lease=lease, bounds=make_bounds(), action_id='action-1')
    root._active_work = ('f' * 64, 9)
    assert not hasattr(root, 'capture_completed_work')
    assert not hasattr(DataflowWorkerExecutor, '_request_completed_material_capture')
    assert not root._pending and root._active_work == ('f' * 64, 9)


def test_completed_digest_is_bound_to_original_completion_not_active_progress():
    from test_chunk_local_boundary import state, local, BOUNDS
    from demiflow.execution.contracts import local_boundary
    value = state()
    value.update(completed_digest=completed_identity(work(), done(), bounds=BOUNDS),
                 input_cursor=None, processed_input=None, input_origins=[])
    local_boundary.encode_local_boundary(local(value), bounds=BOUNDS)
    for changed in (replace(done(), assignment_epoch=4), replace(done(), completion_reason='terminal_satisfied')):
        assert completed_identity(work(), changed, bounds=BOUNDS) != value['completed_digest']
    with pytest.raises(DataflowError, match='original independent work'):
        completed_identity(work(chunk(1)), done(), bounds=BOUNDS)
    for cursor in ({'member_index': 0, 'frame_position': 1}, {'member_index': 0, 'frame_position': 0}):
        with pytest.raises(DataflowError, match='active input progress'):
            local_boundary.encode_local_boundary(local(dict(value, processed_input=cursor)), bounds=BOUNDS)
    forged = local(value)
    forged['state_ids'] = ['a' * 64]
    with pytest.raises(DataflowError, match='fabricate active'):
        local_boundary.encode_local_boundary(forged, bounds=BOUNDS)


def bundle_host():
    from test_host_checkpoint_capture import host_case
    endpoint, _, _ = host_case()
    # Original host fixture's protocol scope, not a new capture permission.
    endpoint._scope_id = 'scope'
    endpoint._capture_confirmations = {}
    first, second = work(), work(chunk(1))
    a = endpoint._assignment
    values = {w.work_id: done(w.chunk, allocation_id=a.lease.allocation_id,
        boot_id=a.lease.boot_id, assignment_epoch=epoch) for w, epoch in ((first, 3), (second, 4))}
    request = cut(first, second, handoff_completions={second.work_id: values[second.work_id]}, work_assignments={key:
        (value.allocation_id, value.boot_id, value.assignment_epoch) for key, value in values.items()})
    key = checkpoint_capture_key(checkpoint_storage_key('action-1', request.cut_id),
        plan_revision=0, stage_id=first.stage_id, partition_id=first.partition_id)
    command = checkpoint_capture_command(request, capture_id=key, role='business', work_id=first.work_id,
        assignment_epoch=3, deadline_ms=5000, gap_binding=None, bounds=make_bounds())
    endpoint._checkpoint_captures[key] = decode_checkpoint_capture_command(command, bounds=make_bounds())
    endpoint._checkpoint_capture_sizes[key] = len(str(command))
    endpoint._checkpoint_capture_releases[key] = set()
    return endpoint, command, first, second


def test_active_route_release_does_not_wait_for_driver_owned_completed_context():
    from test_host_checkpoint_capture import original_event
    endpoint, command, first, second = bundle_host()
    request = endpoint._checkpoint_captures[command['capture_id']].cut
    payload = dict(cut_id=request.cut_id, capture_id=command['capture_id'])
    first_release = replace(original_event(endpoint, command, 'checkpoint_released', payload),
                            controller_epoch=endpoint._assignment.attempt)
    second_release = replace(first_release, work_id=second.work_id, assignment_epoch=4)
    for changed in (second_release, replace(first_release, assignment_epoch=4),
                    replace(second_release, work_id=work(chunk(2)).work_id),
                    replace(second_release, work_id='e' * 64),
                    replace(second_release, boot_id='other-unit'), replace(second_release, fence='other-fence')):
        with pytest.raises(DataflowError, match='FENCED'):
            endpoint.acknowledge_checkpoint_release(changed)
    endpoint.acknowledge_checkpoint_release(first_release)
    assert not endpoint._checkpoint_captures and not endpoint._checkpoint_capture_releases
    endpoint.acknowledge_checkpoint_release(first_release)
    assert second.work_id in request.handoff_completions
