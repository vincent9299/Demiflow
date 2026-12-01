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


def test_completed_journal_view_rejects_every_other_command_before_transport():
    from test_runtime_v3_c import make
    w = work()
    lease = replace(make('WorkerLease'), stage_id=w.stage_id, partition_ids=(w.partition_id,))
    root = WorkerJournalClient(transport=object(), lease=lease, bounds=make_bounds(), action_id='action-1')
    root._active_work = ('f' * 64, 9)  # Actual newer work stays untouched.
    view = root.capture_completed_work(w, assignment_epoch=3, checkpoint_id='a' * 64, capture_id='b' * 64)
    assert root._active_work == ('f' * 64, 9) and view._work_closed
    for kind in ('check_grant', 'read_configuration', 'effect', 'native_request', 'execution_demand',
                 'execution_share_return', 'request_share_return', 'metrics', 'native_batch'):
        with pytest.raises(DataflowError, match='only admits'):
            view._request(kind, 'e' * 64, {})
    for command in (ArtifactCommand('d' * 64, 'begin_staging', None, 'run', 1),
            ArtifactCommand('d' * 64, 'inspect', chunk().input_ref, 'run', 0),
            ArtifactCommand('d' * 64, 'begin_staging', None, 'run', 1,
                            checkpoint_id='a' * 64, checkpoint_capture_id='c' * 64)):
        with pytest.raises(DataflowError, match='only admits'):
            view.artifact(command)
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
    first, second = work(), work(chunk(1))
    a = endpoint._assignment
    values = {w.work_id: done(w.chunk, allocation_id=a.lease.allocation_id,
        boot_id=a.lease.boot_id, assignment_epoch=epoch) for w, epoch in ((first, 3), (second, 4))}
    request = cut(first, second, handoff_completions=values, work_assignments={key:
        (value.allocation_id, value.boot_id, value.assignment_epoch) for key, value in values.items()})
    key = checkpoint_capture_key(checkpoint_storage_key('action-1', request.cut_id),
        plan_revision=0, stage_id=first.stage_id, partition_id=first.partition_id)
    command = checkpoint_capture_command(request, capture_id=key, role='business', work_id=first.work_id,
        assignment_epoch=3, deadline_ms=5000, gap_binding=None, bounds=make_bounds())
    endpoint._checkpoint_captures[key] = decode_checkpoint_capture_command(command, bounds=make_bounds())
    endpoint._checkpoint_capture_sizes[key] = len(str(command))
    endpoint._checkpoint_capture_releases[key] = set()
    return endpoint, command, first, second


def test_capture_route_requires_every_original_members_real_release():
    from test_host_checkpoint_capture import original_event
    endpoint, command, first, second = bundle_host()
    request = endpoint._checkpoint_captures[command['capture_id']].cut
    payload = dict(cut_id=request.cut_id, capture_id=command['capture_id'])
    first_release = original_event(endpoint, command, 'checkpoint_released', payload)
    second_release = replace(first_release, work_id=second.work_id, assignment_epoch=4)
    endpoint.acknowledge_checkpoint_release(first_release)
    assert command['capture_id'] in endpoint._checkpoint_captures
    endpoint.acknowledge_checkpoint_release(first_release)
    assert endpoint._checkpoint_capture_releases[command['capture_id']] == {first.work_id}
    for changed in (replace(second_release, assignment_epoch=3),
                    replace(second_release, work_id=work(chunk(2)).work_id),
                    replace(second_release, work_id='e' * 64),
                    replace(second_release, boot_id='other-unit'), replace(second_release, fence='other-fence')):
        with pytest.raises(DataflowError, match='FENCED'):
            endpoint.acknowledge_checkpoint_release(changed)
    endpoint.acknowledge_checkpoint_release(second_release)
    assert not endpoint._checkpoint_captures and not endpoint._checkpoint_capture_releases
    endpoint.acknowledge_checkpoint_release(first_release)
    endpoint.acknowledge_checkpoint_release(second_release)
