from dataclasses import replace
from types import SimpleNamespace

import pytest

from demiflow.execution.hosts.endpoints import LocalHostEndpoint
from demiflow.execution.contracts.dataflow import WorkerEvent
from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_checkpoint_control import case


def host_case():
    command, assignment, work, bounds = case()
    endpoint = LocalHostEndpoint.__new__(LocalHostEndpoint)
    endpoint._services = SimpleNamespace(bounds=bounds)
    endpoint._assignment = assignment
    endpoint._allocation_id, endpoint._boot_id = assignment.lease.allocation_id, assignment.lease.boot_id
    endpoint._activated = endpoint._work_started = True
    endpoint._closed_flag = endpoint._cleanup_completed = False
    endpoint._work_binding = work.work_id, command['assignment_epoch']
    endpoint._checkpoint_captures, endpoint._cuts = {}, {}
    endpoint._checkpoint_capture_sizes = {}
    endpoint._checkpoint_capture_releases = {}
    endpoint._last_checkpoint_bundle_release = frozenset()
    endpoint._last_checkpoint_release = None
    endpoint._last_completed_capture = None
    sent = []
    endpoint.send_business = sent.append
    endpoint.flush_business = lambda: None
    return endpoint, command, sent


def original_event(endpoint, command, kind, payload):
    a = endpoint._assignment
    return WorkerEvent('demiflow.dataflow_event.v4', kind, 'f' * 64, a.run_id, a.attempt,
        a.fence, a.lease.allocation_id, a.lease.boot_id, a.plan_revision, 'scope', 1,
        None, payload, command['work_id'], command['assignment_epoch'])


def test_capture_cannot_rebind_deadline_and_retirement_requires_actual_event():
    endpoint, command, sent = host_case()
    endpoint.request_capture(command)
    endpoint.request_capture(command)
    assert len(sent) == 2
    with pytest.raises(DataflowError, match='FENCED'):
        endpoint.request_capture({**command, 'deadline_ms': command['deadline_ms'] + 1})
    from demiflow.execution.contracts.checkpoint_control import decode_checkpoint_capture_command
    cut = decode_checkpoint_capture_command(command, bounds=endpoint._services.bounds).cut
    payload = dict(cut_id=cut.cut_id, capture_id=command['capture_id'])
    released = original_event(endpoint, command, 'checkpoint_released', payload)
    endpoint._work_binding = None  # Actual old capture remains allowed after business handoff.
    endpoint._check_event_identity(released)
    assert command['capture_id'] in endpoint._checkpoint_captures
    endpoint.acknowledge_checkpoint_release(released)
    assert not endpoint._checkpoint_captures
    endpoint.acknowledge_checkpoint_release(released)  # Same release is idempotent.
    with pytest.raises(DataflowError, match='FENCED'):
        endpoint._check_event_identity(replace(released, boot_id='different-birth'))


def test_frontier_targets_original_receiver_after_business_work_has_ended():
    endpoint, command, sent = host_case()
    endpoint.request_capture(command)
    capture = endpoint._checkpoint_captures[command['capture_id']]
    value = dict(kind='checkpoint_frontier', cut_id=capture.cut.cut_id, capture_id=capture.capture_id,
        work_id=capture.work_id, assignment_epoch=capture.assignment_epoch,
        output_frontier={'work_id': 'a' * 64, 'outputs': []})
    endpoint._work_binding = ('b' * 64, 8)
    endpoint.send_checkpoint_frontier(value)
    assert sent[-1] == value
    for changes in ({'work_id': 'b' * 64}, {'assignment_epoch': 8}, {'capture_id': 'd' * 64}):
        with pytest.raises(DataflowError, match='FENCED'):
            endpoint.send_checkpoint_frontier({**value, **changes})


def test_natural_completion_retires_only_its_original_unused_capture():
    from demiflow.execution.contracts.dataflow import ArtifactRef, WORK_COMPLETION_MEDIA
    from demiflow.execution.contracts.dataflow_codec import artifact_reference_fields, encode_wire, decode_wire
    from demiflow.execution.contracts.checkpoint_control import decode_checkpoint_completed
    endpoint, command, _ = host_case()
    endpoint.request_capture(command)
    capture = endpoint._checkpoint_captures[command['capture_id']]
    ref = ArtifactRef('b' * 64, 100, 'store', 'b' * 64, WORK_COMPLETION_MEDIA)
    event = original_event(endpoint, command, 'checkpoint_completed', dict(cut_id=capture.cut.cut_id,
        capture_id=capture.capture_id, completion_ref=artifact_reference_fields(ref)))
    bounds = endpoint._services.bounds
    assert decode_checkpoint_completed(decode_wire(encode_wire(event, type_name='WorkerEvent', bounds=bounds),
        type_name='WorkerEvent', bounds=bounds), bounds=bounds) == ref
    endpoint._work_binding = None
    endpoint._check_event_identity(event)
    with pytest.raises(DataflowError, match='adopted natural completion'):
        endpoint.acknowledge_completed_capture(event, completion_ref=replace(ref, digest='d' * 64))
    assert capture.capture_id in endpoint._checkpoint_captures
    endpoint.acknowledge_completed_capture(event, completion_ref=ref)
    endpoint.acknowledge_completed_capture(event, completion_ref=ref)
    assert not endpoint._checkpoint_captures and endpoint._last_checkpoint_release is None
