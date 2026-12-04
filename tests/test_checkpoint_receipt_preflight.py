"""The actual complete receipt is admitted before ACK on every host carrier."""
from copy import deepcopy
from dataclasses import replace
from types import SimpleNamespace

import pytest

from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.contracts.checkpoint_control import decode_checkpoint_capture_command
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError, document, identity
from demiflow.execution.hosts.endpoints import _EndpointBase, LocalHostEndpoint, NativeHostEndpoint
from demiflow.execution.hosts.thread import ThreadHostEndpoint
from demiflow.execution.hosts.ray_endpoints import RayHostEndpoint
from test_checkpoint_control import case


def endpoint_for(capture, allocation, boot, bounds, cls=_EndpointBase):
    endpoint = cls.__new__(cls)
    endpoint._allocation_id, endpoint._boot_id = allocation, boot
    endpoint._cuts, endpoint._checkpoint_captures = {}, {capture.capture_id: capture}
    endpoint._services = SimpleNamespace(bounds=bounds)
    endpoint._activity_generation = 11
    endpoint._business_batch = None
    endpoint._work_binding = None
    return endpoint


def receipt_driver(coordinator, registration, value):
    """Use actual 03/08 preflight for tests which directly own a 13 candidate."""
    driver = DataflowExecution.__new__(DataflowExecution)
    driver._physical, driver._action, driver._checkpoint = (
        coordinator._physical, coordinator._action, coordinator)
    capture = SimpleNamespace(capture_id=registration.capture_id, cut=registration.request,
        work_id=value.work_id, assignment_epoch=value.assignment_epoch)
    endpoint = endpoint_for(capture, value.allocation_id, value.boot_id, coordinator._physical.bounds)
    driver._publication_receipt_targets = ((endpoint, value, registration.capture_id),)
    driver._restored_window_frontiers = {}
    return driver


@pytest.mark.parametrize('cls', [LocalHostEndpoint, NativeHostEndpoint, ThreadHostEndpoint, RayHostEndpoint])
def test_host_preflight_and_send_share_exact_complete_frame_without_consuming_capture(cls, monkeypatch):
    command, assignment, work, bounds = case()
    capture = decode_checkpoint_capture_command(command, bounds=bounds)
    endpoint = endpoint_for(capture, assignment.lease.allocation_id, assignment.lease.boot_id, bounds, cls)
    receipt = dict(kind='receipt', capture_id=capture.capture_id, cut_id=capture.cut.cut_id,
        work_id=work.work_id, assignment_epoch=capture.assignment_epoch, commit_id=identity('ack'),
        next_prefix=dict(inputs=[], outputs=[], output_positions=[]),
        restored_output_holds=dict(restore_cut_id=identity('old'), sequence=2,
                                   outputs={identity('edge'): dict(rows=3, deliveries=1)}))
    before = deepcopy(receipt)
    frame = endpoint.preflight_receipt(receipt)
    assert frame == document(dict(type='dataflow_command', command=receipt))
    assert receipt == before and endpoint._checkpoint_captures == {capture.capture_id: capture}
    assert endpoint._activity_generation == 11 and not endpoint._cuts
    sent = []
    if cls is ThreadHostEndpoint:
        endpoint._activated = True
        host = SimpleNamespace(assigned=lambda: True, receive=lambda command: sent.append(command))
        endpoint._connector = SimpleNamespace(_host=lambda allocation: host)
    else:
        endpoint._send_business_frames = lambda frames, **kwargs: sent.extend(frames)
    endpoint.send_business(receipt)
    assert sent == ([receipt] if cls is ThreadHostEndpoint else [(receipt, frame)])
    assert endpoint._activity_generation == 11
    with pytest.raises(DataflowError, match='original worker cut'):
        endpoint.preflight_receipt(dict(receipt, capture_id=identity('other')))
    # The command fits exactly; its actual outer carrier does not. Admitting
    # just next_prefix or just the business command would miss this failure.
    from demiflow.execution.hosts import worker_bootstrap
    monkeypatch.setattr(worker_bootstrap, '_MAX_CONTROL_BYTES', len(document(receipt)))
    with pytest.raises(RecoveryContractError, match='byte budget'):
        endpoint.preflight_receipt(receipt)
    assert endpoint._checkpoint_captures == {capture.capture_id: capture}
    assert endpoint._activity_generation == 11


def test_original_coordinator_preflights_full_receipt_before_ack_and_uses_same_confirmed_projection(tmp_path):
    from test_checkpoint_saved_boundary import saved_boundary
    from test_runtime_v3_d import make_adapter, SINK_ID
    with saved_boundary(tmp_path, rows=({'value': 4},)) as (
            coordinator, registration, captured, saved, value, store, service):
        coordinator.observe_captured(captured)
        coordinator.contribute_saved(registration.capture_id, value, event=saved)
        driver = receipt_driver(coordinator, registration, value)
        seen = []
        def admit(image, proof):
            facts = service._journal.execution_commits(service._action.action_id)
            assert not any(fact['status'] == 'acked' for fact in facts)
            driver._preflight_publication_receipts(image, proof)
            seen.append(driver._publication_receipt(image, value,
                capture_id=registration.capture_id, proof=proof))
        image = coordinator.commit(value.cut_id, sinks={SINK_ID:
            make_adapter(service._action, coordinator._physical, store)}, preflight_receipts=admit)
        assert service._journal.execution_commit(image.commit_id)['status'] == 'acked'
        assert seen == [driver._publication_receipt(image, value, capture_id=registration.capture_id)]


@pytest.mark.parametrize('failure', ['missing', 'carrier'])
def test_missing_or_failed_preflight_never_publishes_original_ack(tmp_path, failure, monkeypatch):
    from test_checkpoint_saved_boundary import saved_boundary
    from test_runtime_v3_d import make_adapter, SINK_ID
    with saved_boundary(tmp_path) as (coordinator, registration, captured, saved, value, store, service):
        coordinator.observe_captured(captured)
        coordinator.contribute_saved(registration.capture_id, value, event=saved)
        driver = receipt_driver(coordinator, registration, value)
        endpoint = driver._publication_receipt_targets[0][0]
        def reject(image, proof):
            command = driver._publication_receipt(image, value,
                capture_id=registration.capture_id, proof=proof)
            from demiflow.execution.hosts import worker_bootstrap
            monkeypatch.setattr(worker_bootstrap, '_MAX_CONTROL_BYTES', len(document(command)))
            driver._preflight_publication_receipts(image, proof)
        with pytest.raises(DataflowError, match='preflight' if failure == 'missing' else 'byte budget'):
            coordinator.commit(value.cut_id, sinks={SINK_ID:
                make_adapter(service._action, coordinator._physical, store)},
                preflight_receipts=None if failure == 'missing' else reject)
        assert not any(fact['status'] == 'acked' for fact in
                       service._journal.execution_commits(service._action.action_id))
        assert coordinator._last_image is None
