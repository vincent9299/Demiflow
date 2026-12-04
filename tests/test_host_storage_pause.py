"""Pause cleanup keeps its original connection even after natural work exit."""
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.hosts.checkpoint_storage import StoragePauseRoute
from test_host_checkpoint_capture import host_case, original_event
from test_checkpoint_storage_control import facts


def case():
    endpoint, work, sent = host_case()
    endpoint._checkpoint_storage_route = StoragePauseRoute(endpoint._services.bounds)
    command = dict(kind='checkpoint_storage_pause', pause_id='a' * 64,
        work_id=work['work_id'], assignment_epoch=work['assignment_epoch'],
        expected_revision=1, confirmed_commit_id='b' * 64, deadline_ms=5000)
    return endpoint, command, sent


def test_wrong_owner_unsolicited_resume_and_changed_pause_are_rejected():
    endpoint, command, sent = case()
    with pytest.raises(DataflowError, match='current work'):
        endpoint.request_checkpoint_storage({**command, 'assignment_epoch': 99})
    with pytest.raises(DataflowError, match='no original physical pause'):
        endpoint.request_checkpoint_storage({**command, 'kind': 'checkpoint_storage_resume'})
    endpoint.request_checkpoint_storage(command)
    endpoint.request_checkpoint_storage(command)
    assert len(sent) == 2
    for change in ({'deadline_ms': 5001}, {'pause_id': 'f' * 64}, {'expected_revision': 2}):
        with pytest.raises(DataflowError, match='original owner or deadline'):
            endpoint.request_checkpoint_storage({**command, **change})
    resumed = original_event(endpoint, command, 'checkpoint_storage_resumed', facts())
    with pytest.raises(DataflowError, match='without its original resume'):
        endpoint._check_event_identity(resumed)


def test_same_physical_store_can_resume_original_pause_after_natural_work_exit():
    endpoint, command, _ = case()
    endpoint.request_checkpoint_storage(command)
    paused = original_event(endpoint, command, 'checkpoint_storage_quiesced', facts())
    endpoint._check_event_identity(paused)
    with pytest.raises(DataflowError, match='allocation/attempt'):
        endpoint._check_event_identity(replace(paused, boot_id='wrong-birth', payload=facts()))
    endpoint._work_binding = None
    resume = {**command, 'kind': 'checkpoint_storage_resume', 'deadline_ms': 2000}
    endpoint.request_checkpoint_storage(resume)
    wrong = original_event(endpoint, command, 'checkpoint_storage_resumed',
        {**facts(), 'lease_identity': [2, 812, 34, 99, 'b' * 32]})
    with pytest.raises(DataflowError, match='different physical object'):
        endpoint.acknowledge_checkpoint_storage_resumed(wrong)
    resumed = original_event(endpoint, command, 'checkpoint_storage_resumed', facts())
    endpoint.acknowledge_checkpoint_storage_resumed(resumed)
    endpoint.acknowledge_checkpoint_storage_resumed(resumed)
    endpoint.request_checkpoint_storage(resume)  # Lost receipt may repeat the same cleanup.
    with pytest.raises(DataflowError, match='cannot be reopened'):
        endpoint.request_checkpoint_storage(command)
    endpoint.request_checkpoint_storage({**command, 'pause_id': 'e' * 64,
        'work_id': None, 'assignment_epoch': None})
    with pytest.raises(DataflowError, match='no matching original pause'):
        endpoint._check_event_identity(paused)
