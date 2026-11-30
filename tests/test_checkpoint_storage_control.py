"""Pause values carry physical observations, never an unverified cleanup flag."""
from dataclasses import replace

import pytest

from demiflow.execution.contracts.checkpoint_storage_control import (
    decode_checkpoint_storage_command, decode_checkpoint_storage_event,
    decode_checkpoint_storage_facts, decode_store_lease_identity,
)
from demiflow.execution.contracts.dataflow import WorkerEvent, thaw_json
from demiflow.execution.contracts.dataflow_codec import encode_wire, decode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_runtime_v3_x import make_bounds


def facts():
    return dict(pause_id='a' * 64, store_id='store',
        lease_identity=[2, 812, 34, 56, 'b' * 32],
        staging=[dict(reservation_id='c' * 64, device=17, inode=23)])


@pytest.mark.parametrize('work', [None, 'd' * 64])
@pytest.mark.parametrize('kind', ['checkpoint_storage_quiesced', 'checkpoint_storage_resumed'])
def test_original_worker_event_preserves_active_or_idle_identity(kind, work):
    bounds = make_bounds()
    event = WorkerEvent('demiflow.dataflow_event.v4' if work else 'demiflow.dataflow_event.v3',
        kind, 'e' * 64, 'run', 1, 'fence', 'allocation', 'boot', 0, 'scope', 1,
        None, facts(), work, 2 if work else None)
    copied = decode_wire(encode_wire(event, type_name='WorkerEvent', bounds=bounds),
                         type_name='WorkerEvent', bounds=bounds)
    assert copied == event
    assert thaw_json(decode_checkpoint_storage_event(copied, bounds=bounds)) == facts()


@pytest.mark.parametrize('bad', [
    {'quiesced': True},
    {'lease_identity': [True, 2]},
    {'lease_identity': [2, 812, 34, 56, 'not-original-nonce']},
    {'staging': [dict(reservation_id='c' * 64, device=17, inode=23, path='/tmp/arbitrary')]},
    {'staging': [dict(reservation_id='c' * 64, device=17, inode=True)]},
    {'staging': [dict(reservation_id='c' * 64, device=17, inode=23)] * 2},
])
def test_no_synthetic_flags_paths_or_ambiguous_staging(bad):
    with pytest.raises(DataflowError):
        decode_checkpoint_storage_facts({**facts(), **bad}, bounds=make_bounds())


def test_pause_commands_keep_original_generation_and_paired_work_owner():
    command = dict(kind='checkpoint_storage_pause', pause_id='a' * 64,
        work_id='b' * 64, assignment_epoch=3, expected_revision=1,
        confirmed_commit_id='c' * 64, deadline_ms=5000)
    bounds = make_bounds()
    assert thaw_json(decode_checkpoint_storage_command(command, bounds=bounds)) == command
    assert decode_checkpoint_storage_command({**command, 'kind': 'checkpoint_storage_resume',
        'work_id': None, 'assignment_epoch': None}, bounds=bounds)['work_id'] is None
    for change in ({'work_id': None}, {'assignment_epoch': None}, {'deadline_ms': 0},
                   {'expected_revision': False}, {'confirmed_commit_id': ''}, {'allow_unknown': True}):
        with pytest.raises(DataflowError):
            decode_checkpoint_storage_command({**command, **change}, bounds=bounds)
    assert decode_store_lease_identity([1, 2]) == (1, 2)
    with pytest.raises(DataflowError):
        decode_checkpoint_storage_facts(facts(), bounds=replace(bounds, max_control_bytes=32))
