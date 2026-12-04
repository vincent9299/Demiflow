"""Capture wire facts never authorize another original work or physical birth."""
from dataclasses import replace

import pytest

from demiflow.execution.contracts.checkpoint_control import (
    checkpoint_capture_command, decode_checkpoint_capture_command,
    validate_checkpoint_capture_owner,
)
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.local_boundary import checkpoint_capture_key, checkpoint_storage_key
from test_runtime_v3_c import make
from test_runtime_v3_x import make_bounds
from test_work_completion_contract import completion, cut_for


def case():
    value = completion()
    cut, bounds = cut_for(value), make_bounds()
    work = cut.work_specs[value.work_id]
    assignment = make('WorkerAssignment')
    lease = replace(assignment.lease, allocation_id=value.allocation_id, boot_id=value.boot_id,
                    stage_id=work.stage_id, partition_ids=(work.partition_id,))
    assignment = replace(assignment, lease=lease, action_id=value.action_id, plan_revision=0,
                         schema='demiflow.dataflow_assignment.v7', capture_cohort=(work.partition_id,))
    capture_id = checkpoint_capture_key(checkpoint_storage_key(value.action_id, cut.cut_id),
        plan_revision=0, stage_id=work.stage_id, partition_id=work.partition_id)
    command = checkpoint_capture_command(cut, capture_id=capture_id, role='business',
        work_id=work.work_id, assignment_epoch=value.assignment_epoch,
        deadline_ms=5000, gap_binding=None, bounds=bounds)
    return command, assignment, work, bounds


def test_capture_keeps_original_cut_and_detaches_outer_command():
    command, assignment, work, bounds = case()
    decoded = decode_checkpoint_capture_command(command, bounds=bounds)
    command['deadline_ms'] = 10000
    assert decoded.deadline_ms == 5000
    assert decoded.cut == cut_for(completion())
    validate_checkpoint_capture_owner(decoded, assignment=assignment, work=work, assignment_epoch=3)


def test_capture_ack_prefix_has_closed_owner_fields_and_bounded_coordinates():
    from demiflow.execution.contracts.checkpoint_control import decode_checkpoint_receipt
    command, _, work, bounds = case()
    receipt = dict(kind='receipt', cut_id='a' * 64, capture_id=command['capture_id'],
        work_id=work.work_id, assignment_epoch=3, commit_id='b' * 64,
        next_prefix=dict(inputs=[], outputs=[], output_positions=[]))
    decoded = decode_checkpoint_receipt(receipt, bounds=bounds)
    receipt['next_prefix']['outputs'].append({'forged': True})
    assert decoded['next_prefix']['outputs'] == ()
    from demiflow.execution.contracts.dataflow import thaw_json
    valid = thaw_json(decoded)
    for invalid in ({**valid, 'extra_authority': True},
                    {key: value for key, value in valid.items() if key != 'next_prefix'},
                    {**valid, 'assignment_epoch': True},
                    {**valid, 'next_prefix': dict(inputs=[], outputs=[], output_positions=[{
                        'occurrence_id': 'terminal', 'partition_id': 'partition',
                        'output_port': 'main', 'end_output': -1}])}):
        with pytest.raises(DataflowError):
            decode_checkpoint_receipt(invalid, bounds=bounds)


def test_completed_frontier_carries_original_material_without_forging_capture():
    from demiflow.execution.contracts.checkpoint_control import decode_checkpoint_frontier_command
    from demiflow.execution.contracts.dataflow import ArtifactRef, WORK_COMPLETION_MEDIA, thaw_json
    from demiflow.execution.contracts.dataflow_codec import artifact_reference_fields
    command, _, work, bounds = case()
    ref = ArtifactRef('b' * 64, 123, 'store', 'b' * 64, WORK_COMPLETION_MEDIA)
    value = dict(kind='checkpoint_frontier', cut_id='a' * 64, capture_id=command['capture_id'],
        work_id=work.work_id, assignment_epoch=3, completion_ref=artifact_reference_fields(ref))
    assert thaw_json(decode_checkpoint_frontier_command(value, bounds=bounds)) == value
    for invalid in ({**value, 'output_frontier': dict(work_id='c' * 64, outputs=[])},
                    {**value, 'completion_ref': artifact_reference_fields(replace(ref, media_type='application/json'))},
                    {**value, 'completion_ref': artifact_reference_fields(replace(ref, size_bytes=bounds.max_state_bytes + 1))}):
        with pytest.raises(DataflowError):
            decode_checkpoint_frontier_command(invalid, bounds=bounds)


@pytest.mark.parametrize('change', [
    {'deadline_ms': True}, {'deadline_ms': 0}, {'deadline_ms': 2**63},
    {'work_id': 'f' * 64}, {'assignment_epoch': 4},
    {'role': 'checkpoint'}, {'new_authority': True},
    {'gap_binding': {}}, {'cut_wire': '{"duplicate":1,"duplicate":2}'},
])
def test_invalid_or_other_work_envelope_is_rejected(change):
    command, _, _, bounds = case()
    with pytest.raises((DataflowError, ValueError)):
        decode_checkpoint_capture_command({**command, **change}, bounds=bounds)


def test_capture_owner_and_original_purpose_are_not_transferable():
    command, assignment, work, bounds = case()
    decoded = decode_checkpoint_capture_command(command, bounds=bounds)
    for bad in (
        replace(assignment, action_id='another-action'),
        replace(assignment, lease=replace(assignment.lease, boot_id='another-birth')),
        replace(assignment, plan_revision=1),
    ):
        with pytest.raises(DataflowError, match='FENCED'):
            validate_checkpoint_capture_owner(decoded, assignment=bad, work=work, assignment_epoch=3)
    with pytest.raises(DataflowError, match='FENCED'):
        validate_checkpoint_capture_owner(replace(decoded, capture_id='0' * 64),
                                          assignment=assignment, work=work, assignment_epoch=3)


def test_capture_total_envelope_is_bounded_before_decoding_nested_cut():
    command, _, _, bounds = case()
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        decode_checkpoint_capture_command(command, bounds=replace(bounds, max_control_bytes=128))


def captured_event(**changes):
    from demiflow.execution.contracts.dataflow import WorkerEvent
    value = completion()
    payload = dict(cut_id='a' * 64, capture_id='c' * 64, boundary_digest='b' * 64,
                   output_frontier=dict(work_id=value.work_id, outputs=[]))
    payload.update(changes)
    return WorkerEvent('demiflow.dataflow_event.v4', 'checkpoint_captured', 'd' * 64,
        value.run_id, value.attempt, value.fence, value.allocation_id, value.boot_id,
        value.plan_revision, 'scope', 1, None, payload, value.work_id, value.assignment_epoch)


def test_captured_event_retains_original_work_and_wire_identity():
    from demiflow.execution.contracts.checkpoint_control import decode_checkpoint_captured
    from demiflow.execution.contracts.dataflow_codec import encode_wire, decode_wire
    event, bounds = captured_event(), make_bounds()
    saved = decode_wire(encode_wire(event, type_name='WorkerEvent', bounds=bounds),
                        type_name='WorkerEvent', bounds=bounds)
    assert saved == event
    payload = decode_checkpoint_captured(saved, bounds=bounds)
    assert payload['output_frontier']['work_id'] == event.work_id
    assert payload['output_frontier']['outputs'] == ()
    with pytest.raises(TypeError):
        payload['output_frontier']['work_id'] = 'e' * 64


@pytest.mark.parametrize('changes', [
    {'output_frontier': {'work_id': 'e' * 64, 'outputs': []}},
    {'saved': True}, {'boundary_digest': 'short'},
    {'output_frontier': {'work_id': completion().work_id, 'outputs': [], 'material': True}},
])
def test_capture_event_rejects_foreign_or_open_shapes(changes):
    with pytest.raises(DataflowError):
        captured_event(**changes)


def test_capture_event_rejects_bad_nested_outputs_and_large_envelope():
    from demiflow.execution.contracts.checkpoint_control import decode_checkpoint_captured
    event = captured_event(output_frontier={'work_id': completion().work_id, 'outputs': [{}]})
    with pytest.raises(DataflowError):
        decode_checkpoint_captured(event, bounds=make_bounds())
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        decode_checkpoint_captured(captured_event(), bounds=make_bounds(max_control_bytes=32))


def test_saved_event_checks_actual_contribution_against_original_physical_owner():
    from demiflow.execution.contracts.checkpoint_control import decode_checkpoint_saved
    from demiflow.execution.contracts.dataflow import CutContribution
    from demiflow.execution.contracts.dataflow_codec import encode_wire
    event, bounds = captured_event(), make_bounds()
    value = CutContribution(event.payload['cut_id'], completion().participant_id, event.boot_id,
        (), {}, {}, (), (), {}, False, schema='demiflow.dataflow_cut_contribution.v4',
        work_id=event.work_id, allocation_id=event.allocation_id, assignment_epoch=event.assignment_epoch)
    payload = dict(cut_id=event.payload['cut_id'], capture_id=event.payload['capture_id'],
        boundary_digest=event.payload['boundary_digest'],
        contribution_wire=encode_wire(value, type_name='CutContribution', bounds=bounds).decode())
    saved = replace(event, kind='checkpoint_saved', payload=payload)
    assert decode_checkpoint_saved(saved, bounds=bounds) == value
    for bad in (replace(saved, boot_id='other-boot'), replace(saved, allocation_id='other-allocation'),
                replace(saved, assignment_epoch=4)):
        with pytest.raises(DataflowError, match='FENCED'):
            decode_checkpoint_saved(bad, bounds=bounds)


def test_gap_frontier_command_keeps_producer_and_receiver_identity_separate():
    from demiflow.execution.contracts.checkpoint_control import decode_checkpoint_frontier_command
    value = dict(kind='checkpoint_frontier', cut_id='a' * 64, capture_id='b' * 64,
        work_id='c' * 64, assignment_epoch=2, output_frontier={'work_id': 'd' * 64, 'outputs': []})
    decoded = decode_checkpoint_frontier_command(value, bounds=make_bounds())
    assert decoded['work_id'] == 'c' * 64 and decoded['output_frontier']['work_id'] == 'd' * 64
    value['output_frontier']['work_id'] = 'e' * 64
    assert decoded['output_frontier']['work_id'] == 'd' * 64
    for changes in ({'assignment_epoch': 0}, {'kind': 'resume'}, {'deadline_ms': 5000}, {'cut_id': 'bad'}):
        with pytest.raises(DataflowError):
            decode_checkpoint_frontier_command({**value, **changes}, bounds=make_bounds())


def test_release_event_requires_exact_capture_and_no_business_result():
    from demiflow.execution.contracts.checkpoint_control import decode_checkpoint_released
    original = captured_event()
    payload = {key: original.payload[key] for key in ('cut_id', 'capture_id')}
    released = replace(original, kind='checkpoint_released', payload=payload)
    assert dict(decode_checkpoint_released(released, bounds=make_bounds())) == payload
    with pytest.raises(DataflowError):
        replace(released, payload={**payload, 'result': 'success'})


def test_business_capture_requires_original_cohort_and_current_work_epoch():
    command, assignment, work, bounds = case()
    decoded = decode_checkpoint_capture_command(command, bounds=bounds)
    for changed in (replace(assignment, capture_cohort=()),
                    replace(assignment, capture_cohort=('another-partition',)),
                    replace(assignment, schema='demiflow.dataflow_assignment.v5', capture_cohort=())):
        with pytest.raises(DataflowError, match='deployed cohort'):
            validate_checkpoint_capture_owner(decoded, assignment=changed, work=work, assignment_epoch=3)
    with pytest.raises(DataflowError, match='original physical or logical'):
        validate_checkpoint_capture_owner(decoded, assignment=assignment, work=work, assignment_epoch=4)
    with pytest.raises(DataflowError, match='original physical or logical'):
        validate_checkpoint_capture_owner(decoded,
            assignment=replace(assignment, lease=replace(assignment.lease, boot_id='new-birth')),
            work=work, assignment_epoch=3)
