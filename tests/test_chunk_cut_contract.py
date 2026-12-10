"""C5 uses explicit typed cut versions without granting capture or commit rights."""
import json
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow import (
    ArtifactRef, CutRequest, CutContribution, RecoveryImage, DrainedDomainOutput,
    WORK_COMPLETION_MEDIA,
)
from demiflow.execution.contracts.chunk_checkpoint import (
    CUT_SCHEMA, CONTRIBUTION_SCHEMA, IMAGE_SCHEMA, participant,
)
from demiflow.execution.contracts.dataflow_codec import (
    encode_wire, decode_wire, decode_wire_document, recovery_image_roots,
)
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.local_boundary import LOCAL_BOUNDARY_MEDIA_V2
from test_chunk_contract import chunk, work, done, frontier
from test_runtime_v3_x import make_bounds


def cut(*works, **changes):
    values = dict(schema=CUT_SCHEMA, cut_id='d' * 64, sequence=1,
        plan_revision=0, route_epoch=0, final=False,
        participants=tuple(participant(item) for item in works),
        work_specs={item.work_id: item for item in works},
        work_assignments={item.work_id: ('allocation', 'boot', index + 1)
                          for index, item in enumerate(works)},
        chunk_frontiers={}, handoff_completions={})
    return CutRequest(**dict(values, **changes))


def image():
    original = work()
    f = frontier()
    request = cut(original, chunk_frontiers={f.domain_id: f})
    ref = ArtifactRef('e' * 64, 10, 'run', 'e' * 64, LOCAL_BOUNDARY_MEDIA_V2)
    value = CutContribution(cut_id=request.cut_id, participant_id=participant(original),
        boot_id='boot', sources=(original.chunk.start_cursor,), operator_states={},
        channels={}, buffers=(), effects=(), sinks={}, final=False,
        schema=CONTRIBUTION_SCHEMA, work_id=original.work_id, allocation_id='allocation',
        assignment_epoch=1, chunk=original.chunk, completion_ref=None, local_boundary_ref=ref)
    return RecoveryImage(commit_id='f' * 64, cut=request, contributions=(value,),
        confirmed_sinks={}, source_vector=(original.chunk.start_cursor,), schema=IMAGE_SCHEMA,
        completed_work={}, chunk_frontiers=request.chunk_frontiers,
        resume_work_ids=(original.work_id,), material_roots=(original.chunk.input_ref, ref),
        evidence_refs=(), drained_outputs=())


def test_two_original_works_in_one_logical_unit_have_distinct_participants():
    first, second = work(), work(chunk(1))
    value = cut(first, second)
    assert first.stage_id == second.stage_id and first.partition_id == second.partition_id
    assert len(set(value.participants)) == 2
    raw = encode_wire(value, type_name='CutRequest', bounds=make_bounds())
    assert decode_wire(raw, type_name='CutRequest', bounds=make_bounds()) == value
    assert json.loads(raw)['schema'] == 'demiflow.runtime_wire.v6'
    for version in (3, 4, 5):
        payload = json.loads(raw)
        payload['schema'] = f'demiflow.runtime_wire.v{version}'
        with pytest.raises(DataflowError, match='wire schema'):
            decode_wire_document(payload, type_name='CutRequest', bounds=make_bounds())
    with pytest.raises(DataflowError, match='participants differ'):
        replace(value, participants=(value.participants[0],))
    with pytest.raises(DataflowError):
        replace(value, schema='demiflow.dataflow_cut_request.v4')


def test_finished_runtime_handoff_is_typed_and_detached_but_not_material():
    completed = done()
    values = {completed.work_id: completed}
    value = cut(handoff_completions=values)
    values.clear()
    assert value.handoff_completions[completed.work_id] == completed
    raw = encode_wire(value, type_name='CutRequest', bounds=make_bounds())
    assert decode_wire(raw, type_name='CutRequest', bounds=make_bounds()) == value
    payload = json.loads(raw)
    payload['payload']['handoff_completions'][completed.work_id]['payload']['assignment_epoch'] = 0
    with pytest.raises(DataflowError):
        decode_wire_document(payload, type_name='CutRequest', bounds=make_bounds())
    with pytest.raises(DataflowError, match='typed'):
        cut(handoff_completions={completed.work_id: {'success': True}})
    with pytest.raises(DataflowError, match='original work'):
        cut(handoff_completions={'e' * 64: completed})
    with pytest.raises(DataflowError, match='frontier or completion'):
        cut()


def test_reliable_nonempty_image_keeps_input_and_own_boundary_roles():
    value = image()
    assert value.resume_work_ids and value.cut.work_specs
    raw = encode_wire(value, type_name='RecoveryImage', bounds=make_bounds())
    assert json.loads(raw)['schema'] == 'demiflow.runtime_wire.v6'
    assert decode_wire(raw, type_name='RecoveryImage', bounds=make_bounds()) == value
    assert recovery_image_roots(value, bounds=make_bounds()) == (value.material_roots, ())
    for missing in value.material_roots:
        with pytest.raises(DataflowError, match='missing required'):
            replace(value, material_roots=tuple(ref for ref in value.material_roots if ref != missing))
    with pytest.raises(DataflowError, match='resumable'):
        replace(value, resume_work_ids=())
    with pytest.raises(DataflowError, match='frontier differs'):
        replace(value, chunk_frontiers={})
    with pytest.raises(DataflowError):
        replace(value, schema='demiflow.dataflow_recovery_image.v5')


def test_memory_runtime_cut_is_not_a_recovery_projection():
    from test_transport_contracts import peer
    from demiflow.execution.contracts.transport import TransferBlock
    block = TransferBlock('demiflow.transfer_block.v1', 'e' * 64, 2, 64,
                          None, peer(None, format='record_frames'))
    member = work(chunk(input_ref=block, encoded_bytes=64))
    request = cut(member)
    assert decode_wire(encode_wire(request, type_name='CutRequest', bounds=make_bounds()),
                       type_name='CutRequest', bounds=make_bounds()) == request
    value = image()
    with pytest.raises(DataflowError, match='reliable material'):
        replace(value, cut=request, chunk_frontiers={})
    f = frontier(completed={done().work_id: done()})
    with pytest.raises(DataflowError, match='projected'):
        replace(value, cut=replace(value.cut, chunk_frontiers={f.domain_id: f}),
                chunk_frontiers={f.domain_id: f})


def test_drained_output_is_same_cut_range_material_without_fake_work():
    f = frontier()
    request = cut(chunk_frontiers={f.domain_id: f})
    data = ArtifactRef('7' * 64, 50, 'run', '7' * 64, 'application/x-demiflow-sink-manifest-v4')
    original = chunk()
    drained = DrainedDomainOutput('demiflow.drained_domain_output.v1', request.cut_id,
        f.domain_id, 'sink', {'b' * 64: original.start_cursor}, {'b' * 64: original.end_cursor},
        data, 1, 15, 'prefix')
    value = RecoveryImage(commit_id='f' * 64, cut=request, contributions=(), confirmed_sinks={},
        source_vector=(original.end_cursor,), schema=IMAGE_SCHEMA,
        chunk_frontiers=request.chunk_frontiers, drained_outputs=(drained,), material_roots=(data,))
    assert decode_wire(encode_wire(value, type_name='RecoveryImage', bounds=make_bounds()),
                       type_name='RecoveryImage', bounds=make_bounds()) == value
    assert not value.contributions and not value.resume_work_ids
    with pytest.raises(DataflowError, match='original cut'):
        replace(value, drained_outputs=(replace(drained, cut_id='8' * 64),))
    with pytest.raises(DataflowError, match='unique and canonical'):
        replace(value, drained_outputs=(drained, drained))


def test_partial_or_completed_contribution_cannot_conflate_evidence():
    value = image().contributions[0]
    with pytest.raises(DataflowError, match='actual captured boundary'):
        replace(value, local_boundary_ref=None)
    ref = ArtifactRef('8' * 64, 4, 'run', '8' * 64, WORK_COMPLETION_MEDIA)
    with pytest.raises(DataflowError, match='no completion substitute'):
        replace(value, completion_ref=ref)
    completed = replace(value, completion_ref=ref, local_boundary_ref=None)
    assert decode_wire(encode_wire(completed, type_name='CutContribution', bounds=make_bounds()),
                       type_name='CutContribution', bounds=make_bounds()) == completed


def test_chunk_completion_stays_in_original_frontier_without_whole_history_index():
    original = done()
    ref = ArtifactRef('8' * 64, 40, 'run', '8' * 64, WORK_COMPLETION_MEDIA)
    f = frontier(completed={original.work_id: ref})
    request = cut(chunk_frontiers={f.domain_id: f})
    value = RecoveryImage(commit_id='f' * 64, cut=request, contributions=(),
        confirmed_sinks={}, source_vector=f.source_cursors, schema=IMAGE_SCHEMA,
        chunk_frontiers=request.chunk_frontiers, completed_work={}, evidence_refs=(ref,))
    assert value.completed_work == {}
    assert value.chunk_frontiers[f.domain_id].completed == {original.work_id: ref}
    assert decode_wire(encode_wire(value, type_name='RecoveryImage', bounds=make_bounds()),
                       type_name='RecoveryImage', bounds=make_bounds()) == value
    with pytest.raises(DataflowError, match='only original whole-work'):
        replace(value, completed_work={original.work_id: ref})
    with pytest.raises(DataflowError, match='missing or unrelated'):
        replace(value, evidence_refs=())


def test_only_current_completed_chunk_can_keep_its_original_v3_boundary():
    from demiflow.execution.contracts.local_boundary import LOCAL_BOUNDARY_MEDIA_V3
    value = image().contributions[0]
    boundary = replace(value.local_boundary_ref, media_type=LOCAL_BOUNDARY_MEDIA_V3)
    completion = ArtifactRef('8' * 64, 4, 'run', '8' * 64, WORK_COMPLETION_MEDIA)
    current = replace(value, completion_ref=completion, local_boundary_ref=boundary)
    assert decode_wire(encode_wire(current, type_name='CutContribution', bounds=make_bounds()),
                       type_name='CutContribution', bounds=make_bounds()) == current
    for changes in ({'chunk': None}, {'schema': 'demiflow.dataflow_cut_contribution.v5'},
                    {'schema': 'demiflow.dataflow_cut_contribution.v4'},
                    {'local_boundary_ref': value.local_boundary_ref},
                    {'operator_states': {'fake-live-state': completion}}):
        with pytest.raises(DataflowError):
            replace(current, **changes)
