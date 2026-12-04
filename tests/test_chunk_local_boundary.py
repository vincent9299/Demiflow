"""Chunk local material uses a new closed boundary, never live peer recovery."""
from copy import deepcopy
from dataclasses import asdict, replace
import json

import pytest

from demiflow.execution.contracts import local_boundary as contract
from demiflow.execution.contracts.chunk_boundary import INPUT_SCHEMA, work_identity
from demiflow.execution.contracts.dataflow import PartitionWork, ArtifactRef
from demiflow.execution.contracts.dataflow_codec import encode_wire, compute_whole_work_id, wire_digest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_chunk_contract import chunk, work
from test_chunk_cut_contract import image
from test_local_boundary_contract import boundary, BOUNDS


def wire(value):
    return json.loads(encode_wire(value, type_name=type(value).__name__, bounds=BOUNDS))


def state():
    value = work()
    return dict(completed_digest=None, work_identity=work_identity(value), input_origins=[wire_digest(ref, type(ref).__name__, BOUNDS) for ref in value.input_refs], input_cursor=dict(schema=INPUT_SCHEMA,
        work_id=value.work_id, input_refs=[asdict(ref) for ref in value.input_refs],
        member_index=0, frame_position=2), processed_input=dict(member_index=0, frame_position=1),
        output=None, building_chunks=[], ready_chunks=[], retained_chunks=[])


def local(value=None):
    value = state() if value is None else value
    return boundary(schema=contract.LOCAL_BOUNDARY_SCHEMA_V3,
        work_id=value['work_identity']['work_id'], plan_revision=0,
        prefix=dict(inputs=[], outputs=[], output_positions=[]), chunk_state=value)


def test_chunk_read_cursor_is_not_its_processed_cursor_and_material_is_explicit():
    value = local()
    raw = contract.encode_local_boundary(value, bounds=BOUNDS)
    decoded = contract.decode_local_boundary(raw, bounds=BOUNDS)
    assert decoded['chunk_state']['input_cursor']['frame_position'] == 2
    assert decoded['chunk_state']['processed_input']['frame_position'] == 1
    assert set(contract.local_boundary_roots(decoded, bounds=BOUNDS)) == {work().chunk.input_ref}
    assert contract.encode_local_boundary(decoded, bounds=BOUNDS) == raw
    value['chunk_state']['processed_input']['frame_position'] = 2
    assert decoded['chunk_state']['processed_input']['frame_position'] == 1
    with pytest.raises(TypeError):
        decoded['chunk_state']['processed_input']['frame_position'] = 2


@pytest.mark.parametrize('mutation', [
    lambda x: x['chunk_state']['processed_input'].update(frame_position=3),
    lambda x: x['chunk_state']['processed_input'].update(member_index=1),
    lambda x: x['chunk_state']['input_cursor'].update(member_index=2),
    lambda x: x['chunk_state']['input_cursor'].update(work_id='f' * 64),
    lambda x: x['chunk_state']['input_cursor'].update(input_refs=[]),
    lambda x: x['chunk_state'].update(unowned_peer={'schema': 'demiflow.peer.v2'}),
    lambda x: x['chunk_state']['work_identity'].update(work_id='f' * 64),
    lambda x: x['chunk_state'].update(input_origins=[]),
    lambda x: x['chunk_state'].update(ready_chunks=[wire(chunk())]),
    lambda x: x['chunk_state'].update(output={'root_ref': None, 'rows': 0, 'encoded_bytes': 0}),
])
def test_chunk_boundary_rejects_cursor_authority_or_unreliable_fields(mutation):
    value = local()
    mutation(value)
    with pytest.raises(DataflowError):
        contract.encode_local_boundary(value, bounds=BOUNDS)


def test_source_tail_ready_and_retained_roots_are_one_bounded_disjoint_window():
    source = PartitionWork('demiflow.partition_work.v1', compute_whole_work_id('action-1', 0, 'source', 'p'),
                           'source', 'p', ('b' * 64,), ())
    tail, ready, retained = chunk(2), chunk(1), chunk(0)
    value = state()
    value.update(work_identity=work_identity(source), input_origins=[], input_cursor=None, processed_input=None,
                 building_chunks=[wire(tail)], ready_chunks=[wire(ready)], retained_chunks=[wire(retained)])
    decoded = contract.decode_local_boundary(contract.encode_local_boundary(local(value), bounds=BOUNDS), bounds=BOUNDS)
    assert len(decoded['chunk_state']['building_chunks']) == 1
    assert set(contract.local_boundary_roots(decoded, bounds=BOUNDS)) == {tail.input_ref}
    duplicate = deepcopy(value)
    duplicate['retained_chunks'].append(wire(ready))
    with pytest.raises(DataflowError, match='repeats'):
        contract.encode_local_boundary(local(duplicate), bounds=BOUNDS)
    duplicate = deepcopy(value)
    duplicate['building_chunks'].append(wire(chunk(3)))
    with pytest.raises(DataflowError, match='single unfinished'):
        contract.encode_local_boundary(local(duplicate), bounds=BOUNDS)


def test_old_boundary_or_contribution_cannot_smuggle_new_recovery_fields():
    value = local()
    for schema in (contract.LOCAL_BOUNDARY_SCHEMA, contract.LOCAL_BOUNDARY_SCHEMA_V2):
        value['schema'] = schema
        with pytest.raises(DataflowError):
            contract.encode_local_boundary(value, bounds=BOUNDS)
    original = image().contributions[0]
    reference = ArtifactRef('e' * 64, 10, 'run', 'e' * 64, contract.LOCAL_BOUNDARY_MEDIA_V3)
    assert replace(original, local_boundary_ref=reference).local_boundary_ref == reference
    with pytest.raises(DataflowError):
        replace(original, schema='demiflow.dataflow_cut_contribution.v5', chunk=None, local_boundary_ref=reference)


def test_v3_digest_binds_processed_progress_but_not_new_material_location():
    from demiflow.execution.contracts.chunk_boundary import saved_progress
    original = local()
    def digest(value):
        return contract.local_boundary_digest(cut_id=value['cut_id'], work_id=value['work_id'],
            plan_revision=value['plan_revision'], inputs=[], outputs=[], pending_inputs=[],
            state_digests={}, bounds=BOUNDS, prefix=value['prefix'],
            chunk_progress=saved_progress(value['chunk_state'], bounds=BOUNDS))
    first = digest(original)
    changed = deepcopy(original)
    changed['chunk_state']['input_cursor']['input_refs'] = [asdict(ArtifactRef(
        'a' * 64, 99, 'run', 'a' * 64, 'application/octet-stream'))]
    assert digest(changed) == first
    changed['chunk_state']['processed_input']['frame_position'] += 1
    assert digest(changed) != first
    changed = deepcopy(original)
    changed['chunk_state']['input_origins'][0] = 'f' * 64
    assert digest(changed) != first
