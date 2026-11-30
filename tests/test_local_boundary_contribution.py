import json
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow import ArtifactRef, CutContribution, RecoveryImage, RECOVERY_IMAGE_SCHEMA
from demiflow.execution.contracts.dataflow_codec import encode_wire, decode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.local_boundary import LOCAL_BOUNDARY_MEDIA, encode_local_boundary
from test_local_boundary_contract import boundary
from test_runtime_v3_x import make_bounds
from test_work_completion_contract import completion, cut_for


def contribution(ref=None):
    value = completion()
    return CutContribution(cut_for(value).cut_id, value.participant_id, value.boot_id,
        (), {}, {}, (), (), {}, True, schema='demiflow.dataflow_cut_contribution.v5',
        work_id=value.work_id, allocation_id=value.allocation_id, assignment_epoch=value.assignment_epoch,
        local_boundary_ref=ref or ArtifactRef('a' * 64, 100, 'store', 'a' * 64, LOCAL_BOUNDARY_MEDIA))


def test_local_contribution_is_explicit_and_preserves_legacy_wire():
    bounds = make_bounds()
    value = contribution()
    raw = encode_wire(value, type_name='CutContribution', bounds=bounds)
    assert decode_wire(raw, type_name='CutContribution', bounds=bounds) == value
    from demiflow.execution.contracts.checkpoint import contribution_json, contribution_from_json
    assert contribution_from_json(contribution_json(value)) == value
    old = replace(value, schema='demiflow.dataflow_cut_contribution.v4', local_boundary_ref=None)
    assert 'local_boundary_ref' not in json.loads(encode_wire(old, type_name='CutContribution', bounds=bounds))['payload']
    for changes in ({'local_boundary_ref': None}, {'completion_ref': value.local_boundary_ref},
                    {'local_boundary_ref': replace(value.local_boundary_ref, media_type='application/json')},
                    {'schema': 'demiflow.dataflow_cut_contribution.v4'}):
        with pytest.raises(DataflowError):
            replace(value, **changes)


def test_recovery_cannot_drop_original_local_boundary_material():
    value = contribution()
    image = RecoveryImage('e' * 64, cut_for(completion()), (value,), {}, (), schema=RECOVERY_IMAGE_SCHEMA,
        resume_work_ids=(value.work_id,), material_roots=(value.local_boundary_ref,))
    assert decode_wire(encode_wire(image, type_name='RecoveryImage', bounds=make_bounds()),
                       type_name='RecoveryImage', bounds=make_bounds()) == image
    with pytest.raises(DataflowError, match='required material root'):
        replace(image, material_roots=())


def test_real_typed_closure_reads_the_boundary_carrier(tmp_path):
    from demiflow.execution.storage.gc import material_closure_members
    from test_runtime_v3_artifact_accounting import store_fixture
    bounds = make_bounds()
    value = boundary(cut_id=contribution().cut_id, work_id=contribution().work_id, plan_revision=0)
    with store_fixture(tmp_path) as (run, store, _):
        raw = encode_local_boundary(value, bounds=bounds)
        ref = store.put((raw,), max_bytes=len(raw), media_type=LOCAL_BOUNDARY_MEDIA)
        assert material_closure_members(run, bounds, (ref,)) == (ref,)
