import json
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow_codec import compute_physical_digest, encode_wire, decode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_runtime_v3_c import make
from test_runtime_v3_x import make_bounds


def test_storage_proof_is_explicit_sealed_identity_not_an_unversioned_hint():
    old = replace(make('PhysicalDataflow'), bounds=make_bounds())
    plan = replace(old, schema='demiflow.physical_dataflow.v6', checkpoint_storage_bytes=1024)
    assert compute_physical_digest(plan) != compute_physical_digest(replace(plan, checkpoint_storage_bytes=2048))
    assert 'checkpoint_storage_bytes' not in json.loads(encode_wire(old, type_name='PhysicalDataflow', bounds=old.bounds))['payload']
    raw = encode_wire(plan, type_name='PhysicalDataflow', bounds=plan.bounds)
    assert decode_wire(raw, type_name='PhysicalDataflow', bounds=plan.bounds) == plan
    frame = json.loads(raw)
    del frame['payload']['checkpoint_storage_bytes']
    with pytest.raises(DataflowError):
        decode_wire(json.dumps(frame).encode(), type_name='PhysicalDataflow', bounds=plan.bounds)


@pytest.mark.parametrize('amount', [None, 0, True, -1, 2**63])
def test_explicit_storage_proof_is_a_positive_original_bound(amount):
    with pytest.raises(DataflowError):
        replace(make('PhysicalDataflow'), schema='demiflow.physical_dataflow.v6', checkpoint_storage_bytes=amount)


def test_legacy_plan_cannot_gain_storage_authority():
    with pytest.raises(DataflowError):
        replace(make('PhysicalDataflow'), checkpoint_storage_bytes=1)
