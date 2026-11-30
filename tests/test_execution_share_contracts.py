"""D12 preserves historical plans and refuses ambiguous execution controls."""
from dataclasses import replace
import json

import pytest

from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileInputs
from demiflow.execution.contracts.dataflow_codec import compute_physical_digest, decode_wire, encode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.execution_shares import (
    ExecutionDemand, ExecutionGrant, ExecutionLimits, ExecutionShareReclaim,
    ExecutionShareRequest, ExecutionShareReturn, ExecutionShareWakeup, WorkerBinding,
    decode_execution_share_payload, decode_execution_share_reply,
    encode_execution_share_payload, encode_execution_share_reply, execution_cohort_id,
)
from demiflow.execution.contracts.request_shares import ShareWait
from test_runtime_v3_c import bounds, make, sha


@pytest.mark.parametrize('value', [False, 0, -1, 1.0, 2**63])
def test_zero_bool_and_unbounded_limits_are_not_unlimited(value):
    for arguments in ({'replica': value}, {'replica': 2, 'node': value}):
        with pytest.raises(DataflowError):
            ExecutionLimits(**arguments)


def test_compilation_borrows_frozen_ids_and_preserves_alias_replay():
    bindings = {'token-a': 'node-a', 'alias-a': 'node-a'}
    replay = [[0, 'node-a', ExecutionLimits(3, 1, 'group-a')],
              [2, 'node-a', ExecutionLimits(3, 1, 'group-a')]]
    inputs = CompileInputs(control_declarations=bindings, control_replay=replay)
    bindings['token-a'] = 'different'
    replay[0][1] = 'different'
    assert inputs.control_declarations['token-a'] == 'node-a'
    assert inputs.control_replay[0][1] == inputs.control_replay[1][1] == 'node-a'
    with pytest.raises(TypeError):
        inputs.control_declarations['new'] = 'node'
    with pytest.raises(DataflowError, match='duplicate replay'):
        replace(inputs, control_replay=(inputs.control_replay[0], inputs.control_replay[0]))


@pytest.mark.parametrize(('kind', 'value'), [
    ('execution_share_request', ExecutionShareRequest('node', 2, '1', 3)),
    ('execution_share_return', ExecutionShareReturn('1', 1, '2', 3)),
    ('execution_demand', ExecutionDemand(3, 'node', 4, 'output_blocked', 0)),
    ('share_reclaim', ExecutionShareReclaim(3, '1')),
    ('execution_share_wakeup', ExecutionShareWakeup(3, '1')),
])
def test_execution_control_is_closed_and_byte_bounded(kind, value):
    payload = encode_execution_share_payload(value, bounds=bounds())
    assert decode_execution_share_payload(kind, payload, bounds=bounds()) == value
    with pytest.raises(DataflowError, match='unknown or missing'):
        decode_execution_share_payload(kind, dict(payload, sender_id='request-sender'), bounds=bounds())
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        decode_execution_share_payload(kind, payload, bounds=bounds(max_control_bytes=1))


def test_grant_is_physical_and_wait_does_not_create_a_zero_grant():
    grant = ExecutionGrant('1', 3, ['allocation', 'boot'], 'node', 2)
    for value in (grant, ShareWait('progress_reservation')):
        payload = encode_execution_share_reply(value, bounds=bounds())
        assert decode_execution_share_reply(payload, bounds=bounds()) == value
        assert 'work_id' not in payload and 'assignment_epoch' not in payload
    for changes in ({'slots': 0}, {'slots': True}, {'holder': ['allocation']}, {'grant_id': '01'}):
        with pytest.raises(DataflowError):
            replace(grant, **changes)
    with pytest.raises(DataflowError):
        ExecutionShareReclaim(3, '1', ('rate',))
    with pytest.raises(DataflowError):
        ExecutionShareReturn('1', 0, '2', 3)


def test_live_binding_and_slots_are_not_wire_credentials():
    binding = WorkerBinding('run', 1, 'fence', 'action', 'allocation', 'boot', sha('work'), 2, [sha('node')])
    assert binding.occurrences == (sha('node'),)
    with pytest.raises(DataflowError):
        encode_wire(binding, type_name='WorkerBinding', bounds=bounds())
    port = object()
    services = replace(make('RuntimeServices'), execution_slots=port)
    assert services.with_source_snapshots({}).execution_slots is port
    assert services.with_journal(services.journal).execution_slots is port
    with pytest.raises(DataflowError):
        encode_wire(services, type_name='RuntimeServices', bounds=bounds())


def test_execution_progress_changes_plan_identity_without_reinterpreting_old_plans():
    old = make('PhysicalDataflow')
    old_frame = json.loads(encode_wire(old, type_name='PhysicalDataflow', bounds=bounds()))
    assert 'execution_progress' not in old_frame['payload']['residency']
    assert 'chunk_policies' not in old_frame['payload']
    assert decode_wire(json.dumps(old_frame).encode(), type_name='PhysicalDataflow', bounds=bounds()) == old
    minimum = {'cohort': {'node-a': 1, 'node-b': 1}}
    progress = replace(old.residency, execution_progress=minimum)
    current = replace(old, schema='demiflow.physical_dataflow.v5', residency=progress)
    minimum['cohort']['node-a'] = 9
    assert current.residency.execution_progress['cohort']['node-a'] == 1
    assert compute_physical_digest(current) != compute_physical_digest(old)
    raw = encode_wire(current, type_name='PhysicalDataflow', bounds=bounds())
    frame = json.loads(raw)
    assert frame['schema'] == 'demiflow.runtime_wire.v5'
    assert frame['payload']['chunk_policies'] == {}
    assert frame['payload']['jobs'] == frame['payload']['value_edges'] == []
    assert decode_wire(raw, type_name='PhysicalDataflow', bounds=bounds()) == current
    frame['schema'] = 'demiflow.runtime_wire.v3'
    with pytest.raises(DataflowError):
        decode_wire(json.dumps(frame).encode(), type_name='PhysicalDataflow', bounds=bounds())
    with pytest.raises(DataflowError, match='current physical schema'):
        replace(old, residency=progress)
    with pytest.raises(DataflowError, match='D14'):
        replace(current, chunk_policies={'domain': {'fake': True}})


def test_group_progress_preserves_alternative_scalar_consumers():
    # A generator and either scalar B or C need two shared slots, not three.
    # This is a proof carrier; 04 must prove the frontier and 07 owns admission.
    key = execution_cohort_id(('generator', 'scalar-b', 'scalar-c'))
    assert key == execution_cohort_id(('scalar-c', 'generator', 'scalar-b'))
    for invalid in ((), ('stage', 'stage'), (True,)):
        with pytest.raises(DataflowError):
            execution_cohort_id(invalid)
    old = make('PhysicalDataflow')
    proof = replace(old.residency,
                    execution_progress={key: {'a': 1, 'b': 1, 'c': 1}},
                    execution_group_progress={key: {'group': 2}})
    value = replace(old, schema='demiflow.physical_dataflow.v5', residency=proof)
    raw = encode_wire(value, type_name='PhysicalDataflow', bounds=bounds())
    restored = decode_wire(raw, type_name='PhysicalDataflow', bounds=bounds())
    assert restored.residency.execution_group_progress[key]['group'] == 2
    assert sum(restored.residency.execution_progress[key].values()) == 3
    assert compute_physical_digest(value) != compute_physical_digest(replace(value,
        residency=replace(proof, execution_group_progress={key: {'group': 3}})))


def test_old_request_return_and_new_execution_events_keep_distinct_shapes():
    # The request protocol already returns by original grant without an occurrence.
    returned = make('WorkerEvent', schema='demiflow.dataflow_event.v4',
                    kind='request_share_return', work_id=sha('work'), assignment_epoch=2,
                    payload={'occurrence_id': None, 'command': {}})
    assert decode_wire(encode_wire(returned, type_name='WorkerEvent', bounds=bounds()),
                       type_name='WorkerEvent', bounds=bounds()) == returned
    request = ExecutionShareRequest('declaration', 1, '1', 1)
    event = replace(returned, kind='execution_share_request',
                    payload={'occurrence_id': sha('node'),
                             'command': encode_execution_share_payload(request, bounds=bounds())})
    raw = encode_wire(event, type_name='WorkerEvent', bounds=bounds())
    assert decode_wire(raw, type_name='WorkerEvent', bounds=bounds()) == event
    with pytest.raises(DataflowError):
        encode_wire(replace(event, payload={'occurrence_id': None, 'command': {}}),
                    type_name='WorkerEvent', bounds=bounds())
