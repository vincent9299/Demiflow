"""D12 preserves historical plans and refuses ambiguous execution controls."""
from dataclasses import replace
import json

import pytest

from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileInputs
from demiflow.execution.contracts.dataflow_codec import compute_physical_digest, decode_wire, encode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.execution_shares import (
    ExecutionDemand, ExecutionGrant, ExecutionLimits, ExecutionShareReclaim,
    ExecutionShareRequest, ExecutionShareReturn, ExecutionShareWakeup, WorkerBinding, WorkerExecutionNoticeBinding,
    decode_execution_share_payload, decode_execution_share_reply,
    encode_execution_share_payload, encode_execution_share_reply, execution_cohort_id,
    decode_worker_execution_share_notice, encode_worker_execution_share_notice,
    SourceWindowGrant, SourceWindowUsage, decode_source_window_grant, encode_source_window_grant,
    decode_source_window_usage, encode_source_window_usage,
    source_window_usage_bounds,
)
from demiflow.execution.contracts.request_shares import ShareWait, RequestShareReturn, request_control_value
from test_runtime_v3_c import bounds, make, sha


@pytest.mark.parametrize('value', [False, 0, -1, 1.0, 2**63])
def test_zero_bool_and_unbounded_limits_are_not_unlimited(value):
    for arguments in ({'replica': value}, {'replica': 2, 'node': value}):
        with pytest.raises(DataflowError):
            ExecutionLimits(**arguments)


def test_source_credit_requires_versioned_original_grant_and_preserves_retry_identity():
    from dataclasses import FrozenInstanceError
    grant = SourceWindowGrant('7', 3, 8192)
    payload = encode_source_window_grant(grant, bounds=bounds())
    assert payload == {'schema': 'demiflow.source_window_grant.v1',
                       'grant_id': '7', 'rows': 3, 'bytes': 8192}
    for _ in range(2):
        assert decode_source_window_grant(json.loads(json.dumps(payload)), bounds=bounds()) == grant
    for invalid in ({'rows': 3, 'bytes': 8192}, None, {}, dict(payload, work_id=sha('work')),
                    dict(payload, schema='demiflow.source_window_grant.v2')):
        with pytest.raises(DataflowError):
            decode_source_window_grant(invalid, bounds=bounds())
    with pytest.raises(FrozenInstanceError):
        grant.rows = 4
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        decode_source_window_grant(payload, bounds=bounds(max_control_bytes=1))
    # The source allowance never enters the node-concurrency return protocol.
    with pytest.raises(DataflowError):
        encode_execution_share_reply(grant, bounds=bounds())


@pytest.mark.parametrize('changes', [
    {'grant_id': '01'}, {'grant_id': str(2**63)}, {'grant_id': True},
    {'rows': 0}, {'bytes': 0}, {'rows': True}, {'bytes': 1.0}, {'rows': 2**63},
])
def test_source_credit_rejects_invalid_grant_before_wire_admission(changes):
    grant = SourceWindowGrant('1', 2, 10)
    payload = encode_source_window_grant(grant, bounds=bounds())
    with pytest.raises(DataflowError):
        replace(grant, **changes)
    with pytest.raises(DataflowError):
        decode_source_window_grant(dict(payload, **changes), bounds=bounds())


def test_stopped_source_usage_carries_exact_original_cap_without_cut_or_refund():
    grant = SourceWindowGrant('4', 3, 12)
    assert SourceWindowUsage(grant, 0, 0).grant is grant
    assert SourceWindowUsage(grant, 3, 12).consumed_bytes == 12
    for changes in ({'consumed_rows': 4}, {'consumed_bytes': 13}, {'consumed_rows': True},
                    {'consumed_bytes': -1}, {'grant': {'grant_id': '4', 'rows': 3, 'bytes': 12}}):
        with pytest.raises(DataflowError):
            replace(SourceWindowUsage(grant, 1, 4), **changes)


@pytest.mark.parametrize('count', [0, 1, 32])
def test_source_usage_metadata_proof_covers_actual_json_and_typed_residency(count):
    from demiflow.execution.contracts.control_memory import owned_control_memory
    from demiflow.execution.contracts.record_codec import metadata_structure_bound
    maximum = 2**63 - 1
    values = tuple(SourceWindowUsage(SourceWindowGrant(str(maximum - index), maximum, maximum),
                                    maximum, maximum) for index in range(count))
    b = bounds(max_pending_events=64)
    proof = source_window_usage_bounds(count, bounds=b)
    payload = encode_source_window_usage(values, bounds=b)
    encoded = json.dumps(payload, sort_keys=True, separators=(',', ':')).encode()
    assert len(encoded) <= proof['encoded_bytes']
    assert metadata_structure_bound(json.loads(encoded)) <= proof['resident_bytes']
    decoded = decode_source_window_usage(json.loads(encoded), bounds=b)
    assert owned_control_memory(decoded, maximum=b.max_resident_bytes) <= proof['resident_bytes']
    assert source_window_usage_bounds(count, bounds=replace(b, max_control_bytes=len(encoded)-1)) is None
    assert source_window_usage_bounds(count, bounds=replace(b, max_state_bytes=len(encoded)-1)) is None


def test_source_usage_proof_needs_original_bounded_count_without_guessing_overlap():
    for count in (None, True, -1, 1.0, 2**63):
        with pytest.raises(DataflowError):
            source_window_usage_bounds(count, bounds=bounds())
    assert source_window_usage_bounds(3, bounds=bounds(max_pending_events=2)) is None
    assert source_window_usage_bounds(2**63 - 1, bounds=bounds()) is None
    assert source_window_usage_bounds(10000, bounds=bounds(max_pending_events=10000)) is None
    assert source_window_usage_bounds(1, bounds=bounds(max_depth=2)) is None
    assert source_window_usage_bounds(0, bounds=bounds(max_control_bytes=2))['encoded_bytes'] == 2


def test_source_usage_original_grant_is_included_in_bounded_control_residency():
    from demiflow.execution.contracts.control_memory import owned_control_memory
    grant = SourceWindowGrant('1', 4, 1024)
    usage = SourceWindowUsage(grant, 2, 512)
    for unique in (False, True):
        own = owned_control_memory(usage, maximum=1 << 20, unique=unique)
        assert own > owned_control_memory(grant, maximum=1 << 20, unique=unique)
        with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
            owned_control_memory(usage, maximum=own - 1, unique=unique)
    # Supporting resident accounting does not register a second runtime wire.
    with pytest.raises(DataflowError):
        encode_wire(usage, type_name='SourceWindowUsage', bounds=bounds())


def test_durable_source_usage_rejects_duplicate_grants_overuse_and_unknown_fields():
    values = (SourceWindowUsage(SourceWindowGrant('1', 4, 1024), 2, 512),
              SourceWindowUsage(SourceWindowGrant('2', 4, 1024), 0, 0))
    payload = encode_source_window_usage(values, bounds=bounds())
    assert decode_source_window_usage(json.loads(json.dumps(payload)), bounds=bounds()) == values
    for malformed in ([payload[0], payload[0]], [{**payload[0], 'consumed_bytes': 1025}],
                      [{**payload[0], 'consumed_rows': True}], [{**payload[0], 'cut_id': sha('cut')}],
                      [{**payload[0], 'grant': {**payload[0]['grant'], 'schema': 'invented'}}]):
        with pytest.raises(DataflowError):
            decode_source_window_usage(malformed, bounds=bounds())
    for operation in (lambda: encode_source_window_usage(values, bounds=bounds(max_pending_events=1)),
                      lambda: decode_source_window_usage(payload, bounds=bounds(max_pending_events=1)),
                      lambda: decode_source_window_usage(payload, bounds=bounds(max_control_bytes=1))):
        with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
            operation()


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
    class Slots:
        def try_begin(self, occurrence_id):
            pytest.fail('contract construction must not admit work')
        def finish(self, permit_id):
            pytest.fail('contract construction must not return a permit')
        def callbacks_idle(self, occurrence_id):
            pytest.fail('contract construction must not inspect worker state')
    port = Slots()
    services = replace(make('RuntimeServices'), execution_slots=port)
    assert services.with_source_snapshots({}).execution_slots is port
    assert services.with_journal(services.journal).execution_slots is port
    with pytest.raises(DataflowError):
        encode_wire(services, type_name='RuntimeServices', bounds=bounds())


def test_execution_progress_changes_plan_identity_without_reinterpreting_old_plans():
    old = make('PhysicalDataflow', schema='demiflow.physical_dataflow.v3')
    old_frame = json.loads(encode_wire(old, type_name='PhysicalDataflow', bounds=bounds()))
    assert 'execution_progress' not in old_frame['payload']['residency']
    assert 'chunk_policies' not in old_frame['payload']
    old_raw = json.dumps(old_frame).encode()
    with pytest.raises(DataflowError, match='INCOMPATIBLE_HISTORY'):
        decode_wire(old_raw, type_name='PhysicalDataflow', bounds=bounds())
    # Published-byte identity checks use the original writer fixtures in
    # test_physical_history_projection; a current factory is not an old writer.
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
                    payload={'occurrence_id': None, 'command': request_control_value(
                        RequestShareReturn('sender', 1, '2', '1', 1, False))})
    with pytest.raises(DataflowError):
        encode_wire(replace(returned, payload={'occurrence_id': None, 'command': {}}),
                    type_name='WorkerEvent', bounds=bounds())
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


def _notice_binding():
    return WorkerBinding('run', 2, 'fence', 'action', 'allocation', 'boot', sha('work'), 3,
                         (sha('node'), sha('second-node')))


@pytest.mark.parametrize(('occurrence', 'notice'), [
    (sha('node'), ExecutionShareReclaim(4, '2')),
    (None, ExecutionShareReclaim(4, '2')),
    (sha('node'), ExecutionShareWakeup(4, '3')),
])
def test_worker_execution_notice_json_roundtrip_preserves_original_identity_without_credentials(occurrence, notice):
    original = _notice_binding()
    payload = encode_worker_execution_share_notice(original, occurrence, notice, bounds=bounds())
    assert set(payload) == {'kind', 'run_id', 'attempt', 'fence', 'action_id', 'allocation_id',
                            'boot_id', 'work_id', 'assignment_epoch', 'occurrence_id', 'command'}
    wire = json.dumps(payload).encode('utf-8')
    binding, restored_occurrence, restored = decode_worker_execution_share_notice(json.loads(wire), bounds=bounds())
    assert type(binding) is WorkerExecutionNoticeBinding
    assert all(getattr(binding, name) == getattr(original, name) for name in (
        'run_id', 'attempt', 'fence', 'action_id', 'allocation_id', 'boot_id', 'work_id', 'assignment_epoch'))
    assert not hasattr(binding, 'occurrences')
    assert restored_occurrence == occurrence and restored == notice
    with pytest.raises(DataflowError):
        encode_worker_execution_share_notice(binding, occurrence, notice, bounds=bounds())
    with pytest.raises(DataflowError):
        encode_wire(binding, type_name='WorkerExecutionNoticeBinding', bounds=bounds())


def test_notice_cannot_expand_occurrence_membership_or_use_empty_authenticated_binding():
    binding, notice = _notice_binding(), ExecutionShareWakeup(4, '1')
    for occurrence in (None, sha('unowned-node'), True, 'bad-digest'):
        with pytest.raises(DataflowError):
            encode_worker_execution_share_notice(binding, occurrence, notice, bounds=bounds())
    with pytest.raises(DataflowError, match='nonempty'):
        replace(binding, occurrences=())
    payload = encode_worker_execution_share_notice(binding, sha('node'), notice, bounds=bounds())
    with pytest.raises(DataflowError, match='omit'):
        decode_worker_execution_share_notice(dict(payload, occurrence_id=None), bounds=bounds())


@pytest.mark.parametrize('change', [
    {'occurrences': [sha('node')]}, {'kind': 'execution_share_request'}, {'attempt': True},
    {'attempt': 0}, {'assignment_epoch': -1}, {'work_id': 'work'}, {'boot_id': 'boot/other'},
    {'occurrence_id': '01'}, {'run_id': None}, {'kind': ['share_reclaim']},
])
def test_worker_execution_notice_rejects_unknown_fields_and_invalid_identity_on_wire(change):
    payload = encode_worker_execution_share_notice(_notice_binding(), sha('node'),
                                                  ExecutionShareReclaim(4, '1'), bounds=bounds())
    payload.update(change)
    with pytest.raises(DataflowError):
        decode_worker_execution_share_notice(json.loads(json.dumps(payload)), bounds=bounds())


def test_worker_execution_notice_rejects_cross_authority_nested_fields_and_bounds_whole_envelope():
    payload = encode_worker_execution_share_notice(_notice_binding(), None,
                                                  ExecutionShareReclaim(4, '1'), bounds=bounds())
    missing = dict(payload)
    del missing['fence']
    with pytest.raises(DataflowError, match='missing'):
        decode_worker_execution_share_notice(missing, bounds=bounds())
    for changes in ({'control_kind': 'request'}, {'dimensions': ['rate']}, {'sender_id': 'request-sender'},
                    {'quota_epoch': True}, {'grant_id': '01'}):
        altered = dict(payload, command={**payload['command'], **changes})
        with pytest.raises(DataflowError):
            decode_worker_execution_share_notice(json.loads(json.dumps(altered)), bounds=bounds())
    # The command itself fits; the original work identity must fit as well.
    limit = len(json.dumps(payload['command']).encode()) + 20
    encode_execution_share_payload(ExecutionShareReclaim(4, '1'), bounds=bounds(max_control_bytes=limit))
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        decode_worker_execution_share_notice(payload, bounds=bounds(max_control_bytes=limit))
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        encode_worker_execution_share_notice(_notice_binding(), None, ExecutionShareReclaim(4, '1'),
                                            bounds=bounds(max_control_bytes=limit))
