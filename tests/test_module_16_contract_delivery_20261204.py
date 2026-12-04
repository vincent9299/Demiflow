"""Original protocol bytes, passive admission and ownership regression evidence."""
from dataclasses import FrozenInstanceError, replace
import hashlib
import json
from types import MappingProxyType

import pytest

from demiflow.execution.contracts import dataflow as d, dataflow_codec as wire
from demiflow.execution.contracts import record_codec as record, state_codec as state
from test_runtime_v3_c import bounds, make


def policy(**changes):
    return d.ChunkPolicy(**dict(dict(schema='demiflow.chunk-policy.v1', domain_id='a'*64,
        occurrences=('d'*64,), source_split_ids=('b'*64,), max_rows=2, max_input_bytes=1024,
        max_pending_chunks=4, handoff_mode='memory_incremental', max_chunk_resident_bytes=4096,
        max_chunk_spill_bytes=0, max_chunk_metadata_bytes=2048, source_cursor_metadata_bytes=1024,
        source_record_metadata_bytes=1024), **changes))


def assignment():
    first = make('StageSpec', stage_id='source', occurrences=('d'*64,), partitions=('source-0',))
    p = policy(occurrences=('d'*64,'e'*64))
    boundary = make('ExchangeSpec', edge_id='e'*64, producer_partitions=('source-0',),
        consumer_partitions=('map-0',), mode='memory_incremental', chunk_domain_id=p.domain_id)
    return make('WorkerAssignment', schema='demiflow.dataflow_assignment.v9', stages=(first,),
        outputs=(boundary,), chunk_policies={p.domain_id:p}, bounds=bounds(), track_input_progress=True,
        capture_cohort=('source-0',), diagnostics=(('callback_timing',.5),), diagnostic_buffer_bytes=65536), p


def edge():
    return dict(kind='edge',edge_id='edge',producer_partition='upstream',target_partition='downstream',route_epoch=1)


def coverage(*, rows=((1,2),), through=0):
    return dict(kind='edge',through_route=through,blocks=[dict(delivery_id='f'*64,block_id='1'*64,
        first_route_sequence=0,last_route_sequence=2,row_count=2,rows=[list(pair) for pair in rows])])


def material(*, row_start=0):
    from dataclasses import asdict
    return dict(kind='block',data_ref=asdict(make('ArtifactRef')),frame_start=0,frame_end=1,
        delivery_id='f'*64,block_id='1'*64,block_row_start=row_start)


def test_new_stage_and_residency_fields_preserve_legacy_bytes():
    for name, field in [('StageSpec', 'kernel_spill_bytes'), ('ResidencyPlan', 'checkpoint_workspace_bytes')]:
        old = make(name)
        original = wire.encode_wire(old, type_name=name, bounds=bounds())
        assert field not in json.loads(original)['payload']
        value = replace(old, **{field: {} if name == 'StageSpec' else 0})
        assert wire.decode_wire(wire.encode_wire(value, type_name=name, bounds=bounds()),
                                type_name=name, bounds=bounds()) == value
        assert wire.encode_wire(replace(value, **{field: None}), type_name=name, bounds=bounds()) == original


@pytest.mark.parametrize('value', [True, -1, 2**63, 1.5])
def test_invalid_residency_workspace_rejected_by_constructor_and_pure_wire(value):
    base = make('ResidencyPlan')
    with pytest.raises(d.DataflowError):
        replace(base, checkpoint_workspace_bytes=value)
    p = json.loads(wire.encode_wire(base, type_name='ResidencyPlan', bounds=bounds()))['payload']
    p['checkpoint_workspace_bytes'] = value
    with pytest.raises(d.DataflowError):
        wire._validate_payload(p, 'ResidencyPlan')


def test_checkpoint_workspace_cannot_exceed_original_control_reserve():
    p = json.loads(wire.encode_wire(make('ResidencyPlan'), type_name='ResidencyPlan', bounds=bounds()))['payload']
    p['checkpoint_workspace_bytes'] = p['control_reserved_bytes'] + 1
    with pytest.raises(d.DataflowError):
        wire._validate_payload(p, 'ResidencyPlan')


def test_passive_compile_action_accepts_frozen_json_and_rejects_cycles():
    source = MappingProxyType({'limit': 3, 'format': 'rows', 'nested': (1, MappingProxyType({'a': True}))})
    result = d.validate_compile_action_fields(kind='take', action_id='action', arguments=source)
    assert result['nested'][1]['a'] is True
    with pytest.raises(TypeError):
        result['limit'] = 4
    cycle = {}; cycle['self'] = cycle
    with pytest.raises(d.DataflowError):
        d.validate_compile_action_fields(kind='take', action_id='action', arguments=cycle)


@pytest.mark.parametrize('arguments', [{'limit': True}, {'format': 'invalid'}, {'limit': -1}, {'x': 'x' * 1048577}])
def test_passive_action_rejects_invalid_or_unbounded_inputs(arguments):
    with pytest.raises(d.DataflowError):
        d.validate_compile_action_fields(kind='take', action_id='action', arguments=arguments)


def test_runtime_store_domains_survive_all_nonwork_views():
    services = make('RuntimeServices', bounds=bounds(), assignment=make('WorkerAssignment', bounds=bounds()), host_store_domains=('original',), measured_workspace=True)
    for view in (services.with_source_snapshots({}), services.with_journal(object())):
        assert view.host_store_domains == ('original',)
        assert view.measured_workspace is True
    with pytest.raises(d.DataflowError):
        replace(services, measured_workspace=1)
    for value in (['original'], ('z', 'a'), ('a', 'a'), ('',)):
        with pytest.raises(d.DataflowError):
            replace(services, host_store_domains=value)
    assert replace(services, host_store_domains=()).host_store_domains == ()


def pack(members):
    return state._MAGIC + str(len(members)).encode() + b'\n' + b''.join(
        state._header(occurrence, partition, body)[1] + body + b'\n'
        for occurrence, partition, body in members)


class Chunks:
    def __init__(self, raw):
        self.raw, self.closed, self.pulled = iter(raw), False, 0
    def __iter__(self): return self
    def __next__(self):
        self.pulled += 1
        return next(self.raw)
    def close(self): self.closed = True


def test_pack_stream_original_bytes_and_early_close():
    body = pack([('one', 'p', b'first'), ('two', 'p', b'second')])
    chunks = Chunks([body[i:i+3] for i in range(0, len(body), 3)])
    assert list(state.iter_kernel_pack_members(chunks, bounds=bounds(), max_bytes=len(body))) == [
        (('one', 'p'), b'first'), (('two', 'p'), b'second')]
    assert chunks.closed
    chunks = Chunks([body])
    reader = state.iter_kernel_pack_members(chunks, bounds=bounds(), max_bytes=len(body))
    assert next(reader)[1] == b'first'
    reader.close()
    assert chunks.closed
    assert state.packed_member_storage_bound(5) >= len(body)


@pytest.mark.parametrize('mutation', ['tail', 'truncate', 'digest', 'duplicate'])
def test_pack_full_proof_rejects_corruption(mutation):
    body = pack([('one', 'p', b'first'), ('one' if mutation == 'duplicate' else 'two', 'p', b'second')])
    if mutation == 'tail': body += b'x'
    if mutation == 'truncate': body = body[:-1]
    if mutation == 'digest': body = body.replace(b'first', b'wrong')
    chunks = Chunks([body])
    with pytest.raises(d.DataflowError, match='CORRUPT_ARTIFACT'):
        list(state.iter_kernel_pack_members(chunks, bounds=bounds(), max_bytes=len(body)))
    assert chunks.closed


def test_pack_preflight_rejects_before_source_pull():
    chunks = Chunks([b'never read'])
    with pytest.raises(d.DataflowError, match='BUDGET_EXCEEDED'):
        list(state.iter_kernel_pack_members(chunks, bounds=bounds(), max_bytes=20, resident_bytes=1))
    assert chunks.pulled == 0 and chunks.closed


def test_json_shape_byte_cap_and_coalesce_denial_preserve_stream():
    assert record.json_encoding_shape({'s': '中文'})[1] == len('{"s":"中文"}'.encode())
    with pytest.raises(d.DataflowError, match='BUDGET_EXCEEDED'):
        record.json_encoding_shape({'s': '中文'}, max_bytes=4)
    b, value = bounds(), make('Record', payload_ref=None, inline={'a': 'b'}, encoded_bytes=record._typed_shape({'a': 'b'}, 10000)[0])
    size, parts = record.frame_parts(value, b)
    assert record.coalesce_frame_parts(parts, value, b, size=size, max_write_bytes=size, admit=lambda *_: False) is None
    raw = b''.join(parts)
    size, parts = record.frame_parts(value, b)
    assert record.coalesce_frame_parts(parts, value, b, size=size, max_write_bytes=size, admit=lambda *_: True) == raw
    assert list(parts) == []


def arrow_fixture():
    pa = pytest.importorskip('pyarrow')
    batch = pa.record_batch({'v': [1, 2]})
    header = {'v': 1, 'schema': hashlib.sha256(batch.schema.serialize().to_pybytes()).hexdigest(),
        'count': 2, 'sizes': [record.mapped_row_bytes(batch, i, 1000000) for i in range(2)],
        'members': ['a'*64, 'b'*64]}
    raw = json.dumps(header, sort_keys=True, separators=(',', ':')).encode()
    return batch, header, raw


def test_arrow_original_frame_roundtrip_and_frozen_header():
    batch, header, raw_header = arrow_fixture()
    chunks = record.arrow_payload_chunks(batch, raw_header, estimate=4096, media_type=record.MAPPED_ARROW_MEDIA)
    raw = b''.join(chunks)
    decoded, frozen = record.decode_arrow_payload(raw, media_type=record.MAPPED_ARROW_MEDIA, bounds=bounds())
    assert decoded.equals(batch)
    assert d.thaw_json(frozen) == header
    with pytest.raises(TypeError): frozen['v'] = 2


@pytest.mark.parametrize('bad', ['schema', 'size', 'member', 'version'])
def test_arrow_authenticated_header_tampering_rejected(bad):
    batch, header, _ = arrow_fixture()
    if bad == 'schema': header['schema'] = 'c'*64
    if bad == 'size': header['sizes'][0] += 1
    if bad == 'member': header['members'][1] = header['members'][0]
    if bad == 'version': header['v'] = True
    raw_header = json.dumps(header, separators=(',', ':')).encode()
    raw = b''.join(record.arrow_payload_chunks(batch, raw_header, estimate=4096, media_type=record.MAPPED_ARROW_MEDIA))
    with pytest.raises(d.DataflowError, match='CORRUPT_ARTIFACT'):
        record.decode_arrow_payload(raw, media_type=record.MAPPED_ARROW_MEDIA, bounds=bounds())


def test_binding_snapshot_distinguishes_dispatch_and_started():
    from demiflow.execution.contracts.transport import EndpointBindingSnapshot
    pending = EndpointBindingSnapshot(('allocation', 'boot'), None, ('work', 2, 'partition'), False)
    assert not pending.work_started
    assert replace(pending, work_started=True).work_started
    with pytest.raises(d.DataflowError): replace(pending, work=None, work_started=True)
    with pytest.raises(FrozenInstanceError): pending.work_started = True


def birth_fixture():
    from demiflow.execution.contracts.worker_process import ChildProcessBirth
    return ChildProcessBirth('demiflow.child_process_birth.v1', 'run', 1, 'fence',
        'scope', 'allocation', 'boot', 'provider', 'host', 'intent', 'machine',
        'host-boot', 'pid-namespace', {'pid': 1, 'start': '101'}, {'pid': 2, 'start': '102'},
        {'pid': 3, 'start': '103'}, {'device': 2, 'inode': 3}, '/original/evidence')


def test_child_birth_and_exit_closed_roundtrip_and_binding():
    from demiflow.execution.contracts import worker_process as process
    from demiflow.execution.contracts.request_shares import child_request_sender_id
    birth = birth_fixture()
    value = process.encode_child_process_fact(birth, bounds=bounds())
    assert process.decode_child_process_fact(value, bounds=bounds()) == birth
    digest = process.child_process_birth_digest(birth)
    assert digest == process.child_process_birth_digest(process.decode_child_process_fact(value, bounds=bounds()))
    sender = child_request_sender_id(run_id='run', quota_epoch=1, scope_id='scope', allocation_id='allocation',
        boot_id='boot', intent_id='intent', birth=birth)
    assert len(sender) == 64
    with pytest.raises(d.DataflowError):
        child_request_sender_id(run_id='run', quota_epoch=1, scope_id='scope', allocation_id='allocation',
            boot_id='new-boot', intent_id='intent', birth=birth)
    for proof in (process.ChildExitProof('demiflow.child_process_exit.v1', 'intent', 'never_spawned', '/evidence', 10, None),
                  process.ChildExitProof('demiflow.child_process_exit.v1', 'intent', 'tree_exited', '/evidence', 10, digest, True, True, True)):
        encoded = process.encode_child_process_fact(proof, bounds=bounds())
        assert process.decode_child_process_fact(encoded, bounds=bounds()) == proof
    with pytest.raises(d.DataflowError):
        process.ChildExitProof('demiflow.child_process_exit.v1', 'intent', 'tree_exited', '/evidence', 10, digest, True, 1, True)


@pytest.mark.parametrize('change', [{'unknown': 1}, {'schema': 'bad'}, {'attempt': True}, {'parent': {'pid': 1, 'start': 1}}])
def test_child_fact_rejects_unknown_and_nonoriginal_birth(change):
    from demiflow.execution.contracts import worker_process as process
    raw = process.encode_child_process_fact(birth_fixture(), bounds=bounds())
    with pytest.raises(d.DataflowError):
        process.decode_child_process_fact(dict(raw, **change), bounds=bounds())


def test_child_control_uses_original_event_owner_and_protected_retirement():
    from demiflow.execution.contracts import worker_process as process
    from demiflow.execution.contracts.control_memory import control_completion
    birth = birth_fixture()
    payload = process.encode_child_process_control('child_process_birth', operation_id='operation',
        intent_id='intent', birth=birth, bounds=bounds())
    event = make('WorkerEvent', schema='demiflow.dataflow_event.v4', kind='child_process_birth',
        work_id='a'*64, assignment_epoch=1, run_id=birth.run_id, attempt=birth.attempt, fence=birth.fence,
        allocation_id=birth.allocation_id, boot_id=birth.boot_id, scope_id=birth.scope_id, payload_ref=None, payload=payload)
    assert wire.decode_wire(wire.encode_wire(event, type_name='WorkerEvent', bounds=bounds()),
                            type_name='WorkerEvent', bounds=bounds()) == event
    with pytest.raises(d.DataflowError, match='FENCED'):
        replace(event, boot_id='other', payload=d.thaw_json(event.payload))
    assert control_completion('child_process_retired', {})
    assert not control_completion('child_process_birth', payload)


def test_ipc_requirement_cost_is_finite_and_immutable():
    from demiflow.execution.contracts.worker_process import ProcessIORequirements
    value = ProcessIORequirements(6, 20, 30, 10, 5)
    assert value.resident_bytes == 65
    for bad in (True, -1, 2**63):
        with pytest.raises(d.DataflowError): replace(value, read_bytes=bad)


def test_wait_v2_wire_and_child_wrapper_are_independent_versions():
    from demiflow.execution.contracts import request_shares as shares
    old = make('RequestShareRequest')
    original = shares.encode_request_share_payload(old, bounds=bounds())
    assert 'schema' not in original and 'wait_id' not in original
    new = replace(old, schema='demiflow.request_share_request.v2', wait_id=old.operation_id, operation_id='7')
    payload = shares.encode_worker_request_share(new, occurrence_id='a'*64, child_intent_id='child', bounds=bounds())
    assert shares.decode_worker_request_share('request_share_request', payload, bounds=bounds()) == ('child', 'a'*64, new)
    assert shares.decode_worker_request_share('request_share_request', {'occurrence_id': 'a'*64, 'command': original}, bounds=bounds()) == (None, 'a'*64, old)
    for name, value in [('RequestShareRequest', new), ('RequestShareWakeup', shares.RequestShareWakeup(1, '7', '1', 'demiflow.request_share_wakeup.v2')),
                        ('RequestShareCancel', shares.RequestShareCancel('sender', 1, '7', '1'))]:
        assert wire.decode_wire(wire.encode_wire(value, type_name=name, bounds=bounds()), type_name=name, bounds=bounds()) == value
    with pytest.raises(d.DataflowError): replace(new, wait_id='8')
    with pytest.raises(d.DataflowError): replace(new, schema=None)


def test_two_domain_assignment_preserves_unassigned_policy_without_authority():
    first, _ = assignment()
    second = policy(domain_id='b'*64, occurrences=('c'*64,), source_split_ids=('f'*64,))
    value = replace(first, chunk_policies={**first.chunk_policies, second.domain_id: second})
    assert wire.decode_wire(wire.encode_wire(value, type_name='WorkerAssignment', bounds=bounds()),
                            type_name='WorkerAssignment', bounds=bounds()) == value
    assert value.stages == first.stages
    overlap = replace(second, source_split_ids=next(iter(first.chunk_policies.values())).source_split_ids)
    with pytest.raises(d.DataflowError, match='disjoint'):
        replace(first, chunk_policies={**first.chunk_policies, overlap.domain_id: overlap})


def test_lease_reply_must_echo_applied_original_request():
    from demiflow.execution.contracts import lease_control as lease
    command = lease.encode_lease_renewal(operation_id='operation', run_id='run', attempt=1, fence='fence',
        allocation_id='allocation', boot_id='boot', previous_expires_at_ms=10, expires_at_ms=20, bounds=bounds())
    reply = lease.encode_lease_renewed(command, applied_expires_at_ms=20, bounds=bounds())
    assert lease.decode_lease_renewed(reply, command=command, bounds=bounds())['applied_expires_at_ms'] == 20
    for change in ({'boot_id': 'other'}, {'operation_id': 'other'}, {'previous_expires_at_ms': 9}, {'applied_expires_at_ms': 21}):
        with pytest.raises(d.DataflowError, match='FENCED'):
            lease.decode_lease_renewed(dict(reply, **change), command=command, bounds=bounds())
    with pytest.raises(d.DataflowError):
        lease.encode_lease_renewed(command, applied_expires_at_ms=True, bounds=bounds())


def test_native_batch_keeps_original_work_stable_and_legacy_explicit():
    from demiflow.execution.contracts import dataflow_kinds as kinds
    identity = dict(action_id='action', node_id='a'*64, work_id='b'*64, partition='partition', ordinal=0)
    key = kinds.native_batch_key(**identity)
    assert key != kinds.native_batch_key(**dict(identity, work_id='c'*64))
    assert kinds.native_batch_operation_id(**identity, operation='read') != kinds.native_batch_operation_id(**identity, operation='bind')
    assert kinds.native_work_scope('a'*64, 'partition', 'b'*64, slot=2) == ('a'*64, 'partition', 'b'*64, 2)
    request = dict(schema=kinds.NATIVE_BATCH_SCHEMA, work_id='b'*64, partition='partition', ordinal=0,
                   members=[['d'*64, 'e'*64], ['d'*64, 'e'*64]])
    assert len(kinds.validate_native_batch_membership(request, bounds=bounds(), max_members=2)['members']) == 2
    legacy = dict(request, schema=kinds.NATIVE_BATCH_LEGACY_SCHEMA); del legacy['work_id']
    with pytest.raises(d.DataflowError, match='INCOMPATIBLE_HISTORY'):
        kinds.validate_native_batch_membership(legacy, bounds=bounds())
    assert 'work_id' not in kinds.validate_native_batch_membership(legacy, bounds=bounds(), allow_legacy=True)


def test_resource_isolation_and_lifecycle_are_passive_closed_facts():
    from demiflow.resources.contracts import ResourceProfile, required_isolation, ResourceError
    from demiflow.execution.contracts.operator_execution import validate_operator_lifecycle
    profile = ResourceProfile({'cpu_millis': 1, 'memory_bytes': 1024}, requirements={'isolation': ['tree', 'process', 'tree']})
    assert required_isolation(profile) == ('process', 'tree')
    assert required_isolation(replace(profile, requirements={})) == ()
    with pytest.raises(ResourceError): required_isolation(replace(profile, requirements={'isolation': 1}))
    hooks = dict.fromkeys(('start', 'astart', 'astop', 'close', 'aclose'), False)
    fact = dict(schema='demiflow.operator_lifecycle.v1', resolution='static', hooks=hooks)
    validate_operator_lifecycle(fact)
    with pytest.raises(d.DataflowError): validate_operator_lifecycle(dict(fact, hooks=dict(hooks, start=1)))
    with pytest.raises(d.DataflowError): validate_operator_lifecycle(dict(fact, hooks=dict(hooks, start=None)))
    validate_operator_lifecycle(dict(fact, resolution='after_construct', hooks=dict(hooks, start=None)))


def test_physical_domain_cross_checks_match_constructor_and_wire():
    stages = tuple(make('StageSpec', stage_id=name, occurrences=(name*64,), partitions=(name,)) for name in ('a', 'b'))
    splits = tuple(make('SourceSplit', source_id=name*64, split_id=split*64) for name, split in (('a', 'c'), ('b', 'd')))
    policies = {name*64: policy(domain_id=name*64, occurrences=(source*64,), source_split_ids=(split*64,))
                for name, source, split in (('e', 'a', 'c'), ('f', 'b', 'd'))}
    physical = make('PhysicalDataflow', schema='demiflow.physical_dataflow.v7', stages=stages, splits=splits,
        chunk_policies=policies, checkpoint_storage_bytes=1, exchanges=(), bounds=bounds())
    raw = wire.encode_wire(physical, type_name='PhysicalDataflow', bounds=bounds())
    assert wire.decode_wire(raw, type_name='PhysicalDataflow', bounds=bounds()) == physical
    for bad in (replace(policies['e'*64], source_split_ids=('d'*64,)),
                replace(policies['e'*64], source_split_ids=('c'*64, 'd'*64))):
        with pytest.raises(d.DataflowError):
            replace(physical, chunk_policies={**policies, bad.domain_id: bad})
    payload = json.loads(raw)['payload']
    payload['splits'][0]['source_id'] = 'b'*64
    with pytest.raises(d.DataflowError): wire._validate_payload(payload, 'PhysicalDataflow')


def test_all_six_historical_v3_frontier_families_preserve_only_real_roots():
    from dataclasses import asdict
    from demiflow.execution.contracts.worker_frontier import worker_frontier_roots
    # Field families extracted from original writers 401a84fd,786d93ac,
    # 5660f260,2b981523,d17fae5e,8dda9a26; never a new runtime frontier.
    value = dict(schema='demiflow.worker-frontier.v3', nodes=[], splits=[], inputs=[], closed_inputs=[], closed_outputs=[])
    assert worker_frontier_roots(value, bounds=bounds()) == ()
    record_ref = make('ArtifactRef', media_type='application/x-demiflow-record-v3')
    seal_ref = make('ArtifactRef', media_type='application/x-demiflow-finite-scope-v3')
    delivery = dict(delivery_id='a'*64, producer_partition='p0', target_partition='p1', edge_id='b'*64,
                    record_id='c'*64, sequence=1, route_epoch=0, route_sequence=1, ref=asdict(record_ref))
    value.update(durable_deliveries={'a'*64: delivery}, emitted_eoi=[], metrics={'node': {'rows_input': 1, 'rows_output': 1}},
                 event_sequence=1, consumed_deliveries=[])
    assert worker_frontier_roots(value, bounds=bounds()) == (record_ref,)
    for field, content in [('finished_ports', []), ('memory_frontiers', {'edge': {'producer': 1}})]:
        value[field] = content
        assert worker_frontier_roots(value, bounds=bounds()) == (record_ref,)
    value['finite_reads'] = {'edge': {'seal_ref': asdict(seal_ref), 'positions': {'producer': 1}}}
    assert worker_frontier_roots(value, bounds=bounds()) == (record_ref, seal_ref)
    value['fixed_key_batches'] = True
    value['consumed_deliveries'] = {'d'*64: 'channel'}
    assert worker_frontier_roots(value, bounds=bounds()) == (record_ref, seal_ref)
    bad = dict(value, metrics={'node': {'rows_input': 1, 'rows_output': asdict(record_ref)}})
    with pytest.raises(d.DataflowError): worker_frontier_roots(bad, bounds=bounds())

    with pytest.raises(d.DataflowError): worker_frontier_roots(dict(value, transport_tails={}), bounds=bounds())
    bad = dict(value, durable_deliveries={'a'*64: dict(delivery, block=asdict(record_ref))})
    with pytest.raises(d.DataflowError): worker_frontier_roots(bad, bounds=bounds())


def material_capture_fixture():
    from demiflow.execution.contracts import local_boundary as boundary
    work = make('PartitionWork')
    lease = make('WorkerLease', stage_id=work.stage_id, partition_ids=(work.partition_id,))
    edge = make('ExchangeSpec', edge_id='e'*64, producer_partitions=('upstream',), consumer_partitions=(work.partition_id,), route_epoch=1)
    assignment = make('WorkerAssignment', schema='demiflow.dataflow_assignment.v8', bounds=bounds(), lease=lease,
        stages=(make('StageSpec', stage_id=work.stage_id, partitions=(work.partition_id,)),), inputs=(edge,))
    coordinates = dict(plan_revision=assignment.plan_revision, stage_id=work.stage_id, partition_id=work.partition_id)
    gap = dict(edge_id=edge.edge_id, producer_partition='upstream', target_partition=work.partition_id,
               route_epoch=1, downstream_boundary='d'*64, start_range=coverage())
    cut_id = 'a'*64
    root = boundary.checkpoint_storage_key(assignment.action_id, cut_id)
    capture_id = boundary.checkpoint_gap_capture_key(root, **coordinates,
        **{k: v for k, v in gap.items() if k != 'start_range'}, work_id=work.work_id,
        allocation_id=lease.allocation_id, boot_id=lease.boot_id, assignment_epoch=2)
    binding = dict(schema='demiflow.checkpoint_capture.v1', cut_key=root, cut_id=cut_id,
        unit_id=boundary.checkpoint_logical_unit_id(**coordinates), plan_revision=assignment.plan_revision,
        role='material_only', request_digest='f'*64, completed=[], gap=gap,
        works=[dict(work_id=work.work_id, work_digest=wire.wire_digest(work, 'PartitionWork', bounds()),
                    allocation_id=lease.allocation_id, boot_id=lease.boot_id, assignment_epoch=2, allocation_scope_id=None)])
    return work, assignment, capture_id, binding


def test_material_capture_has_no_synthetic_cut_and_installed_ack_matches_binding():
    from demiflow.execution.contracts import checkpoint_control as control, checkpoint_gap_control as gap
    work, assignment, capture_id, binding = material_capture_fixture()
    value = control.checkpoint_capture_command(None, capture_id=capture_id, role='material_only',
        work_id=work.work_id, assignment_epoch=2, deadline_ms=1000, gap_binding=None, native_binding=binding, bounds=bounds())
    assert 'cut_wire' not in value and 'gap_binding' not in value
    command = control.decode_checkpoint_capture_command(value, bounds=bounds())
    assert command.cut is None and command.cut_id == binding['cut_id']
    control.validate_checkpoint_capture_owner(command, assignment=assignment, work=work, assignment_epoch=2)
    assert control.checkpoint_bundle_members(command, bounds=bounds()) == {work.work_id: 2}
    payload = gap.checkpoint_capture_installed(command, allocation_id=assignment.lease.allocation_id,
        boot_id=assignment.lease.boot_id, bounds=bounds())
    event = make('WorkerEvent', schema='demiflow.dataflow_event.v4', kind='checkpoint_capture_installed',
        work_id=work.work_id, assignment_epoch=2, allocation_id=assignment.lease.allocation_id,
        boot_id=assignment.lease.boot_id, payload=payload, payload_ref=None)
    decoded = wire.decode_wire(wire.encode_wire(event, type_name='WorkerEvent', bounds=bounds()), type_name='WorkerEvent', bounds=bounds())
    assert gap.decode_checkpoint_capture_installed(decoded, command=command, bounds=bounds())['binding_digest'] == payload['binding_digest']
    with pytest.raises(d.DataflowError, match='FENCED'):
        gap.decode_checkpoint_capture_installed(decoded, command=replace(command, capture_id='b'*64), bounds=bounds())
    with pytest.raises(d.DataflowError):
        control.decode_checkpoint_capture_command(dict(value, cut_wire='fake'), bounds=bounds())
    bad = d.thaw_json(command.native_binding); bad['gap']['start_range']['through_route'] = 1
    with pytest.raises(d.DataflowError):
        control.decode_checkpoint_capture_command(dict(value, native_binding=bad), bounds=bounds())


def test_captured_v8_keeps_frozen_disjoint_processed_and_pending_ranges():
    from demiflow.execution.contracts import checkpoint_gap_control as gap, checkpoint_control as control
    projection = dict(schema=gap.INPUT_BOUNDARY_SCHEMA, cut_id='a'*64, capture_id='b'*64, work_id='c'*64,
        assignment_epoch=1, boundary_digest='d'*64,
        streams=[dict(stream=edge(), processed=coverage(rows=((0,1),)), pending=coverage(rows=((1,2),)))])
    frozen = gap.decode_checkpoint_input_boundary(projection, bounds=bounds())
    assert frozen['streams'][0]['pending']['blocks'][0]['rows'] == ((1, 2),)
    event = make('WorkerEvent', schema=gap.CAPTURED_EVENT_SCHEMA, kind='checkpoint_captured',
        work_id='c'*64, assignment_epoch=1, payload_ref=None, payload=dict(cut_id='a'*64, capture_id='b'*64,
        boundary_digest='d'*64, output_frontier={'work_id': 'c'*64, 'outputs': []}, source_window_usage=[], input_boundary=projection))
    raw = wire.encode_wire(event, type_name='WorkerEvent', bounds=bounds())
    decoded = wire.decode_wire(raw, type_name='WorkerEvent', bounds=bounds())
    assert control.decode_checkpoint_captured(decoded, bounds=bounds())['input_boundary'] == frozen
    frame = json.loads(raw); frame['payload']['payload']['input_boundary']['streams'][0]['pending'] = coverage(rows=((0,1),))
    with pytest.raises(d.DataflowError, match='overlap'):
        wire._validate_payload(frame['payload'], 'WorkerEvent')


def test_saver_set_is_closed_canonical_and_not_an_append_authority():
    from demiflow.execution.contracts.checkpoint_gap_control import decode_checkpoint_saver_set
    value = dict(schema='demiflow.checkpoint_saver_set.v1', stream=edge(), boundary_digest='a'*64, closed=True,
        members=[dict(capture_id='b'*64, binding_digest='c'*64, gap_digest='d'*64)])
    assert decode_checkpoint_saver_set(value, bounds=bounds())['closed'] is True
    with pytest.raises(d.DataflowError): decode_checkpoint_saver_set(dict(value, closed=1), bounds=bounds())
    with pytest.raises(d.DataflowError): decode_checkpoint_saver_set(dict(value, members=value['members']*2), bounds=bounds())


def test_gap_adoption_preserves_partial_block_and_exact_ack():
    from demiflow.execution.contracts import checkpoint_gap_control as control
    gap = dict(stream=edge(), downstream_boundary='d'*64, coverage=coverage(),
               recovery={'kind': 'material', 'materials': [material(row_start=1)]})
    command = control.checkpoint_gap_adopt(cut_id='a'*64, capture_id='b'*64, work_id='c'*64,
        assignment_epoch=2, boundary_digest='d'*64, material_capture_id='e'*64,
        binding_digest='f'*64, gap=gap, bounds=bounds())
    reply = control.checkpoint_gap_adopted(command, bounds=bounds())
    event = make('WorkerEvent', schema='demiflow.dataflow_event.v4', kind='checkpoint_gap_adopted',
        work_id='c'*64, assignment_epoch=2, payload=reply, payload_ref=None)
    restored = wire.decode_wire(wire.encode_wire(event, type_name='WorkerEvent', bounds=bounds()),
        type_name='WorkerEvent', bounds=bounds())
    assert control.decode_checkpoint_gap_adopted(restored, command=command, bounds=bounds())['gap_digest'] == command['gap_digest']
    with pytest.raises(d.DataflowError):
        control.decode_checkpoint_gap_adopted(restored, command=dict(command, binding_digest='0'*64), bounds=bounds())
    wrong = json.loads(json.dumps(command)); wrong['gap']['recovery']['materials'][0]['block_row_start'] = 0
    with pytest.raises(d.DataflowError): control.decode_checkpoint_gap_adopt(wrong, bounds=bounds())


def test_completion_format_proof_covers_encoded_retained_and_parse_peak():
    from test_module_16_source_completion import source_completion
    from demiflow.execution.contracts.completion_bounds import (
        COMPLETION_FIELDS, CompletionMemberLimit, work_completion_format_bound, validate_work_completion_limits)
    from demiflow.execution.contracts.control_memory import owned_control_memory, control_frame_memory
    value = source_completion()
    limits = {name: CompletionMemberLimit(1, 4096, 128) for name in COMPLETION_FIELDS}
    proof = validate_work_completion_limits(value, limits, bounds=bounds())
    raw = wire.encode_wire(value, type_name='WorkCompletion', bounds=bounds())
    retained = owned_control_memory(value, maximum=proof.peak_bytes)
    assert len(raw) <= proof.encoded_bytes
    assert retained <= proof.decoded_resident_bytes
    assert control_frame_memory(raw) + retained + len(raw) <= proof.decode_peak_bytes
    assert work_completion_format_bound(dict(limits, channels=None)) is None
    assert work_completion_format_bound(None) is None
    with pytest.raises(d.DataflowError): validate_work_completion_limits(value, dict(limits, sources=CompletionMemberLimit(0,0,0)), bounds=bounds())
    with pytest.raises(d.DataflowError): validate_work_completion_limits(value, dict(limits, sources=CompletionMemberLimit(1,1,1)), bounds=bounds())
    with pytest.raises(d.DataflowError): work_completion_format_bound({})
    with pytest.raises(d.DataflowError): CompletionMemberLimit(True, 1, 1)


def terminal_consumption_fixture():
    from dataclasses import asdict
    from demiflow.execution.contracts.terminal_prefix import CONSUMPTION_SCHEMA
    ref = make('ArtifactRef', media_type='application/x-demiflow-sink-manifest-v3')
    return dict(schema=CONSUMPTION_SCHEMA, action_id='action', plan_id='a'*64, plan_revision=1,
        cut_id='9'*64, domain_id='b'*64, sink_id='sink', terminal_id='terminal', action_kind='take',
        limit=3, accepted_rows=3, satisfied=True,
        ranges=[dict(work_id='c'*64, split_ordinal=0, chunk_ordinal=0, last_in_split=False,
                     start=1, end=3, total_rows=5, data_ref=asdict(ref))])


def test_terminal_prefix_roundtrip_retains_prior_root_and_keeps_partial_work():
    from demiflow.execution.contracts import terminal_prefix as prefix
    facts = terminal_consumption_fixture()
    prior_ref = dict(facts['ranges'][0]['data_ref'], digest='f'*64, key='prior')
    value = prefix.qualify_terminal_prefix(facts, prior_ack=dict(commit_id='d'*64, cut_id='8'*64, sequence=0),
        confirmed_work={'c'*64: prior_ref}, bounds=bounds())
    output = make('DrainedDomainOutput', schema='demiflow.drained_domain_output.v2', cut_id='9'*64,
        domain_id='b'*64, sink_id='sink', row_count=2, completion='terminal_satisfied', terminal_prefix=value)
    raw = wire.encode_wire(output, type_name='DrainedDomainOutput', bounds=bounds())
    assert json.loads(raw)['schema'] == 'demiflow.runtime_wire.v6'
    assert wire.decode_wire(raw, type_name='DrainedDomainOutput', bounds=bounds()) == output
    assert d.ArtifactRef(**prior_ref) in prefix.terminal_prefix_roots(output.terminal_prefix)
    assert prefix.terminal_prefix_consumed_work_ids(value) == frozenset()
    assert prefix.terminal_domain_consumed([('b'*64,'terminal_satisfied',value)]) == {'b'*64: frozenset()}
    with pytest.raises(d.DataflowError):
        prefix.qualify_terminal_prefix(facts, prior_ack=None, confirmed_work={'c'*64: prior_ref}, bounds=bounds())
    with pytest.raises(d.DataflowError):
        prefix.qualify_terminal_prefix(facts, prior_ack=None, confirmed_work={}, bounds=bounds())
    bad = json.loads(raw); bad['payload']['terminal_prefix']['limit'] = 4
    with pytest.raises(d.DataflowError): wire._validate_payload(bad['payload'], 'DrainedDomainOutput')
    with pytest.raises(d.DataflowError): replace(output, row_count=3)
    old = make('DrainedDomainOutput', completion='terminal_satisfied')
    assert 'terminal_prefix' not in json.loads(wire.encode_wire(old, type_name='DrainedDomainOutput', bounds=bounds()))['payload']


def test_terminal_stop_control_binds_same_work_birth_and_completion_digest():
    from demiflow.execution.contracts import terminal_prefix as prefix
    from demiflow.execution.contracts.local_boundary import COMPLETED_BOUNDARY_MEDIA
    facts = terminal_consumption_fixture(); del facts['cut_id']; facts['schema'] = prefix.SATISFACTION_SCHEMA
    work = make('PartitionWork')
    assignment = make('WorkerAssignment', action_id=facts['action_id'], plan_id=facts['plan_id'], plan_revision=1)
    command = prefix.terminal_satisfied_command(facts, run_id=assignment.run_id, allocation_id=assignment.lease.allocation_id,
        boot_id=assignment.lease.boot_id, work=work, assignment_epoch=2, bounds=bounds())
    prefix.validate_terminal_stop_owner(command, assignment=assignment, work=work, assignment_epoch=2, bounds=bounds())
    with pytest.raises(d.DataflowError): prefix.validate_terminal_stop_owner(command, assignment=assignment, work=work, assignment_epoch=3, bounds=bounds())
    done = make('WorkCompletion', schema=d.WORK_COMPLETION_SCHEMA_V3, completion_reason='terminal_satisfied',
        action_id=facts['action_id'], plan_id=facts['plan_id'], plan_revision=facts['plan_revision'],
        source_window_usage=(), boundary_ref=make('ArtifactRef', media_type=COMPLETED_BOUNDARY_MEDIA),
        terminal_stop_digest=command['satisfaction_digest'])
    decoded = wire.decode_wire(wire.encode_wire(done, type_name='WorkCompletion', bounds=bounds()), type_name='WorkCompletion', bounds=bounds())
    prefix.validate_terminal_completion_stop(decoded, facts, bounds=bounds())
    with pytest.raises(d.DataflowError): prefix.validate_terminal_completion_stop(replace(done, terminal_stop_digest=None), facts, bounds=bounds())
    with pytest.raises(d.DataflowError): prefix.freeze_terminal_prefix(dict(facts, satisfied=False), bounds=bounds())
    with pytest.raises(d.DataflowError): prefix.freeze_terminal_prefix(dict(facts, ranges=facts['ranges']*2), bounds=bounds())


def test_physical_restore_index_roundtrip_exact_work_and_k3():
    from dataclasses import asdict
    from demiflow.execution.contracts import restore_index as index
    from demiflow.execution.contracts.worker import worker_restore_payload, validate_payload
    work = make('PartitionWork')
    image_ref = make('ArtifactRef', media_type='application/x-demiflow-recovery-image-v3')
    restore = make('ArtifactRef', key='work-restore')
    value = dict(schema=index.LEGACY_SCHEMA, run_id='run', action_id='action', plan_id='a'*64,
        plan_revision=1, commit_id='b'*64, image_ref=asdict(image_ref), members=[dict(
            participant_id=wire.compute_participant_id(work.stage_id, work.partition_id),
            work_id=work.work_id, stage_id=work.stage_id, partition_id=work.partition_id,
            work_digest=wire.wire_digest(work, 'PartitionWork', bounds()), restore_ref=asdict(restore))])
    raw = index.encode_restore_index(value, bounds=bounds())
    ref = make('ArtifactRef', digest=hashlib.sha256(raw).hexdigest(), size_bytes=len(raw), media_type=index.LEGACY_MEDIA)
    binding = index.restore_index_binding(value, index_ref=ref, bounds=bounds())
    loaded = index.decode_restore_index(raw, binding=binding, bounds=bounds())
    index.validate_indexed_work_restore(loaded, work=work, restore_ref=restore, action_id='action',
        plan_id='a'*64, plan_revision=1, bounds=bounds())
    assignment = make('WorkerAssignment', run_id='run', action_id='action', plan_id='a'*64,
        plan_revision=1, restore_refs=(), restore_index=binding, bounds=bounds())
    restored = wire.decode_wire(wire.encode_wire(assignment, type_name='WorkerAssignment', bounds=bounds()), type_name='WorkerAssignment', bounds=bounds())
    assert restored == assignment
    payload = worker_restore_payload(assignment)
    assert payload['restore_point'] == {'checkpoint_id': 'b'*64}
    validate_payload('Restore', payload)
    with pytest.raises(Exception): validate_payload('Restore', dict(payload, state_refs=[]))
    with pytest.raises(d.DataflowError): replace(assignment, restore_refs=(image_ref,))
    with pytest.raises(d.DataflowError): index.decode_restore_index(raw+b' ', binding=binding, bounds=bounds())
    with pytest.raises(d.DataflowError): index.validate_indexed_work_restore(loaded, work=work,
        restore_ref=replace(restore, key='unrelated'), action_id='action', plan_id='a'*64, plan_revision=1, bounds=bounds())
    with pytest.raises(d.DataflowError): index.freeze_restore_index(dict(value, members=value['members']*2), bounds=bounds())


def test_whole_finite_authority_requires_fixed_ref_and_complete_original_scope():
    from demiflow.execution.contracts.whole_finite_input import WholeFiniteSeal, validate_whole_finite_inputs
    from demiflow.execution.contracts.record_codec import SEAL_MEDIA_TYPE
    work = make('PartitionWork')
    spec = make('ExchangeSpec', edge_id='e'*64, mode='finite_sealed', scope_id='scope',
        producer_partitions=('one','two'), consumer_partitions=(work.partition_id,), route_epoch=4)
    ref = make('ArtifactRef', media_type=SEAL_MEDIA_TYPE)
    members = tuple(make('ProducerCompletion', partition_id=part, generation=4, status='succeeded') for part in ('one','two'))
    seal = WholeFiniteSeal(ref, 'scope', members)
    with pytest.raises(d.DataflowError): validate_whole_finite_inputs(work, inputs=(spec,), seals={spec.edge_id: seal}, bounds=bounds())
    work = replace(work, input_refs=(ref,))
    assert validate_whole_finite_inputs(work, inputs=(spec,), seals={spec.edge_id: seal}, bounds=bounds()) == (ref,)
    for changed in (replace(seal, members=members[:1]), replace(seal, members=members*2),
                    replace(seal, members=(replace(members[0], generation=3), members[1])),
                    replace(seal, scope_id='wrong')):
        with pytest.raises(d.DataflowError): validate_whole_finite_inputs(work, inputs=(spec,), seals={spec.edge_id: changed}, bounds=bounds())
    assert validate_whole_finite_inputs(replace(work,input_refs=()), inputs=(), seals={}, bounds=bounds()) == ()


def test_child_inventory_pages_bind_same_revision_and_unknown_legacy_coverage():
    from demiflow.resources.contracts import validate_child_process_page, validate_process_exit_coverage, ResourceError
    birth = d.thaw_json(vars(birth_fixture()))
    owner = {key: birth[key] for key in ('run_id','attempt','fence','scope_id','allocation_id','boot_id')}
    member = dict(intent_id='intent', owner=owner, occurrence_id='a'*64, birth=birth, exit_proof=None)
    cursor = dict(schema='demiflow.child_process_cursor.v1', allocation_id='allocation',
        inventory_revision='b'*64, offset=1, total_count=2, coverage='complete_v3', last_intent_id='intent')
    page = dict(schema='demiflow.child_process_page.v1', allocation_id='allocation', inventory_revision='b'*64,
        members=[member], next_cursor=cursor, total_count=2, coverage='complete_v3')
    assert validate_child_process_page(page, allocation_id='allocation', bounds=bounds())['coverage'] == 'complete_v3'
    last = dict(page, members=[dict(member, intent_id='later', birth=None)], next_cursor=None)
    assert validate_child_process_page(last, allocation_id='allocation', after=cursor, bounds=bounds())['next_cursor'] is None
    with pytest.raises(ResourceError): validate_child_process_page(dict(last, inventory_revision='c'*64), allocation_id='allocation', after=cursor,bounds=bounds())
    with pytest.raises(ResourceError): validate_child_process_page(dict(last,members=[member]), allocation_id='allocation', after=cursor,bounds=bounds())
    old = dict(page, members=[], next_cursor=None, total_count=0, coverage='legacy_unknown')
    assert validate_child_process_page(old, allocation_id='allocation', bounds=bounds())['coverage'] == 'legacy_unknown'
    proof = dict(schema='demiflow.process_exit_coverage.v1', allocation_id='allocation',boot_id='boot',
        inventory_revision='b'*64, coverage='legacy_unknown', total_count=0, verified_intents=0,
        parent_gone=True, unit_empty=False, evidence_ref='evidence')
    with pytest.raises(ResourceError): validate_process_exit_coverage(proof, allocation_id='allocation',boot_id='boot')
    assert validate_process_exit_coverage(dict(proof,unit_empty=True),allocation_id='allocation',boot_id='boot')['unit_empty']
    assert validate_process_exit_coverage(dict(proof,coverage='complete_v3'),allocation_id='allocation',boot_id='boot')['total_count'] == 0


def test_source_native_identity_preserves_original_records_without_row_id():
    from demiflow.execution.contracts.source_native import SourceNativeIdentity
    position = dict(version=4, fragment_id=3, row_offset=7)
    fact = SourceNativeIdentity('a'*64, position, 7, None)
    position['row_offset'] = 8
    assert fact.source_position['row_offset'] == 7 and 'row_id' not in fact.source_position
    with pytest.raises(TypeError): fact.source_position['row_id'] = 1
    with pytest.raises(d.DataflowError): SourceNativeIdentity('a'*64, {}, True, None)


def test_current_work_window_never_sums_allowed_stage_templates():
    from types import SimpleNamespace
    # Isolated passive stage facts exercise selection without changing grants.
    a = SimpleNamespace(stage_id='a',partitions=('p',),work_buffer_bytes=100)
    b = SimpleNamespace(stage_id='b',partitions=('q',),work_buffer_bytes=200)
    assignment = SimpleNamespace(stages=(a,b))
    work = make('PartitionWork',stage_id='b',partition_id='q')
    assert d.stage_work_buffer_bytes(assignment) is None
    assert d.stage_work_buffer_bytes(assignment, work=work) == 200
    with pytest.raises(d.DataflowError): d.stage_work_buffer_bytes(assignment,work=replace(work,partition_id='p'))
