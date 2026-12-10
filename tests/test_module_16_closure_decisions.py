"""Closure ruling: real neutral providers; no production authority substitutes."""
from dataclasses import asdict, replace
import hashlib
import inspect
import json
import tracemalloc

import pytest

from demiflow.execution.contracts import dataflow as d, dataflow_codec as wire
from demiflow.execution.contracts import program_loading as loading, restore_index as index
from demiflow.execution.contracts import recovery_member_origin as origin
from demiflow.execution.contracts.control_json import control_document_format_bound, control_document_decode_bound
from demiflow.execution.contracts.local_boundary import checkpoint_gap_capture_key, decode_checkpoint_capture_binding
from demiflow.execution.contracts.recovery_contract import identity, document
from test_runtime_v3_c import bounds, make
from test_module_16_fixtures import image

B = bounds()


def program(**changes):
    fields = dict(schema=loading.SCHEMA, manifest_ref=make('ArtifactRef', media_type=loading.PROGRAM_MEDIA),
        mode='pickle', payload_ref=make('ArtifactRef', key='payload'),
        source_refs={'package:data/path.bin': make('ArtifactRef', key='source')},
        shared_owner=None, decoder_profile='bounded-pickle-cpython-314-helpers-v1',
        retained_bytes=100, decode_peak_bytes=200)
    return d.ProgramLoadFacts(**dict(fields, **changes))


def test_loading_graph_wire_roots_manifest_projection_and_original_business_identity():
    fact = program(); node = make('GraphNode', program_ref=fact.manifest_ref)
    old = make('DataflowGraph', nodes=(node,))
    oldraw = wire.encode_wire(old, type_name='DataflowGraph', bounds=B)
    graph = replace(old, schema='demiflow.dataflow_graph.v5', program_loads={node.occurrence_id: fact})
    raw = wire.encode_wire(graph, type_name='DataflowGraph', bounds=B)
    assert json.loads(raw)['schema'] == 'demiflow.runtime_wire.v13'
    assert wire.decode_wire(raw, type_name='DataflowGraph', bounds=B) == graph
    assert wire.compute_graph_digest(graph) == wire.compute_graph_digest(old)
    assert wire.encode_wire(old, type_name='DataflowGraph', bounds=B) == oldraw
    assert set(wire.wire_artifact_roots(json.loads(raw), type_name='DataflowGraph', bounds=B)) == {
        fact.manifest_ref, fact.payload_ref, *fact.source_refs.values()}
    projection = loading.program_load_manifest_projection(fact, bounds=B)
    assert 'manifest_ref' not in projection
    assert loading.validate_program_load_manifest(fact, manifest_ref=fact.manifest_ref, loading=projection, bounds=B) is fact
    with pytest.raises(d.DataflowError):
        loading.validate_program_load_manifest(fact, manifest_ref=fact.manifest_ref,
            loading=dict(projection, retained_bytes=99), bounds=B)
    with pytest.raises(TypeError): graph.program_loads[node.occurrence_id] = fact
    with pytest.raises(TypeError): fact.source_refs['another'] = fact.payload_ref
    for bad in (dict(graph.program_loads, extra=fact), {}, None):
        with pytest.raises(d.DataflowError): replace(graph, program_loads=bad)
    with pytest.raises(d.DataflowError): replace(old, program_loads={})
    frame = json.loads(raw); frame['schema'] = 'demiflow.runtime_wire.v12'
    with pytest.raises(d.DataflowError): wire.decode_wire(document(frame), type_name='DataflowGraph', bounds=B)


def test_loading_preserves_jobs_and_value_edges_and_unknown_is_not_zero():
    fact = program(decoder_profile=None, retained_bytes=None, decode_peak_bytes=None)
    job = make('FitJobNode', program_ref=fact.manifest_ref)
    old = make('DataflowGraph', schema='demiflow.dataflow_graph.v4', jobs=(job,), value_edges=(make('ValueEdge'),))
    graph = replace(old, schema='demiflow.dataflow_graph.v5', program_loads={job.occurrence_id: fact})
    result = wire.decode_wire(wire.encode_wire(graph, type_name='DataflowGraph', bounds=B), type_name='DataflowGraph', bounds=B)
    assert result.jobs == old.jobs and result.value_edges == old.value_edges
    assert result.program_loads[job.occurrence_id].retained_bytes is None
    assert wire.compute_graph_digest(result) == wire.compute_graph_digest(old)
    live = program(mode='thread_live', payload_ref=None)
    assert live.decode_peak_bytes == 200


def test_shared_loading_keeps_complete_original_members_and_payload():
    a, b = 'a'*64, 'b'*64
    config = {'shared_actor': dict(owner=a, members=[a, b], state_owner=b)}
    first = program(shared_owner=a)
    second = replace(first, manifest_ref=replace(first.manifest_ref, digest='c'*64, key='second'), decode_peak_bytes=300)
    nodes = tuple(make('GraphNode', occurrence_id=occurrence, program_ref=fact.manifest_ref,
        kernel=replace(make('KernelSpec'), configuration=config)) for occurrence, fact in ((a, first), (b, second)))
    graph = make('DataflowGraph', schema='demiflow.dataflow_graph.v5', nodes=nodes, program_loads={a: first, b: second})
    assert wire.decode_wire(wire.encode_wire(graph, type_name='DataflowGraph', bounds=B), type_name='DataflowGraph', bounds=B) == graph
    with pytest.raises(d.DataflowError):
        replace(graph, program_loads={a: first, b: replace(second, payload_ref=make('ArtifactRef', key='other'))})
    changed = replace(nodes[1], kernel=replace(nodes[1].kernel, configuration={
        'shared_actor': dict(owner=a, members=[a, b, 'd'*64], state_owner=b)}))
    with pytest.raises(d.DataflowError): replace(graph, nodes=(nodes[0], changed))


def test_loading_graph_rejects_active_subclasses_before_reading_fields():
    class ActiveNode(d.GraphNode):
        def __getattribute__(self, name):
            raise AssertionError('A neutral loading query executed a caller hook')
    node = object.__new__(ActiveNode)
    with pytest.raises(d.DataflowError):
        make('DataflowGraph', schema='demiflow.dataflow_graph.v5', nodes=(node,), program_loads={})


@pytest.mark.parametrize('change', [dict(mode='other'), dict(payload_ref=None),
    dict(mode='thread_live'), dict(decoder_profile=None), dict(retained_bytes=-1),
    dict(decode_peak_bytes=99), dict(retained_bytes=True), dict(decode_peak_bytes=2**63),
    dict(manifest_ref=make('ArtifactRef')), dict(source_refs={'x': {}})])
def test_loading_rejects_unproven_or_conflicting_facts(change):
    with pytest.raises(d.DataflowError): program(**change)


def original():
    saved = image(); contribution, = saved.contributions
    work = saved.cut.work_specs[contribution.work_id]
    return dict(schema=origin.SCHEMA, run_id='run', action_id='action-1', plan_id='a'*64,
        plan_revision=0, origin_commit_id=saved.commit_id, origin_sequence=saved.cut.sequence,
        origin_cut_id=saved.cut.cut_id, origin_image_digest='9'*64,
        participant_id=contribution.participant_id, work=work,
        assignment_epoch=contribution.assignment_epoch, contribution=contribution)


def test_minimal_origin_round_trip_typed_roots_no_historical_image_chain():
    value = original(); small = replace(B, max_resident_bytes=1 << 20)
    raw = origin.encode_recovery_member_origin(value, bounds=small)
    decoded = origin.decode_recovery_member_origin(raw, bounds=small)
    assert dict(decoded) == value
    assert origin.encode_recovery_member_origin(decoded, bounds=small) == raw
    expected = {value['work'].chunk.input_ref, value['contribution'].local_boundary_ref}
    assert set(origin.recovery_member_origin_roots(value, bounds=small)) == expected
    assert set(origin.recovery_member_origin_roots(json.loads(raw), bounds=small)) == expected
    assert set(origin.recovery_member_origin_roots(raw, bounds=small)) == expected
    # Fixed A/B shape over successive origin generations cannot introduce a
    # full image or origin edge: only provenance digests change, same roots/size.
    for generation in range(2, 10):
        successor = dict(value, origin_commit_id=str(generation)*64,
            origin_sequence=generation, origin_image_digest=str(generation)*64)
        encoded = origin.encode_recovery_member_origin(successor, bounds=small)
        assert len(encoded) == len(raw)
        assert set(origin.recovery_member_origin_roots(encoded, bounds=small)) == expected


@pytest.mark.parametrize('field,value', [('assignment_epoch', 2), ('origin_cut_id', '0'*64),
    ('participant_id', 'other'), ('action_id', 'another'), ('source_frontier', {}),
    ('origin_image_digest', {'digest': '9'*64})])
def test_origin_rejects_changed_identity_and_extra_ancestry(field, value):
    with pytest.raises(d.DataflowError): origin.encode_recovery_member_origin(dict(original(), **{field: value}), bounds=B)


@pytest.mark.parametrize('media', ['application/x-demiflow-recovery-image-v3', origin.MEDIA, index.MEDIA])
def test_origin_cannot_hide_an_ancestor_in_a_typed_material(media):
    value = original()
    value['contribution'] = replace(value['contribution'], buffers=(make('ArtifactRef', media_type=media),))
    with pytest.raises(d.DataflowError): origin.encode_recovery_member_origin(value, bounds=B)


@pytest.mark.parametrize('proxy', [False, True])
def test_origin_projection_rejects_active_mappings_without_callbacks(proxy):
    from types import MappingProxyType
    class ActiveMapping(dict):
        def get(self, *args):
            raise AssertionError('A typed root projection executed a caller hook')
    value = ActiveMapping(original())
    if proxy: value = MappingProxyType(value)
    with pytest.raises(d.DataflowError): origin.recovery_member_origin_roots(value, bounds=B)


def test_restore_index_v3_has_distinct_origin_semantics_and_exact_format_proof():
    value = original(); work = value['work']
    raw = origin.encode_recovery_member_origin(value, bounds=B)
    prior = d.ArtifactRef(hashlib.sha256(raw).hexdigest(), len(raw), 'run', 'origin', origin.MEDIA)
    current = make('ArtifactRef', media_type='application/x-demiflow-recovery-image-v3')
    restore = make('ArtifactRef', key='restore')
    member = dict(participant_id=value['participant_id'], work_id=work.work_id, stage_id=work.stage_id,
        partition_id=work.partition_id, work_digest=wire.wire_digest(work, 'PartitionWork', B),
        restore_ref=asdict(restore), phase='parked', origin_commit_id=value['origin_commit_id'],
        origin_image_ref=asdict(prior), prior_assignment_epoch=value['assignment_epoch'])
    doc = dict(schema=index.SCHEMA, run_id='run', action_id='action-1', plan_id='a'*64,
        plan_revision=0, commit_id='1'*64, image_ref=asdict(current), members=[member])
    raw = index.encode_restore_index(doc, bounds=B)
    indexref = d.ArtifactRef(hashlib.sha256(raw).hexdigest(), len(raw), 'run', 'index', index.MEDIA)
    binding = index.restore_index_binding(doc, index_ref=indexref, bounds=B)
    assert binding['schema'] == index.BINDING_SCHEMA
    assert index.decode_restore_index(raw, binding=binding, bounds=B) == index.freeze_restore_index(doc, bounds=B)
    assert set(index.restore_index_roots(doc, bounds=B)) == {current, prior, restore}
    assert binding['load_peak_bytes'] == control_document_decode_bound(raw, bounds=B)['load_peak_bytes']
    with pytest.raises(d.DataflowError): index.freeze_restore_index(dict(doc, schema=index.SCHEMA_V2), bounds=B)
    with pytest.raises(d.DataflowError): index.freeze_restore_index(dict(doc, members=[dict(member, phase='resume')]), bounds=B)
    selection = dict(work=work, contribution=value['contribution'], participant_id=value['participant_id'],
        phase='parked', assignment_epoch=value['assignment_epoch'], origin_commit_id=value['origin_commit_id'], origin_image_ref=prior)
    assert index.freeze_recovery_members((selection,), bounds=B)[0]['work'] is work
    with pytest.raises(d.DataflowError): index.freeze_recovery_members((dict(selection, phase='resume'),), bounds=B)
    with pytest.raises(d.DataflowError): index.decode_restore_index(raw[:-1]+b' ', binding=binding, bounds=B)


def gap_range(start=0, end=1):
    return dict(kind='edge', through_route=0, blocks=[dict(delivery_id='2'*64, block_id='3'*64,
        first_route_sequence=0, last_route_sequence=1, row_count=2, rows=[[start, end]])])


def test_gap_range_v2_exact_identity_and_v1_golden():
    args = dict(plan_revision=0, stage_id='stage', partition_id='partition', edge_id='edge',
        producer_partition='producer', target_partition='partition', route_epoch=0,
        downstream_boundary='4'*64, work_id='5'*64, allocation_id='allocation', boot_id='boot', assignment_epoch=1)
    unit = identity(['checkpoint-logical-unit-v1', 0, 'stage', 'partition'])
    assert checkpoint_gap_capture_key('1'*64, **args) == identity(['checkpoint-gap-capture-v1',
        '1'*64, unit, 'edge', 'producer', 'partition', 0, '4'*64, '5'*64, 'allocation', 'boot', 1])
    first = checkpoint_gap_capture_key('1'*64, **args, start_range=gap_range())
    assert first == checkpoint_gap_capture_key('1'*64, **args, start_range=gap_range())
    assert first != checkpoint_gap_capture_key('1'*64, **args, start_range=gap_range(1, 2))
    with pytest.raises(d.DataflowError): checkpoint_gap_capture_key('1'*64, **args, start_range=dict(kind='edge', through_route=0, blocks=[]))


def test_material_control_recomputes_v2_range_and_fences_v1_downgrade():
    from test_module_16_contract_delivery_20261204 import material_capture_fixture, coverage
    from demiflow.execution.contracts import checkpoint_control as control
    work, assignment, legacy, binding = material_capture_fixture()
    binding = dict(binding, schema='demiflow.checkpoint_capture.v2')
    lease, gap = assignment.lease, binding['gap']
    capture = checkpoint_gap_capture_key(binding['cut_key'], plan_revision=assignment.plan_revision,
        stage_id=work.stage_id, partition_id=work.partition_id, **gap,
        work_id=work.work_id, allocation_id=lease.allocation_id, boot_id=lease.boot_id, assignment_epoch=2)
    value = control.checkpoint_capture_command(None, capture_id=capture, role='material_only',
        work_id=work.work_id, assignment_epoch=2, deadline_ms=1000, gap_binding=None, native_binding=binding, bounds=B)
    command = control.decode_checkpoint_capture_command(value, bounds=B)
    control.validate_checkpoint_capture_owner(command, assignment=assignment, work=work, assignment_epoch=2)
    for changed in (dict(value, capture_id=legacy), dict(value, native_binding=dict(binding,
            gap=dict(gap, start_range=coverage(rows=((0, 1),)))))):
        decoded = control.decode_checkpoint_capture_command(changed, bounds=B)
        with pytest.raises(d.DataflowError, match='FENCED'):
            control.validate_checkpoint_capture_owner(decoded, assignment=assignment, work=work, assignment_epoch=2)


@pytest.mark.parametrize('value', [{'a': [None, True, False, -123, 1.25, '汉字', '\\"\n']},
    {str(i): {'same': ['scalar'*80, i]} for i in range(60)}, ['\u0001', '\b', '\t', '😀'],
    {'text': '原始UTF-8🙂' * 200, 'escapes': [chr(i) for i in range(32)],
     'quote_runs': ['prefix' + chr(92) * n + chr(34) + 'suffix' for n in range(8)]}])
def test_control_format_and_raw_share_one_lifecycle_proof(value):
    raw = document(value); proof = control_document_format_bound(value, bounds=B)
    assert proof == control_document_decode_bound(raw, bounds=B)
    peak = proof['load_peak_bytes']
    tracemalloc.start()
    tracemalloc.reset_peak()
    decoded = wire._decode_control_document(raw, bounds=B, resident_bytes=peak)
    _, actual = tracemalloc.get_traced_memory(); tracemalloc.stop()
    assert decoded == value and actual <= peak
    with pytest.raises(d.DataflowError, match='BUDGET_EXCEEDED'):
        wire._decode_control_document(raw, bounds=B, resident_bytes=peak-1)


@pytest.mark.parametrize('raw', [b'{"x":1,"x":2}', b'{"x":1,"\\u0078":2}', b'{"x":NaN}',
    b'[1,]', b'{}{}', b'{"x":"\xff"}', b'{"x":1e999}', b'{"x":01}', b'{"x":"\\q"}',
    b'"unfinished', b'"unfinished' + bytes([92]), b'"raw' + bytes([0]) + b'control"',
    b'"escaped' + bytes([92, 10]) + b'control"', b'"bad\\u12"'])
def test_direct_parser_preserves_strict_rejection(raw):
    with pytest.raises(d.DataflowError): wire._decode_control_document(raw, bounds=B)


def test_public_protocols_publish_original_method_signatures():
    assert isinstance(d.ActionHandle.execution, property) and d.ActionHandle.execution.fset is None
    assert tuple(inspect.signature(d.ActionHandle.advance).parameters) == ('self', 'deadline_ms')
    assert tuple(inspect.signature(d.SourceReader.bind_native_accounting).parameters) == ('self', 'account', 'bounds')
    assert inspect.signature(d.SourceReader.bind_native_accounting).parameters['bounds'].kind is inspect.Parameter.KEYWORD_ONLY
    assert tuple(inspect.signature(d.SourceReader.bind_native_wakeup).parameters) == ('self', 'wakeup')
