"""Candidate-wide proof uses real captured events and original block membership."""
from copy import deepcopy
from dataclasses import asdict, replace
import json

import pytest

from demiflow.execution.contracts import local_boundary as contract
from demiflow.execution.contracts.dataflow import CutRequest, PartitionWork, WorkerEvent, thaw_json
from demiflow.execution.contracts.dataflow_codec import compute_participant_id, compute_whole_work_id
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import RECORD_FRAMES_MEDIA_TYPE, encode_frame
from demiflow.execution.exchange.boundary_proof import prove_local_boundaries
from test_runtime_v3_c import make, sha
from test_runtime_v3_x import FakeStore, make_bounds, make_record


def fixture():
    bounds, store, action = make_bounds(), FakeStore(), 'action'
    nodes = tuple(make('GraphNode', occurrence_id=sha(name), kind='transform',
                       kernel=make('KernelSpec', kind='map', state='none')) for name in ('p', 'c'))
    edge = make('GraphEdge', edge_id=sha('edge'), producer=sha('p'), consumer=sha('c'),
                output_port='main', input_port='main')
    graph = make('DataflowGraph', action_id=action, dag_id=sha('dag'), nodes=nodes, edges=(edge,), terminals=(sha('c'),))
    stages = tuple(make('StageSpec', stage_id='stage-' + name, occurrences=(sha(name),), partitions=(name,)) for name in ('p', 'c'))
    spec = make('ExchangeSpec', edge_id=edge.edge_id, channel_id='channel', producer_partitions=('p',),
                consumer_partitions=('c',), mode='memory_incremental', routing='forward', route_epoch=1)
    physical = make('PhysicalDataflow', dag_id=graph.dag_id, plan_revision=1, stages=stages, exchanges=(spec,), bounds=bounds)
    works = {name: PartitionWork('demiflow.partition_work.v1', compute_whole_work_id(action, 1, 'stage-' + name, name),
                                'stage-' + name, name, (), ()) for name in ('p', 'c')}
    cut = CutRequest(sha('cut'), 1, 1, 1, tuple(compute_participant_id(w.stage_id, w.partition_id) for w in works.values()),
        False, schema='demiflow.dataflow_cut_request.v4', work_specs={w.work_id: w for w in works.values()},
        work_assignments={w.work_id: ('allocation-' + n, 'boot-' + n, 3) for n, w in works.items()},
        chunk_frontiers={}, handoff_completions={})
    stream = dict(kind='edge', edge_id=edge.edge_id, producer_partition='p', target_partition='c', route_epoch=1)
    block = dict(delivery_id=sha('delivery'), block_id=sha('block'), first_route_sequence=0,
                 last_route_sequence=2, row_count=2, rows=[[0, 2]])
    port = dict(occurrence_id=sha('c'), input_port='main')
    consumed = dict(input_id=contract.checkpoint_input_id(works['c'].work_id, port, stream), port=port,
        stream=stream, coverage=dict(kind='edge', through_route=0, blocks=[{**block, 'rows': [[0, 1]]}]),
        cursor=None, state_ids=[])
    outputs = {}
    for name in ('p', 'c'):
        value = dict(output_id=sha('temporary'), occurrence_id=sha(name), partition_id=name, output_port='main',
            start_output=0, end_output=2 if name == 'p' else 0, rows=2 if name == 'p' else 0, data_ref=None,
            input_slices=[] if name == 'p' else [dict(input_id=consumed['input_id'], coverage=consumed['coverage'])],
            blocks=[dict(stream=stream, block=block, material=None)] if name == 'p' else [])
        value['output_id'] = contract.checkpoint_output_id(value, work_id=works[name].work_id, bounds=bounds)
        outputs[name] = value
    boundaries = {works[name].work_id: dict(schema=contract.LOCAL_BOUNDARY_SCHEMA, cut_id=cut.cut_id,
        work_id=works[name].work_id, plan_revision=1, inputs=[] if name == 'p' else [consumed],
        outputs=[outputs[name]], pending_inputs=[], gaps=[], state_ids=[]) for name in ('p', 'c')}
    consumer = boundaries[works['c'].work_id]
    digest = contract.local_boundary_digest(**{key: consumer[key] for key in
        ('cut_id', 'work_id', 'plan_revision', 'inputs', 'outputs', 'pending_inputs')}, state_digests={}, bounds=bounds)
    raw = encode_frame(make_record({'value': 'second-at-route-2'}), bounds)
    ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=RECORD_FRAMES_MEDIA_TYPE)
    consumer['gaps'] = [dict(stream=stream, downstream_boundary=digest,
        coverage=dict(kind='edge', through_route=0, blocks=[{**block, 'rows': [[1, 2]]}]),
        recovery=dict(kind='material', materials=[dict(kind='block', data_ref=asdict(ref), frame_start=0, frame_end=1,
            delivery_id=block['delivery_id'], block_id=block['block_id'], block_row_start=1)]))]
    return bounds, store, graph, physical, cut, works, boundaries


def evidence(boundaries, cut, graph, bounds):
    events = {}
    for work_id, boundary in boundaries.items():
        work = cut.work_specs[work_id]
        outputs = deepcopy(boundary['outputs'])
        for output in outputs:
            output.pop('data_ref')
            for block in output['blocks']:
                block.pop('material')
        digest = contract.local_boundary_digest(**{key: boundary[key] for key in
            ('cut_id', 'work_id', 'plan_revision', 'inputs', 'outputs', 'pending_inputs')}, state_digests={}, bounds=bounds)
        capture = contract.checkpoint_capture_key(contract.checkpoint_storage_key(graph.action_id, cut.cut_id),
            plan_revision=cut.plan_revision, stage_id=work.stage_id, partition_id=work.partition_id)
        allocation, boot, epoch = cut.work_assignments[work_id]
        events[work_id] = WorkerEvent('demiflow.dataflow_event.v4', 'checkpoint_captured', sha(work_id),
            'run', 1, 'fence', allocation, boot, cut.plan_revision, 'scope', 1, None,
            dict(cut_id=cut.cut_id, capture_id=capture, boundary_digest=digest,
                 output_frontier=dict(work_id=work_id, outputs=outputs)), work_id, epoch)
    return events


def prove(items, *, events=None, terminal=None):
    bounds, store, graph, physical, cut, works, boundaries = items
    boundaries = {key: json.loads(contract.encode_local_boundary(value, bounds=bounds)) for key, value in boundaries.items()}
    return prove_local_boundaries(boundaries, cut=cut, physical=physical, graph=graph, store=store,
        bounds=bounds, delivery_evidence=events or evidence(boundaries, cut, graph, bounds), terminal_evidence=terminal or {})


def test_independent_boundaries_have_exact_sparse_gap_without_saving_processed_upstream_again():
    items = fixture()
    proof = prove(items)
    assert proof.cut_id == items[4].cut_id
    assert set(proof.boundary_digests) == set(items[-1])
    assert items[1].physical_writes == 1  # Only the missing second row, not both outputs.


def test_ack_or_larger_tail_cannot_replace_missing_gap_material():
    items = fixture()
    consumer = items[-1][items[-2]['c'].work_id]
    consumer['gaps'] = []
    with pytest.raises(DataflowError, match='missing downstream'):
        prove(items)
    consumer['inputs'][0]['coverage'] = dict(kind='edge', through_route=3, blocks=[])
    consumer['outputs'][0]['input_slices'][0]['coverage'] = consumer['inputs'][0]['coverage']
    consumer['outputs'][0]['output_id'] = contract.checkpoint_output_id(consumer['outputs'][0], work_id=consumer['work_id'], bounds=items[0])
    with pytest.raises(DataflowError, match='confirmed delivery-chain'):
        prove(items)


def test_same_block_with_changed_identity_and_consumer_ahead_are_rejected_atomically():
    items = fixture()
    consumer = items[-1][items[-2]['c'].work_id]
    gap = consumer['gaps'][0]
    gap['coverage']['blocks'][0]['block_id'] = sha('another-body')
    gap['recovery']['materials'][0]['block_id'] = sha('another-body')
    with pytest.raises(DataflowError, match='same delivery changes its original block|conflicting block coordinates'):
        prove(items)
    items = fixture()
    producer = items[-1][items[-2]['p'].work_id]
    producer['outputs'] = []
    with pytest.raises(DataflowError, match='ahead'):
        prove(items)


def test_original_captured_frontier_and_assignment_cannot_be_relabelled():
    items = fixture()
    events = evidence(items[-1], items[4], items[2], items[0])
    work_id = items[-2]['p'].work_id
    events[work_id] = replace(events[work_id], assignment_epoch=4, payload=thaw_json(events[work_id].payload))
    with pytest.raises(DataflowError, match='physical work'):
        prove(items, events=events)
    events = evidence(items[-1], items[4], items[2], items[0])
    items[-1][work_id]['outputs'] = []
    with pytest.raises(DataflowError, match='actually captured'):
        prove(items, events=events)


def test_true_material_bytes_and_frame_range_are_checked_not_only_ref_shape():
    items = fixture()
    ref = next(iter(items[1].refs.values()))
    items[1].objects[ref.digest] = items[1].objects[ref.digest].replace(b'second', b'forged')
    with pytest.raises(DataflowError, match='content identity'):
        prove(items)
    items = fixture()
    material = items[-1][items[-2]['c'].work_id]['gaps'][0]['recovery']['materials'][0]
    material.update(frame_start=1, frame_end=2)
    with pytest.raises(DataflowError, match='actual saved frames'):
        prove(items)


def test_terminal_nonzero_requires_the_original_publication_input_not_worker_self_report():
    items = fixture()
    consumer = items[-1][items[-2]['c'].work_id]
    output = consumer['outputs'][0]
    output.update(rows=1, end_output=1)
    raw = b'original-publication-manifest'
    ref = items[1].put(iter((raw,)), max_bytes=len(raw), media_type='application/json')
    output['data_ref'] = asdict(ref)
    output['output_id'] = contract.checkpoint_output_id(output, work_id=consumer['work_id'], bounds=items[0])
    consumer['gaps'][0]['downstream_boundary'] = contract.local_boundary_digest(**{key: consumer[key] for key in
        ('cut_id', 'work_id', 'plan_revision', 'inputs', 'outputs', 'pending_inputs')}, state_digests={}, bounds=items[0])
    with pytest.raises(DataflowError, match='verified publication input'):
        prove(items)
    key = consumer['work_id'], output['output_id']
    assert prove(items, terminal={key: (ref, 0, 1)}).cut_id == items[4].cut_id
    with pytest.raises(DataflowError, match='verified publication input'):
        prove(items, terminal={key: (ref, 0, 2)})


def saved_image(items):
    from demiflow.execution.contracts.dataflow import CutContribution, RecoveryImage
    bounds, store, graph, physical, cut, works, boundaries = items
    contributions, refs, digests = [], [], {}
    for work_id, value in boundaries.items():
        work = cut.work_specs[work_id]
        raw = contract.encode_local_boundary(value, bounds=bounds)
        ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=contract.LOCAL_BOUNDARY_MEDIA)
        refs.append(ref)
        allocation, boot, epoch = cut.work_assignments[work_id]
        contributions.append(CutContribution(cut.cut_id, compute_participant_id(work.stage_id, work.partition_id), boot,
            (), {}, {}, (), (), {}, False, schema='demiflow.dataflow_cut_contribution.v5',
            work_id=work_id, allocation_id=allocation, assignment_epoch=epoch, local_boundary_ref=ref))
        digests[work_id] = contract.local_boundary_digest(**{key: value[key] for key in
            ('cut_id', 'work_id', 'plan_revision', 'inputs', 'outputs', 'pending_inputs')}, state_digests={}, bounds=bounds)
    image = RecoveryImage(sha('original-ACK'), cut, tuple(contributions), {}, (),
        schema='demiflow.dataflow_recovery_image.v5', resume_work_ids=tuple(sorted(boundaries)), material_roots=tuple(refs))
    return image, digests


def prove_saved(items, image, digests):
    from demiflow.execution.exchange.boundary_proof import prove_confirmed_local_boundaries
    bounds, store, graph, physical, cut, works, boundaries = items
    boundaries = {key: json.loads(contract.encode_local_boundary(value, bounds=bounds)) for key, value in boundaries.items()}
    return prove_confirmed_local_boundaries(boundaries, image=image, physical=physical, graph=graph,
        store=store, bounds=bounds, boundary_digests=digests, terminal_evidence={})


def test_confirmed_boundary_uses_original_image_artifacts_without_recreating_worker_events(monkeypatch):
    from demiflow.execution.contracts import checkpoint_control
    items = fixture()
    image, digests = saved_image(items)
    monkeypatch.setattr(checkpoint_control, 'decode_checkpoint_captured',
                        lambda *a, **k: (_ for _ in ()).throw(AssertionError('invented live event')))
    proof = prove_saved(items, image, digests)
    assert dict(proof.boundary_digests) == digests
    wrong = dict(digests); wrong[items[-2]['c'].work_id] = sha('wrong-member-state-bytes')
    with pytest.raises(DataflowError, match='another captured downstream'):
        prove_saved(items, image, wrong)


def test_confirmed_candidate_is_bound_to_actual_ack_bytes_and_still_rejects_ahead_consumer():
    items = fixture()
    image, digests = saved_image(items)
    items[-1][items[-2]['p'].work_id]['outputs'] = []
    with pytest.raises(DataflowError, match='original ACK contribution'):
        prove_saved(items, image, digests)
    # Even a shape-valid image is never a substitute for the cross-edge proof.
    image, digests = saved_image(items)
    with pytest.raises(DataflowError, match='ahead'):
        prove_saved(items, image, digests)


def test_confirmed_v4_or_mixed_completion_requires_its_original_delivery_projection():
    items = fixture()
    image, digests = saved_image(items)
    old = replace(image.contributions[0], schema='demiflow.dataflow_cut_contribution.v4', local_boundary_ref=None)
    image = replace(image, contributions=(old, *image.contributions[1:]))
    with pytest.raises(DataflowError, match='explicit local boundaries or natural completion'):
        prove_saved(items, image, digests)


def completed_producer(items, *, exact=True):
    from types import SimpleNamespace
    from demiflow.execution.contracts.dataflow import WorkCompletion
    from demiflow.execution.exchange import dataflow_channels as exchange
    bounds, store, graph, physical, cut, works, boundaries = items
    # Two actually issued records; no contiguous route membership is inferred
    # from a tail. The completion stores the producer's original full descriptor.
    def fix(value):
        if isinstance(value, dict):
            if 'last_route_sequence' in value: value['last_route_sequence'] = 1
            for item in value.values(): fix(item)
        elif isinstance(value, list):
            for item in value: fix(item)
    fix(boundaries)
    for value in boundaries.values():
        for output in value['outputs']:
            output['output_id'] = contract.checkpoint_output_id(output, work_id=value['work_id'], bounds=bounds)
        digest = contract.local_boundary_digest(**{key: value[key] for key in
            ('cut_id', 'work_id', 'plan_revision', 'inputs', 'outputs', 'pending_inputs')}, state_digests={}, bounds=bounds)
        for gap in value['gaps']: gap['downstream_boundary'] = digest
    spec, = physical.exchanges
    state = exchange.open_channels((spec,), services=SimpleNamespace(store=store, bounds=bounds, check_stop=lambda: None))
    for i in range(2):
        assert state.routing.next_ordinal(spec.channel_id) == i
    entry = boundaries[works['p'].work_id]['outputs'][0]['blocks'][0]
    coverage = dict(inputs=[], outputs=[dict(stream=entry['stream'],
        coverage=dict(kind='edge', through_route=0, blocks=[entry['block']]))])
    refs = exchange.snapshot_channels(state, cut=None, store=store, work_id=works['p'].work_id,
        frontier=dict(closed_inputs=[], emitted_eoi=[spec.edge_id], durable_deliveries={}, consumed_deliveries={},
                      transport_tails={spec.edge_id: {'c': 1}}), exact_coverage=coverage if exact else None)
    work = works['p']
    allocation, boot, epoch = cut.work_assignments[work.work_id]
    return WorkCompletion('demiflow.work_completion.v1', 'run', graph.action_id, 1, 'fence',
        physical.plan_id, physical.plan_revision, work.stage_id, work.partition_id, work.work_id,
        compute_participant_id(work.stage_id, work.partition_id), allocation, boot, epoch, (), {},
        {key: dict(kind='whole_frontier', state_ref=asdict(ref)) for key, ref in refs.items()}, (), (), {}, 'source_exhausted')


def prove_mixed(items, completion):
    bounds, store, graph, physical, cut, works, boundaries = items
    cid = works['c'].work_id
    return prove_local_boundaries({cid: boundaries[cid]}, cut=cut, physical=physical, graph=graph, store=store,
        bounds=bounds, delivery_evidence={cid: evidence(boundaries, cut, graph, bounds)[cid]},
        terminal_evidence={}, completed_evidence={completion.work_id: completion})


def test_mixed_natural_producer_and_active_consumer_keep_exact_gap_proof():
    items = fixture(); completion = completed_producer(items)
    proof = prove_mixed(items, completion)
    assert set(proof.boundary_digests) == {items[-2]['c'].work_id}
    items[-1][items[-2]['c'].work_id]['gaps'] = []
    with pytest.raises(DataflowError, match='missing downstream'):
        prove_mixed(items, completion)


def test_mixed_candidate_refuses_old_tail_only_or_foreign_completed_owner():
    items = fixture(); completion = completed_producer(items, exact=False)
    with pytest.raises(DataflowError, match='older completion lacks exact'):
        prove_mixed(items, completion)
    items = fixture(); completion = completed_producer(items)
    with pytest.raises(DataflowError, match='original owner'):
        prove_mixed(items, replace(completion, boot_id='another-boot'))


def test_confirmed_mixed_candidate_reads_original_completion_not_a_fake_event(monkeypatch):
    from demiflow.execution.contracts.dataflow import CutContribution, RecoveryImage, WORK_COMPLETION_MEDIA
    from demiflow.execution.contracts.dataflow_codec import encode_wire
    from demiflow.execution.contracts import checkpoint_control
    from demiflow.execution.exchange.boundary_proof import prove_confirmed_local_boundaries
    items = fixture(); completion = completed_producer(items)
    bounds, store, graph, physical, cut, works, boundaries = items
    image, digests = saved_image(items)
    raw = encode_wire(completion, type_name='WorkCompletion', bounds=bounds)
    ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=WORK_COMPLETION_MEDIA)
    c = CutContribution(cut.cut_id, completion.participant_id, completion.boot_id, (), {}, {}, (), (), {}, False,
        schema='demiflow.dataflow_cut_contribution.v4', work_id=completion.work_id,
        allocation_id=completion.allocation_id, assignment_epoch=completion.assignment_epoch, completion_ref=ref)
    active = next(value for value in image.contributions if value.work_id == works['c'].work_id)
    image = RecoveryImage(image.commit_id, cut, (c, active), {}, (), schema=image.schema,
        completed_work={completion.work_id: ref}, resume_work_ids=(active.work_id,),
        material_roots=(ref, active.local_boundary_ref))
    monkeypatch.setattr(checkpoint_control, 'decode_checkpoint_captured',
                        lambda *a, **k: (_ for _ in ()).throw(AssertionError('invented live event')))
    proof = prove_confirmed_local_boundaries({active.work_id: boundaries[active.work_id]}, image=image,
        physical=physical, graph=graph, store=store, bounds=bounds,
        boundary_digests={active.work_id: digests[active.work_id]}, terminal_evidence={})
    assert set(proof.boundary_digests) == {active.work_id}
