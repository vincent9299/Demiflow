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
            ('cut_id', 'work_id', 'plan_revision', 'inputs', 'outputs', 'pending_inputs')}, state_digests={}, bounds=bounds,
            **({'prefix': boundary['prefix']} if 'prefix' in boundary else {}))
        capture = contract.checkpoint_capture_key(contract.checkpoint_storage_key(graph.action_id, cut.cut_id),
            plan_revision=cut.plan_revision, stage_id=work.stage_id, partition_id=work.partition_id)
        allocation, boot, epoch = cut.work_assignments[work_id]
        events[work_id] = WorkerEvent('demiflow.dataflow_event.v4', 'checkpoint_captured', sha(work_id),
            'run', 1, 'fence', allocation, boot, cut.plan_revision, 'scope', 1, None,
            dict(cut_id=cut.cut_id, capture_id=capture, boundary_digest=digest,
                 output_frontier=dict(work_id=work_id, outputs=outputs, **({'schema': contract.LOGICAL_FRONTIER_SCHEMA_V2, 'prefix': boundary['prefix']}
                                    if 'prefix' in boundary else {}))), work_id, epoch)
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
    items = list(fixture())
    graph = items[2]
    items[2] = replace(graph, nodes=(graph.nodes[0], replace(graph.nodes[1], kind='terminal')),
                       terminals=())  # Actual internal material terminal, not a global output.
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
        ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=(contract.LOCAL_BOUNDARY_MEDIA_V2
            if value['schema'] == contract.LOCAL_BOUNDARY_SCHEMA_V2 else contract.LOCAL_BOUNDARY_MEDIA))
        refs.append(ref)
        allocation, boot, epoch = cut.work_assignments[work_id]
        contributions.append(CutContribution(cut.cut_id, compute_participant_id(work.stage_id, work.partition_id), boot,
            (), {}, {}, (), (), {}, False, schema='demiflow.dataflow_cut_contribution.v5',
            work_id=work_id, allocation_id=allocation, assignment_epoch=epoch, local_boundary_ref=ref))
        digests[work_id] = contract.local_boundary_digest(**{key: value[key] for key in
            ('cut_id', 'work_id', 'plan_revision', 'inputs', 'outputs', 'pending_inputs')}, state_digests={}, bounds=bounds,
            **({'prefix': value['prefix']} if 'prefix' in value else {}))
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
        coverage=dict(kind='edge', through_route=0, blocks=[entry['block']]))],
        prefix=dict(inputs=[], outputs=[], output_positions=[]))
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


def advance_candidate(items, prior, *, sequence, finish_input):
    bounds, store, graph, physical, cut, works, old = items
    boundaries = deepcopy(old)
    cut = replace(cut, cut_id=sha('cut-' + str(sequence)), sequence=sequence)
    for work_id, boundary in boundaries.items():
        cert = thaw_json(prior.next_prefixes[work_id])
        boundary.update(schema=contract.LOCAL_BOUNDARY_SCHEMA_V2, cut_id=cut.cut_id, prefix=cert)
        for value in boundary['inputs']:
            previous = next((v for v in cert['inputs'] if v['stream'] == value['stream']), None)
            value['coverage']['through_route'] = previous['through_route'] if previous else 0
            value['coverage']['blocks'] = [block for block in value['coverage']['blocks']
                                          if block['first_route_sequence'] >= value['coverage']['through_route']]
            if finish_input:
                for block in value['coverage']['blocks']: block['rows'] = [[0, block['row_count']]]
        if finish_input: boundary['gaps'] = []
        for output in boundary['outputs']:
            position = next((v['end_output'] for v in cert['output_positions'] if all(
                v[key] == output[key] for key in ('occurrence_id', 'partition_id', 'output_port'))), 0)
            output['start_output'] = position
            output['rows'] = output['end_output'] - position
            output['blocks'] = []
            output['input_slices'] = [dict(input_id=v['input_id'], coverage=v['coverage']) for v in boundary['inputs']]
            output['output_id'] = contract.checkpoint_output_id(output, work_id=work_id, bounds=bounds)
    return bounds, store, graph, physical, cut, works, boundaries


def prove_next(items, prior):
    bounds, store, graph, physical, cut, works, boundaries = items
    return prove_local_boundaries(boundaries, cut=cut, physical=physical, graph=graph, store=store,
        bounds=bounds, delivery_evidence=evidence(boundaries, cut, graph, bounds), terminal_evidence={}, prior_proof=prior)


def test_prior_ack_prefix_preserves_sparse_counts_and_drops_only_confirmed_whole_blocks():
    first = fixture(); p1 = prove(first)
    pstream = p1.next_prefixes[first[-2]['p'].work_id]['outputs'][0]
    assert (pstream['through_route'], pstream['rows']) == (3, 2)
    assert p1.next_prefixes[first[-2]['c'].work_id]['inputs'] == ()  # partial block still blocks compression
    second = advance_candidate(first, p1, sequence=2, finish_input=True)
    p2 = prove_next(second, p1)
    cstream = p2.next_prefixes[first[-2]['c'].work_id]['inputs'][0]
    assert (cstream['through_route'], cstream['rows']) == (3, 2)
    third = advance_candidate(second, p2, sequence=3, finish_input=True)
    p3 = prove_next(third, p2)
    assert p3.next_prefixes == p2.next_prefixes
    assert all(not item['coverage']['blocks'] for boundary in third[-1].values() for item in boundary['inputs'])
    assert all(not output['blocks'] for boundary in third[-1].values() for output in boundary['outputs'])


def test_prefix_rejects_forged_counts_missing_ack_and_other_plan_generation():
    first = fixture(); prior = prove(first)
    second = advance_candidate(first, prior, sequence=2, finish_input=True)
    with pytest.raises(DataflowError, match='preceding ACK proof'):
        prove_next(second, None)
    forged = deepcopy(second[-1])
    forged[first[-2]['p'].work_id]['prefix']['outputs'][0]['rows'] = 3
    changed = (*second[:-1], forged)
    with pytest.raises(DataflowError, match='preceding ACK proof'):
        prove_next(changed, prior)
    with pytest.raises(DataflowError, match='action/plan generation'):
        prove_next(second, replace(prior, plan_id=sha('another-plan')))


def test_confirmed_v2_prefix_needs_only_current_ack_material_not_historical_bodies(monkeypatch):
    from demiflow.execution.contracts import checkpoint_control
    first = fixture(); p1 = prove(first)
    second = advance_candidate(first, p1, sequence=2, finish_input=True); p2 = prove_next(second, p1)
    third = advance_candidate(second, p2, sequence=3, finish_input=True)
    image, digests = saved_image(third)
    store = third[1]
    current = {ref.digest for ref in image.material_roots}
    for key in list(store.objects):
        if key not in current:
            del store.objects[key]  # No recursive material chain is retained.
    monkeypatch.setattr(checkpoint_control, 'decode_checkpoint_captured',
                        lambda *a, **k: (_ for _ in ()).throw(AssertionError('retired event')))
    restored = prove_saved(third, image, digests)
    assert restored.next_prefixes == p2.next_prefixes
    assert not restored.open_blocks


def test_live_prefix_cannot_substitute_another_original_old_block_identity():
    first = fixture(); prior = prove(first)
    second = advance_candidate(first, prior, sequence=2, finish_input=True)
    value = second[-1][second[-2]['c'].work_id]
    value['inputs'][0]['coverage']['blocks'][0]['block_id'] = sha('foreign-old-body')
    for output in value['outputs']:
        output['output_id'] = contract.checkpoint_output_id(output, work_id=value['work_id'], bounds=second[0])
    with pytest.raises(DataflowError, match='old unprocessed block differs'):
        prove_next(second, prior)


def test_natural_completion_can_reuse_its_original_ack_prefix_after_block_compaction():
    from demiflow.execution.exchange import dataflow_channels as exchange
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.execution.contracts.recovery_contract import document
    first = fixture(); completed = completed_producer(first)
    prior = prove(first)
    second = advance_candidate(first, prior, sequence=2, finish_input=True)
    store, bounds = first[1], first[0]
    refs = dict(completed.channels)
    spec, = first[3].exchanges
    ref = ArtifactRef(**dict(refs[spec.channel_id]['state_ref']))
    doc = json.loads(b''.join(store.read(ref, max_bytes=ref.size_bytes)))
    prefix = thaw_json(prior.next_prefixes[completed.work_id]); prefix['output_positions'] = []
    doc['exact_coverage']['prefix'] = prefix
    doc['exact_coverage']['outputs'][0]['coverage'] = dict(kind='edge', through_route=2, blocks=[])
    raw = document(doc)
    ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=ref.media_type)
    completed = replace(completed, channels={spec.channel_id: dict(kind='whole_frontier', state_ref=asdict(ref))})
    cid = second[-2]['c'].work_id
    proof = prove_local_boundaries({cid: second[-1][cid]}, cut=second[4], physical=second[3], graph=second[2],
        store=store, bounds=bounds, delivery_evidence={cid: evidence(second[-1], second[4], second[2], bounds)[cid]},
        terminal_evidence={}, completed_evidence={completed.work_id: completed}, prior_proof=prior)
    assert proof.next_prefixes[cid]['inputs'][0]['rows'] == 2


@pytest.mark.parametrize('stopped',[False,True])
def test_natural_v3_completion_cannot_omit_issued_rows_even_with_real_stop_shape(stopped):
    from demiflow.execution.exchange import dataflow_channels as exchange
    from demiflow.execution.contracts.recovery_contract import document
    items=fixture(); completion=completed_producer(items)
    bounds,store,_,physical,_,_,_=items
    channel,=completion.channels
    old=completion.channels[channel]['state_ref']
    from demiflow.execution.contracts.dataflow import ArtifactRef
    ref=ArtifactRef(**old)
    doc=json.loads(b''.join(store.read(ref,max_bytes=ref.size_bytes)))
    doc['exact_coverage']['outputs'][0]['coverage']['blocks']=[]
    if stopped:
        doc['channel_state']['stopped']=[completion.partition_id]
        doc['emitted_eoi']=[]
        completion=replace(completion,completion_reason='terminal_satisfied')
    raw=document(doc)
    changed=store.put(iter((raw,)),max_bytes=len(raw),media_type=ref.media_type)
    completion=replace(completion,channels={channel:dict(kind='whole_frontier',state_ref=asdict(changed))})
    with pytest.raises(DataflowError,match='Natural output ranges differ from its original issued rows'):
        exchange.read_completion_frontiers(completion,physical=physical,store=store,bounds=bounds)


def inherited_candidate():
    """Two original zero-output terminals; one is parked after the first ACK."""
    from demiflow.execution.contracts.dataflow import CutContribution
    bounds, store, graph, physical, cut, works, boundaries = fixture()
    graph = replace(graph, nodes=tuple(replace(node, kind='terminal') for node in graph.nodes),
        edges=(), terminals=tuple(node.occurrence_id for node in graph.nodes))
    physical = replace(physical, exchanges=())
    for work_id, boundary in boundaries.items():
        output = boundary['outputs'][0]
        output.update(rows=0, end_output=0, blocks=[], input_slices=[])
        output['output_id'] = contract.checkpoint_output_id(output, work_id=work_id, bounds=bounds)
        boundary.update(inputs=[], pending_inputs=[], gaps=[])
    prior = prove((bounds, store, graph, physical, cut, works, boundaries))
    parked, current = works['p'], works['c']
    raw = contract.encode_local_boundary(boundaries[parked.work_id], bounds=bounds)
    ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=contract.LOCAL_BOUNDARY_MEDIA)
    allocation, boot, epoch = cut.work_assignments[parked.work_id]
    original = CutContribution(cut.cut_id, compute_participant_id(parked.stage_id, parked.partition_id),
        boot, (), {}, {}, (), (), {}, False, schema='demiflow.dataflow_cut_contribution.v5',
        work_id=parked.work_id, allocation_id=allocation, assignment_epoch=epoch, local_boundary_ref=ref)
    newer = replace(cut, cut_id=sha('next-cut'), sequence=cut.sequence + 1,
        work_specs={current.work_id: current},
        work_assignments={current.work_id: cut.work_assignments[current.work_id]},
        participants=(compute_participant_id(current.stage_id, current.partition_id),))
    boundaries[current.work_id]['cut_id'] = newer.cut_id
    args = dict(cut=newer, physical=physical, graph=graph, store=store, bounds=bounds,
        delivery_evidence=evidence({current.work_id: boundaries[current.work_id]}, newer, graph, bounds),
        terminal_evidence={}, prior_proof=prior,
        inherited_evidence={parked.work_id: dict(work=parked, contribution=original,
            digest=prior.boundary_digests[parked.work_id])})
    return boundaries, args, parked.work_id


def test_parked_active_boundary_keeps_original_material_and_digest_without_new_event():
    boundaries, args, parked = inherited_candidate()
    proof = prove_local_boundaries(boundaries, **args)
    assert proof.boundary_digests[parked] == args['prior_proof'].boundary_digests[parked]
    assert parked not in args['delivery_evidence']
    assert not proof.completed_digests  # Parking cannot invent natural EOI.
    with pytest.raises(DataflowError, match='original confirmed boundary digest'):
        prove_local_boundaries(boundaries, **{**args, 'prior_proof': None})
    changed = deepcopy(boundaries)
    changed[parked]['outputs'][0]['end_output'] = 1
    changed[parked]['outputs'][0]['rows'] = 1
    changed[parked]['outputs'][0]['output_id'] = contract.checkpoint_output_id(
        changed[parked]['outputs'][0], work_id=parked, bounds=args['bounds'])
    with pytest.raises(DataflowError, match='original material'):
        prove_local_boundaries(changed, **args)


@pytest.mark.parametrize('mutation', ['missing_work', 'wrong_work', 'bad_digest', 'fresh_cut', 'current_member'])
def test_inherited_boundary_rejects_forged_members_before_original_material_io(mutation):
    boundaries, args, parked = inherited_candidate()
    origin = args['inherited_evidence'][parked]
    if mutation == 'missing_work':
        origin.pop('work')
    elif mutation == 'wrong_work':
        origin['work'] = replace(origin['work'], work_id=sha('wrong-work'))
    elif mutation == 'bad_digest':
        origin['digest'] = None
    elif mutation == 'fresh_cut':
        origin['contribution'] = replace(origin['contribution'], cut_id=args['cut'].cut_id)
    else:
        args['inherited_evidence'][next(iter(args['cut'].work_specs))] = origin
    class NoIO:
        def read(self, *a, **kw):
            pytest.fail('invalid original membership must be rejected before IO')
    with pytest.raises(DataflowError, match='FENCED'):
        prove_local_boundaries(boundaries, **{**args, 'store': NoIO()})
