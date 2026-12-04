"""Original natural whole facts survive reliable binding without a fake capture."""
from dataclasses import asdict, replace

import pytest

from demiflow.execution.contracts import local_boundary as contract
from demiflow.execution.contracts.dataflow import WorkCompletion, CutContribution, thaw_json
from demiflow.execution.contracts.dataflow_codec import compute_participant_id, encode_wire, wire_digest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.exchange.local_capture import (
    persist_completion_boundary, bind_completed_boundary, read_saved_boundary)
from demiflow.execution.exchange.dataflow_channels import completed_boundary_material_refs
from test_d14_boundary_proof import fixture
from test_runtime_v3_c import sha


def original():
    bounds, store, graph, physical, cut, works, boundaries = fixture()
    work = works['p']
    graph = replace(graph, nodes=(replace(graph.nodes[0], kind='terminal'),), edges=(), terminals=(graph.nodes[0].occurrence_id,))
    physical = replace(physical, stages=(physical.stages[0],), exchanges=())
    cut = replace(cut, participants=(compute_participant_id(work.stage_id, work.partition_id),),
        work_specs={work.work_id: work}, work_assignments={work.work_id: cut.work_assignments[work.work_id]})
    output = dict(boundaries[work.work_id]['outputs'][0], rows=0, end_output=0, blocks=[])
    output['output_id'] = contract.checkpoint_output_id(output, work_id=work.work_id, bounds=bounds)
    facts = dict(work=work, inputs=[], outputs=[output], pending_inputs=[], gaps=[],
        prefix=dict(inputs=[], outputs=[], output_positions=[]), state_ids=[], store=store, bounds=bounds)
    return bounds, store, graph, physical, cut, work, facts


def completion(items, boundary_ref, *, schema='demiflow.work_completion.v2', sources=()):
    bounds, store, graph, physical, cut, work, facts = items
    return WorkCompletion(schema, 'run', graph.action_id, 1, 'fence',
        physical.plan_id, physical.plan_revision, work.stage_id, work.partition_id, work.work_id,
        compute_participant_id(work.stage_id, work.partition_id), *cut.work_assignments[work.work_id],
        sources, {}, {}, (), (), {}, 'source_exhausted', boundary_ref=boundary_ref)


def bind(items, done):
    bounds, store, graph, physical, cut, work, facts = items
    return bind_completed_boundary(done, cut=cut, work=work, graph=graph,
        physical=physical, store=store, bounds=bounds)


@pytest.mark.parametrize('publication_port',[False,True])
def test_internal_terminal_uses_actual_stage_and_exact_sink_material(publication_port):
    from demiflow.execution.exchange.boundary_proof import prove_local_boundaries
    items=list(original())
    bounds,store,graph,physical,cut,work,facts=items
    items[2]=graph=replace(graph,terminals=())  # This is an internal material terminal.
    from demiflow.execution.outputs.manifests import build_work_manifest, MANIFEST_MEDIA
    from demiflow.execution.contracts.recovery_contract import document
    row=b'{"material":"original"}\n'
    data=store.put(iter((row,)),max_bytes=len(row),media_type='application/jsonl')
    sink=graph.nodes[0].kernel.kind
    manifest=build_work_manifest(action_id=graph.action_id,sink_id=sink,work=work,
        partitions=[dict(partition_id=work.partition_id,rows=1,bytes=len(row),data_ref=asdict(data))],
        columns=['material'],schema_ref=None,non_mapping_values=False,bounds=bounds)
    raw=document(manifest)
    ref=store.put(iter((raw,)),max_bytes=len(raw),media_type=MANIFEST_MEDIA)
    output=facts['outputs'][0]
    output.update(rows=1,end_output=1,data_ref=asdict(ref))
    output['output_id']=contract.checkpoint_output_id(output,work_id=work.work_id,bounds=bounds)
    done=replace(completion(items,persist_completion_boundary(**facts)),sinks={sink:ref})
    _,boundary,digest=bind(items,done)
    evidence={(work.work_id,output['output_id']):(ref,0,1)}
    if publication_port:
        from types import SimpleNamespace
        from demiflow.execution.outputs.checkpoint_evidence import terminal_boundary_evidence
        actual=terminal_boundary_evidence(boundary,SimpleNamespace(sinks=done.sinks),
            work=work,graph=graph,store=store,bounds=bounds)
        assert actual==evidence
        evidence=actual
    proof=prove_local_boundaries({work.work_id:boundary},cut=cut,graph=graph,physical=physical,
        store=store,bounds=bounds,delivery_evidence={},terminal_evidence=evidence,completed_evidence={work.work_id:done})
    assert proof.boundary_digests[work.work_id]==digest
    with pytest.raises(DataflowError,match='sink material'):
        bind(items,replace(done,sinks={'another-sink':ref}))
    for changed in (replace(graph.nodes[0],kind='transform'),
                    replace(graph.nodes[0],occurrence_id=sha('another-stage-terminal'))):
        other=list(items);other[2]=replace(graph,nodes=(changed,))
        with pytest.raises(DataflowError,match='logical output port'):
            bind(other,done)


def test_actual_zero_output_and_original_digest_survive_two_cut_wrappers():
    items = original()
    bounds, store, graph, physical, cut, work, facts = items
    original_ref = persist_completion_boundary(**facts)
    done = completion(items, original_ref)
    original_digest = wire_digest(done, 'WorkCompletion', bounds)
    ref, boundary, digest = bind(items, done)
    assert boundary['schema'] == contract.LOCAL_BOUNDARY_SCHEMA_V4
    assert boundary['completed_digest'] == original_digest
    assert boundary['outputs'][0]['rows'] == 0 and boundary['state_ids'] == ()
    assert completed_boundary_material_refs(b''.join(store.read(original_ref, max_bytes=original_ref.size_bytes)), bounds=bounds) == ()
    raw = encode_wire(done, type_name='WorkCompletion', bounds=bounds)
    completed_ref = store.put(iter((raw,)), max_bytes=len(raw), media_type='application/x-demiflow-work-completion-v1')
    contributed = CutContribution(cut.cut_id, done.participant_id, done.boot_id, (), {}, {}, (), (), {}, False,
        schema='demiflow.dataflow_cut_contribution.v7', work_id=work.work_id, allocation_id=done.allocation_id,
        assignment_epoch=done.assignment_epoch, completion_ref=completed_ref, local_boundary_ref=ref)
    checked, actual = read_saved_boundary(contributed, work=work, graph=graph, physical=physical,
        store=store, bounds=bounds, completion=done)
    assert checked == boundary and actual == digest
    other = list(items); other[4] = replace(cut, cut_id=sha('other-cut'))
    next_ref, next_boundary, next_digest = bind(other, done)
    assert next_ref != ref and next_digest != digest
    assert next_boundary['outputs'] == boundary['outputs']
    assert wire_digest(done, 'WorkCompletion', bounds) == original_digest
    assert done.boundary_ref == original_ref


@pytest.mark.parametrize('mode', ['memory_incremental', 'finite_sealed'])
def test_fused_natural_boundary_records_only_original_terminal_and_stage_outputs(mode):
    from test_runtime_v3_c import make
    from demiflow.execution.exchange.boundary_proof import prove_local_boundaries
    items = list(original())
    bounds, store, graph, physical, cut, work, facts = items
    terminal = replace(graph.nodes[0], occurrence_id=sha('fused-terminal'), kind='terminal')
    graph = replace(graph, nodes=(replace(graph.nodes[0], kind='transform'),))
    edge = make('GraphEdge', edge_id=sha('fused-edge'), producer=graph.nodes[0].occurrence_id,
                consumer=terminal.occurrence_id, output_port='main', input_port='main')
    graph = replace(graph, nodes=(*graph.nodes, terminal), edges=(edge,), terminals=(terminal.occurrence_id,))
    spec = make('ExchangeSpec', edge_id=edge.edge_id, channel_id='fused-channel',
        producer_partitions=(work.partition_id,), consumer_partitions=(work.partition_id,),
        mode=mode, routing='forward', route_epoch=1)
    stage = replace(physical.stages[0], occurrences=tuple(node.occurrence_id for node in graph.nodes))
    physical = replace(physical, stages=(stage,), exchanges=(spec,))
    output = facts['outputs'][0]
    output['occurrence_id'] = terminal.occurrence_id
    output['output_id'] = contract.checkpoint_output_id(output, work_id=work.work_id, bounds=bounds)
    items[2:4] = graph, physical
    done = completion(items, persist_completion_boundary(**facts))
    _, boundary, digest = bind(items, done)
    proof = prove_local_boundaries({work.work_id: boundary}, cut=cut, graph=graph, physical=physical,
        store=store, bounds=bounds, delivery_evidence={}, terminal_evidence={}, completed_evidence={work.work_id: done})
    assert proof.boundary_digests[work.work_id] == digest
    assert not done.channels and not boundary['outputs'][0]['blocks']
    # A made-up zero-row internal port is still not a natural boundary port.
    extra = dict(output, occurrence_id=edge.producer)
    extra['output_id'] = contract.checkpoint_output_id(extra, work_id=work.work_id, bounds=bounds)
    facts['outputs'].append(extra)
    facts['outputs'].sort(key=lambda item: item['output_id'])
    altered = completion(items, persist_completion_boundary(**facts))
    with pytest.raises(DataflowError, match='logical output port'):
        bind(items, altered)


def test_fused_internal_edge_sharing_external_port_never_requires_routed_blocks():
    from copy import deepcopy
    from test_d14_boundary_proof import prove
    from test_runtime_v3_c import make
    items = list(fixture())
    bounds, store, graph, physical, cut, works, boundaries = items
    internal = replace(graph.nodes[0], occurrence_id=sha('fused-internal-consumer'))
    edge = make('GraphEdge', edge_id=sha('fused-internal-edge'), producer=graph.nodes[0].occurrence_id,
                consumer=internal.occurrence_id, output_port='main', input_port='main')
    spec = replace(physical.exchanges[0], edge_id=edge.edge_id, channel_id='fused-channel', consumer_partitions=('p',))
    items[2] = replace(graph, nodes=(*graph.nodes, internal), edges=(*graph.edges, edge))
    stages = (replace(physical.stages[0], occurrences=(*physical.stages[0].occurrences, internal.occurrence_id)),
              physical.stages[1])
    items[3] = replace(physical, stages=stages, exchanges=(*physical.exchanges, spec))
    proof = prove(items)
    assert set(proof.boundary_digests) == set(boundaries)
    output = boundaries[works['p'].work_id]['outputs'][0]
    invented = deepcopy(output['blocks'][0])
    invented['stream'].update(edge_id=edge.edge_id, target_partition='p')
    invented['block'].update(delivery_id=sha('invented-internal-delivery'), block_id=sha('invented-internal-block'))
    output['blocks'].append(invented)
    output['output_id'] = contract.checkpoint_output_id(output, work_id=works['p'].work_id, bounds=bounds)
    with pytest.raises(DataflowError, match='sealed exchange membership'):
        prove(items)


@pytest.mark.parametrize('change', ['owner', 'port', 'partition', 'missing-port', 'state', 'budget', 'media'])
def test_natural_boundary_rejects_changed_original_facts_before_writing(change):
    items = original()
    bounds, store, graph, physical, cut, work, facts = items
    if change == 'port':
        facts['outputs'][0]['output_port'] = 'foreign'
    elif change == 'partition':
        facts['outputs'][0]['partition_id'] = 'foreign'
    elif change == 'missing-port':
        facts['outputs'] = []
    elif change == 'state':
        facts['state_ids'] = [graph.nodes[0].occurrence_id]
    if facts['outputs']:
        facts['outputs'][0]['output_id'] = contract.checkpoint_output_id(facts['outputs'][0], work_id=work.work_id, bounds=bounds)
    ref = persist_completion_boundary(**facts)
    done = completion(items, ref)
    if change == 'owner':
        done = replace(done, assignment_epoch=done.assignment_epoch + 1)
    elif change == 'budget':
        items = list(items); items[0] = replace(bounds, max_control_bytes=128, max_state_bytes=128)
    elif change == 'media':
        store.objects[ref.digest] = b'corrupt'
    writes = store.physical_writes
    with pytest.raises(DataflowError):
        bind(items, done)
    assert store.physical_writes == writes


def test_completed_facts_keep_logical_prefix_positions_and_never_invent_empty_state():
    items = original()
    bounds, store, graph, physical, cut, work, facts = items
    output = facts['outputs'][0]
    output.update(start_output=7, end_output=7)
    output['output_id'] = contract.checkpoint_output_id(output, work_id=work.work_id, bounds=bounds)
    facts['prefix']['output_positions'] = [dict(occurrence_id=output['occurrence_id'],
        partition_id=work.partition_id, output_port='main', end_output=7)]
    ref = persist_completion_boundary(**facts)
    done = completion(items, ref)
    _, value, _ = bind(items, done)
    assert value['outputs'][0]['start_output'] == 7
    assert value['prefix']['output_positions'][0]['end_output'] == 7
    assert not value['state_ids']


def test_natural_completion_rejects_enlarged_original_bounds_before_material_read():
    items = original()
    done = completion(items, persist_completion_boundary(**items[-1]))
    class NoReads:
        def read(self, *args, **kwargs):
            raise AssertionError('enlarged bounds must fail before reading material')
    changed = list(items)
    changed[0] = replace(items[0], max_control_bytes=items[0].max_control_bytes + 1)
    changed[1] = NoReads()
    with pytest.raises(DataflowError, match='bounded physical ceilings'):
        bind(changed, done)


def test_actual_state_member_bytes_are_bound_without_fabricating_active_states():
    items = list(original())
    items[2] = replace(items[2], nodes=(replace(items[2].nodes[0], kind='transform'),), terminals=())
    items[6]['outputs'] = []
    bounds, store, graph, physical, cut, work, facts = items
    occurrence = graph.nodes[0].occurrence_id
    facts['state_ids'] = [occurrence]
    ref = persist_completion_boundary(**facts)
    raw = b'original frozen kernel bytes'
    state = store.put(iter((raw,)), max_bytes=len(raw), media_type='application/x-demiflow-state')
    done = replace(completion(items, ref), operator_states={occurrence: state})
    _, boundary, digest = bind(items, done)
    assert boundary['state_ids'] == (occurrence,)
    changed = b'changed frozen kernel bytes'
    different = store.put(iter((changed,)), max_bytes=len(changed), media_type=state.media_type)
    other = replace(done, operator_states={occurrence: different})
    assert bind(items, other)[2] != digest
    assert done.operator_states[occurrence] == state


@pytest.mark.parametrize('schema', ['demiflow.work_completion.v2', 'demiflow.work_completion.v3'])
def test_actual_completed_binding_enters_candidate_and_final_recovery_without_worker_event(schema):
    from demiflow.execution.contracts.dataflow import RecoveryImage
    from demiflow.execution.exchange.boundary_proof import prove_local_boundaries, prove_confirmed_local_boundaries
    items = original()
    bounds, store, graph, physical, cut, work, facts = items
    done = completion(items, persist_completion_boundary(**facts))
    if schema == 'demiflow.work_completion.v3':
        done = replace(done, schema=schema, source_window_usage=())
    ref, boundary, digest = bind(items, done)
    proof = prove_local_boundaries({work.work_id: boundary}, cut=cut, graph=graph, physical=physical,
        store=store, bounds=bounds, delivery_evidence={}, terminal_evidence={}, completed_evidence={work.work_id: done})
    assert proof.boundary_digests[work.work_id] == digest
    assert proof.completed_digests[work.work_id] == wire_digest(done, 'WorkCompletion', bounds)
    raw = encode_wire(done, type_name='WorkCompletion', bounds=bounds)
    completion_ref = store.put(iter((raw,)), max_bytes=len(raw), media_type='application/x-demiflow-work-completion-v1')
    cut = replace(cut, final=True)
    contribution = CutContribution(cut.cut_id, done.participant_id, done.boot_id, (), {}, {}, (), (), {}, True,
        schema='demiflow.dataflow_cut_contribution.v7', work_id=work.work_id, allocation_id=done.allocation_id,
        assignment_epoch=done.assignment_epoch, completion_ref=completion_ref, local_boundary_ref=ref)
    image = RecoveryImage(sha('actual-confirmed'), cut, (contribution,), {}, (),
        schema='demiflow.dataflow_recovery_image.v7', resume_work_ids=(),
        completed_work={work.work_id: completion_ref}, material_roots=(ref, completion_ref))
    checked = prove_confirmed_local_boundaries({work.work_id: boundary}, image=image, physical=physical,
        graph=graph, store=store, bounds=bounds, boundary_digests={work.work_id: digest}, terminal_evidence={})
    assert checked.completed_digests == proof.completed_digests
    active_only = prove_confirmed_local_boundaries({}, image=image, physical=physical,
        graph=graph, store=store, bounds=bounds, boundary_digests={}, terminal_evidence={})
    assert active_only == checked
    # A current member still has the original frozen source membership even
    # when 13 supplies only completed evidence rather than an active capture.
    changed_work = replace(work, source_split_ids=(sha('omitted-original-split'),))
    changed_cut = replace(cut, work_specs={work.work_id: changed_work})
    with pytest.raises(DataflowError, match='original source cursors'):
        prove_local_boundaries({}, cut=changed_cut, graph=graph, physical=physical,
            store=store, bounds=bounds, delivery_evidence={}, terminal_evidence={},
            completed_evidence={work.work_id: done})
    inherited = replace(image, commit_id=sha('inherited-confirmed'), cut=replace(cut,
        cut_id=sha('inherited-cut'), sequence=cut.sequence + 1, participants=(), work_specs={}, work_assignments={}))
    checked = prove_confirmed_local_boundaries({work.work_id: boundary}, image=inherited, physical=physical,
        graph=graph, store=store, bounds=bounds, boundary_digests={work.work_id: digest}, terminal_evidence={})
    assert checked.completed_digests == proof.completed_digests and not checked.boundary_digests
    altered = thaw_json(boundary); altered['completed_digest'] = sha('other-completion')
    with pytest.raises(DataflowError, match='original natural facts'):
        prove_local_boundaries({work.work_id: altered}, cut=cut, graph=graph, physical=physical,
            store=store, bounds=bounds, delivery_evidence={}, terminal_evidence={}, completed_evidence={work.work_id: done})


def source_original(*, with_terminal=False):
    from demiflow.execution.contracts.checkpoint import cursor_json
    from demiflow.execution.contracts.dataflow import SourceSnapshot, SourceSplit, SourceCursor
    items = list(original())
    bounds, store, graph, physical, cut, work, facts = items
    source = replace(graph.nodes[0], kind='source', kernel=replace(graph.nodes[0].kernel, kind='source'))
    snapshot = SourceSnapshot(source.occurrence_id, 'items', {'version': 'fixed'}, True, 'seek', None)
    split = SourceSplit(sha('source-split'), snapshot.source_id, {}, {'next': 0}, None, 'local')
    cursor = SourceCursor(split.split_id, {'next': 3}, 3, True, None, ())
    work = replace(work, source_split_ids=(split.split_id,))
    terminal = replace(graph.nodes[0], occurrence_id=sha('source-usage-terminal'))
    graph = replace(graph, nodes=(source, terminal) if with_terminal else (source,),
                    sources=(snapshot.source_id,), terminals=())
    physical = replace(physical, sources=(snapshot,), splits=(split,))
    if with_terminal:
        physical = replace(physical, stages=(replace(physical.stages[0],
            occurrences=(source.occurrence_id, terminal.occurrence_id)),))
    cut = replace(cut, work_specs={work.work_id: work})
    items[2:6] = graph, physical, cut, work
    port = dict(occurrence_id=source.occurrence_id, input_port=None)
    stream = dict(kind='source', source_id=source.occurrence_id, split_id=split.split_id,
                  source_version=contract.checkpoint_source_version(snapshot))
    covered = dict(kind='source', through=3, complete=[])
    source_input = dict(input_id=contract.checkpoint_input_id(work.work_id, port, stream),
        port=port, stream=stream, coverage=covered, cursor=cursor_json(cursor), state_ids=[])
    facts.update(work=work, inputs=[source_input])
    facts['outputs'][0]['input_slices'] = [dict(input_id=source_input['input_id'], coverage=covered)]
    facts['outputs'][0]['output_id'] = contract.checkpoint_output_id(facts['outputs'][0], work_id=work.work_id, bounds=bounds)
    if with_terminal:
        output = dict(facts['outputs'][0], occurrence_id=terminal.occurrence_id,
            input_slices=[dict(input_id=source_input['input_id'], coverage=covered)])
        output['output_id'] = contract.checkpoint_output_id(output, work_id=work.work_id, bounds=bounds)
        facts['outputs'] = [output]
    return items, cursor


def test_actual_source_usage_is_bound_by_original_completion_bytes_without_a_second_usage_ledger():
    from demiflow.execution.contracts.execution_shares import SourceWindowGrant, SourceWindowUsage
    from demiflow.execution.exchange.boundary_proof import prove_local_boundaries
    items, cursor = source_original(with_terminal=True)
    bounds, store, graph, physical, cut, work, facts = items
    usage = SourceWindowUsage(SourceWindowGrant('1', 4, 64), 3, 17)
    done = replace(completion(items, persist_completion_boundary(**facts)),
        schema='demiflow.work_completion.v3', sources=(cursor,), source_window_usage=(usage,))
    _, boundary, digest = bind(items, done)
    proof = prove_local_boundaries({work.work_id: boundary}, cut=cut, graph=graph, physical=physical,
        store=store, bounds=bounds, delivery_evidence={}, terminal_evidence={}, completed_evidence={work.work_id: done})
    assert proof.completed_digests[work.work_id] == wire_digest(done, 'WorkCompletion', bounds)
    assert proof.boundary_digests[work.work_id] == digest
    assert done.source_window_usage == (usage,)
    changed = replace(done, source_window_usage=(replace(usage, consumed_bytes=18),))
    changed_ref, changed_boundary, changed_digest = bind(items, changed)
    assert changed_boundary['completed_digest'] != boundary['completed_digest'] and changed_digest != digest
    assert changed.boundary_ref == done.boundary_ref  # Same original logical and source positions.
    with pytest.raises(DataflowError, match='original natural facts'):
        prove_local_boundaries({work.work_id: boundary}, cut=cut, graph=graph, physical=physical,
            store=store, bounds=bounds, delivery_evidence={}, terminal_evidence={},
            completed_evidence={work.work_id: changed})


@pytest.mark.parametrize('mode', ['memory_incremental', 'durable_incremental'])
@pytest.mark.parametrize('fault', [None, 'ordinary-output', 'input', 'split', 'fused', 'effects'])
def test_independent_chunk_source_reader_excludes_only_its_original_domain_channels(mode, fault):
    from test_runtime_v3_c import make
    from demiflow.execution.contracts.dataflow import ChunkPolicy
    from demiflow.execution.contracts.dataflow_codec import compute_chunk_domain_id
    from demiflow.execution.exchange.dataflow_channels import read_completion_frontiers
    items, cursor = source_original()
    bounds, store, graph, physical, cut, work, facts = items
    source, = graph.nodes
    terminal = make('GraphNode', occurrence_id=sha('domain-terminal'), kind='terminal',
                    kernel=make('KernelSpec', kind='take_all'))
    graph = replace(graph, nodes=(source, terminal), terminals=(terminal.occurrence_id,))
    edge = make('GraphEdge', edge_id=sha('domain-edge'), producer=source.occurrence_id,
                consumer=terminal.occurrence_id, output_port='main', input_port='main')
    graph = replace(graph, edges=(edge,))
    occurrences = (source.occurrence_id, terminal.occurrence_id)
    domain = compute_chunk_domain_id(graph.action_id, physical.plan_revision, occurrences, work.source_split_ids)
    policy = ChunkPolicy('demiflow.chunk-policy.v1', domain, occurrences, work.source_split_ids,
        4, bounds.max_resident_bytes, 2, mode, bounds.max_resident_bytes,
        0 if mode == 'memory_incremental' else bounds.max_spill_bytes,
        bounds.max_control_bytes, bounds.max_control_bytes, bounds.max_control_bytes)
    spec = make('ExchangeSpec', edge_id=edge.edge_id, channel_id='domain-channel', mode=mode,
        producer_partitions=(work.partition_id,), consumer_partitions=('c',), routing='forward',
        chunk_domain_id=domain)
    consumer_stage = make('StageSpec', stage_id='domain-consumer', occurrences=(terminal.occurrence_id,),
                          partitions=('c',))
    physical = replace(physical, schema='demiflow.physical_dataflow.v7',
        stages=(*physical.stages, consumer_stage), exchanges=(spec,), chunk_policies={domain: policy},
        checkpoint_storage_bytes=1024)
    items[2:4] = graph, physical
    facts['outputs'] = []  # Actual source cursor; chunk handoffs stay in the original 13 domain proof.
    # This is the existing source completion, with no invented boundary or
    # source usage. The new source-only carrier still needs the original
    # chunk-domain proof; it cannot bypass the generic whole facts guard.
    done = completion(items, None, schema='demiflow.work_completion.v1', sources=(cursor,))
    if fault == 'ordinary-output':
        extra = replace(spec, edge_id=sha('ordinary-edge'), channel_id='ordinary', chunk_domain_id=None)
        with pytest.raises(DataflowError):
            # The current physical codec rejects this invalid domain earlier.
            replace(physical, exchanges=(spec, extra))
        return
    elif fault == 'input':
        physical = replace(physical, exchanges=(replace(spec, producer_partitions=('c',),
                                                        consumer_partitions=(work.partition_id,)),))
    elif fault == 'split':
        done = replace(done, sources=(replace(cursor, split_id=sha('foreign')),))
    elif fault == 'fused':
        physical = replace(physical, stages=(replace(physical.stages[0], occurrences=occurrences), consumer_stage))
    elif fault == 'effects':
        raw = b'not a source kernel'
        state = store.put(iter((raw,)), max_bytes=len(raw), media_type='application/x-demiflow-state')
        done = replace(done, effects=(state,))
    if fault is not None:
        with pytest.raises(DataflowError, match='independent sealed source'):
            read_completion_frontiers(done, physical=physical, store=store, bounds=bounds)
    else:
        assert read_completion_frontiers(done, physical=physical, store=store, bounds=bounds) == {}
        writes = store.physical_writes
        with pytest.raises(DataflowError, match='neither corresponding output nor fixed state'):
            persist_completion_boundary(**facts)
        assert store.physical_writes == writes and done.source_window_usage is None


def test_whole_completed_producer_and_actual_active_consumer_share_original_gap_proof():
    from types import SimpleNamespace
    from demiflow.execution.exchange import dataflow_channels as channels
    from demiflow.execution.exchange.boundary_proof import prove_local_boundaries
    from test_d14_boundary_proof import evidence
    bounds, store, graph, physical, cut, works, boundaries = fixture()
    work = works['p']; spec = physical.exchanges[0]
    state = channels.open_channels((spec,), services=SimpleNamespace(bounds=bounds, store=store, check_stop=lambda: None))
    for _ in range(2):
        state.routing.next_ordinal(spec.channel_id)
    output = boundaries[work.work_id]['outputs'][0]
    output['blocks'][0]['block']['last_route_sequence'] = 1
    output['output_id'] = contract.checkpoint_output_id(output, work_id=work.work_id, bounds=bounds)
    consumer = boundaries[works['c'].work_id]
    consumer['inputs'][0]['coverage']['blocks'][0]['last_route_sequence'] = 1
    consumer['outputs'][0]['output_id'] = contract.checkpoint_output_id(consumer['outputs'][0], work_id=works['c'].work_id, bounds=bounds)
    consumer['gaps'][0]['coverage']['blocks'][0]['last_route_sequence'] = 1
    consumer['gaps'][0]['downstream_boundary'] = contract.local_boundary_digest(**{key: consumer[key] for key in
        ('cut_id', 'work_id', 'plan_revision', 'inputs', 'outputs', 'pending_inputs')}, state_digests={}, bounds=bounds)
    prefix = dict(inputs=[], outputs=[], output_positions=[])
    exact = dict(inputs=[], outputs=[dict(stream=output['blocks'][0]['stream'],
        coverage=dict(kind='edge', through_route=0, blocks=[output['blocks'][0]['block']]))], prefix=prefix)
    refs = channels.snapshot_channels(state, cut=None, store=store, work_id=work.work_id,
        frontier=dict(closed_inputs=[], emitted_eoi=[spec.edge_id], durable_deliveries={},
            consumed_deliveries={}, transport_tails={spec.edge_id: {'c': 1}}), exact_coverage=exact)
    natural = persist_completion_boundary(work=work, inputs=[], outputs=[output], pending_inputs=[], gaps=[],
        prefix=prefix, state_ids=[], store=store, bounds=bounds)
    done = WorkCompletion('demiflow.work_completion.v2', 'run', graph.action_id, 1, 'fence',
        physical.plan_id, physical.plan_revision, work.stage_id, work.partition_id, work.work_id,
        compute_participant_id(work.stage_id, work.partition_id), *cut.work_assignments[work.work_id], (), {},
        {key: dict(kind='whole_frontier', state_ref=asdict(ref)) for key, ref in refs.items()},
        (), (), {}, 'source_exhausted', boundary_ref=natural)
    _, bound, _ = bind_completed_boundary(done, cut=cut, work=work, graph=graph, physical=physical, store=store, bounds=bounds)
    selected = {work.work_id: bound, works['c'].work_id: consumer}
    events = evidence({works['c'].work_id: consumer}, cut, graph, bounds)
    proof = prove_local_boundaries(selected, cut=cut, graph=graph, physical=physical, store=store,
        bounds=bounds, delivery_evidence=events, terminal_evidence={}, completed_evidence={work.work_id: done})
    assert set(proof.boundary_digests) == set(selected)
    consumer['gaps'] = []
    with pytest.raises(DataflowError, match='missing downstream'):
        prove_local_boundaries(selected, cut=cut, graph=graph, physical=physical, store=store,
            bounds=bounds, delivery_evidence=events, terminal_evidence={}, completed_evidence={work.work_id: done})


@pytest.mark.parametrize('total', [0, 4])
def test_natural_finite_logical_positions_match_actual_manifest_frames(total):
    from demiflow.execution.exchange.boundary_proof import prove_local_boundaries
    from test_d14_boundary_proof import evidence
    from test_finite_boundary_proof import finite_fixture
    from test_runtime_v3_x import FakeStore, make_bounds
    class ComponentStore(FakeStore):
        def read(self, ref, *, max_bytes, chunk_bytes=None):
            for raw in super().read(ref, max_bytes=max_bytes):
                size = chunk_bytes or max(1, len(raw))
                for start in range(0, len(raw), size):
                    yield raw[start:start + size]
    store = ComponentStore(); store._bounds = make_bounds()
    items, old = finite_fixture(store, total=total, position=total, exact=True)
    bounds, store, graph, physical, cut, works, boundaries = items
    work = works['p']
    output = dict(fixture()[-1][work.work_id]['outputs'][0], rows=total, end_output=total, blocks=[])
    output['output_id'] = contract.checkpoint_output_id(output, work_id=work.work_id, bounds=bounds)
    ref = persist_completion_boundary(work=work, inputs=[], outputs=[output], pending_inputs=[], gaps=[],
        prefix=dict(inputs=[], outputs=[], output_positions=[]), state_ids=[], store=store, bounds=bounds)
    done = replace(old, schema='demiflow.work_completion.v2', boundary_ref=ref)
    _, local, _ = bind_completed_boundary(done, cut=cut, work=work, graph=graph,
        physical=physical, store=store, bounds=bounds)
    selected = {**boundaries, work.work_id: local}
    events = evidence(boundaries, cut, graph, bounds)
    proof = prove_local_boundaries(selected, cut=cut, graph=graph, physical=physical, store=store,
        bounds=bounds, delivery_evidence=events, terminal_evidence={}, completed_evidence={work.work_id: done})
    positions = proof.next_prefixes[work.work_id]['output_positions']
    assert positions[0]['end_output'] == total if total else positions == ()
    output.update(rows=total + 1, end_output=total + 1)
    output['output_id'] = contract.checkpoint_output_id(output, work_id=work.work_id, bounds=bounds)
    changed = persist_completion_boundary(work=work, inputs=[], outputs=[output], pending_inputs=[], gaps=[],
        prefix=dict(inputs=[], outputs=[], output_positions=[]), state_ids=[], store=store, bounds=bounds)
    wrong = replace(done, boundary_ref=changed)
    _, selected[work.work_id], _ = bind_completed_boundary(wrong, cut=cut, work=work, graph=graph,
        physical=physical, store=store, bounds=bounds)
    with pytest.raises(DataflowError, match='actual finite manifest rows'):
        prove_local_boundaries(selected, cut=cut, graph=graph, physical=physical, store=store,
            bounds=bounds, delivery_evidence=events, terminal_evidence={}, completed_evidence={work.work_id: wrong})


def test_same_acked_completed_inputs_survive_original_open_block_compaction():
    import json
    from types import SimpleNamespace
    from test_d14_boundary_proof import completed_producer, prove
    from demiflow.execution.exchange import dataflow_channels as channels
    from demiflow.execution.exchange.boundary_proof import prove_local_boundaries
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.execution.contracts.recovery_contract import document
    items = fixture()
    bounds, store, graph, physical, cut, works, boundaries = items
    producer = completed_producer(items)
    prior = prove(items)
    spec, = physical.exchanges
    pwork, cwork = works['p'], works['c']
    # The producer naturally completes after its output prefix was ACKed.
    prefix = thaw_json(prior.next_prefixes[pwork.work_id])
    output = boundaries[pwork.work_id]['outputs'][0]
    output.update(start_output=2, rows=0, blocks=[])
    output['output_id'] = contract.checkpoint_output_id(output, work_id=pwork.work_id, bounds=bounds)
    natural = persist_completion_boundary(work=pwork, inputs=[], outputs=[output], pending_inputs=[], gaps=[],
        prefix=prefix, state_ids=[], store=store, bounds=bounds)
    channel_ref = ArtifactRef(**dict(producer.channels[spec.channel_id]['state_ref']))
    doc = json.loads(b''.join(store.read(channel_ref, max_bytes=channel_ref.size_bytes)))
    doc['exact_coverage']['prefix'] = {**prefix, 'output_positions': []}
    doc['exact_coverage']['outputs'][0]['coverage'] = dict(kind='edge', through_route=2, blocks=[])
    raw = document(doc)
    channel_ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=channel_ref.media_type)
    producer = replace(producer, schema='demiflow.work_completion.v2', boundary_ref=natural,
        channels={spec.channel_id: dict(kind='whole_frontier', state_ref=asdict(channel_ref))})
    # The actual consumer finishes with its original explicit input descriptors.
    consumer = boundaries[cwork.work_id]
    consumed = consumer['inputs'][0]
    consumed['coverage']['blocks'][0]['rows'] = [[0, 2]]
    occurrence = graph.nodes[1].occurrence_id
    consumed['state_ids'] = [occurrence]
    raw = b'original completed consumer state'
    state_ref = store.put(iter((raw,)), max_bytes=len(raw), media_type='application/x-demiflow-state')
    output = consumer['outputs'][0]
    output['input_slices'] = [dict(input_id=consumed['input_id'], coverage=consumed['coverage'])]
    output['output_id'] = contract.checkpoint_output_id(output, work_id=cwork.work_id, bounds=bounds)
    empty = dict(inputs=[], outputs=[], output_positions=[])
    natural = persist_completion_boundary(work=cwork, inputs=[consumed], outputs=[], pending_inputs=[],
        gaps=[], prefix=empty, state_ids=[occurrence], store=store, bounds=bounds)
    state = channels.open_channels((spec,), services=SimpleNamespace(store=store, bounds=bounds, check_stop=lambda: None))
    state.mark_eoi(spec.channel_id, pwork.partition_id)
    refs = channels.snapshot_channels(state, cut=None, store=store, work_id=cwork.work_id,
        frontier=dict(closed_inputs=[spec.edge_id], emitted_eoi=[], durable_deliveries={}, consumed_deliveries={}, transport_tails={}),
        exact_coverage=dict(inputs=[dict(stream=consumed['stream'], coverage=consumed['coverage'])], outputs=[], prefix=empty))
    completed = WorkCompletion('demiflow.work_completion.v2', 'run', graph.action_id, 1, 'fence',
        physical.plan_id, physical.plan_revision, cwork.stage_id, cwork.partition_id, cwork.work_id,
        compute_participant_id(cwork.stage_id, cwork.partition_id), *cut.work_assignments[cwork.work_id],
        (), {occurrence: state_ref}, {key: dict(kind='whole_frontier', state_ref=asdict(ref)) for key, ref in refs.items()},
        (), (), {}, 'source_exhausted', boundary_ref=natural)
    def check(sequence, previous, consumer_completion=completed):
        request = replace(cut, cut_id=sha('completed-prefix-' + str(sequence)), sequence=sequence)
        return prove_local_boundaries({}, cut=request, graph=graph, physical=physical, store=store, bounds=bounds,
            delivery_evidence={}, terminal_evidence={}, completed_evidence={pwork.work_id: producer,
                cwork.work_id: consumer_completion}, prior_proof=previous)
    second = check(2, prior)
    assert not second.open_blocks and second.completed_digests[cwork.work_id] == wire_digest(completed, 'WorkCompletion', bounds)
    third = check(3, second)
    assert third.completed_digests == second.completed_digests
    assert third.next_prefixes == second.next_prefixes
    # An equal numerical prefix cannot authenticate a different completion.
    changed = replace(completed, completion_reason='terminal_satisfied')
    with pytest.raises(DataflowError, match='old unprocessed block differs'):
        check(3, second, changed)
