"""Independent source EOF stays separate from ordinary output conservation."""
from contextlib import contextmanager
from dataclasses import replace

import pytest

from demiflow.execution.contracts import local_boundary as local
from demiflow.execution.contracts.dataflow import ChunkPolicy, CutContribution, RecoveryImage
from demiflow.execution.contracts.dataflow_codec import compute_chunk_domain_id, encode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.execution_shares import SourceWindowGrant, SourceWindowUsage
from demiflow.execution.exchange.local_capture import (
    persist_completed_source_boundary, _completed_source_boundary_facts,
    read_saved_boundary, read_confirmed_chunk_boundary, read_dispatched_chunk_boundary)
from test_module_11_whole_boundary import source_original, completion
from test_runtime_v3_c import make, sha
from test_chunk_cut_contract import cut as chunk_cut


def original_source(mode='memory_incremental'):
    items, cursor = source_original()
    bounds, store, graph, physical, cut, work, facts = items
    source, = graph.nodes
    terminal = make('GraphNode', occurrence_id=sha('domain-terminal'), kind='terminal',
                    kernel=make('KernelSpec', kind='take_all'))
    edge = make('GraphEdge', edge_id=sha('domain-edge'), producer=source.occurrence_id,
                consumer=terminal.occurrence_id, output_port='main', input_port='main')
    occurrences = source.occurrence_id, terminal.occurrence_id
    domain = compute_chunk_domain_id(graph.action_id, physical.plan_revision, occurrences, work.source_split_ids)
    policy = ChunkPolicy('demiflow.chunk-policy.v1', domain, occurrences, work.source_split_ids,
        4, bounds.max_resident_bytes, 2, mode, bounds.max_resident_bytes,
        0 if mode == 'memory_incremental' else bounds.max_spill_bytes,
        bounds.max_control_bytes, bounds.max_control_bytes, bounds.max_control_bytes)
    spec = make('ExchangeSpec', edge_id=edge.edge_id, channel_id='domain-channel', mode=mode,
        producer_partitions=(work.partition_id,), consumer_partitions=('c',), routing='forward',
        chunk_domain_id=domain)
    consumer = make('StageSpec', stage_id='domain-consumer', occurrences=(terminal.occurrence_id,), partitions=('c',))
    graph = replace(graph, nodes=(source, terminal), edges=(edge,), terminals=(terminal.occurrence_id,))
    physical = replace(physical, schema='demiflow.physical_dataflow.v7',
        stages=(*physical.stages, consumer), exchanges=(spec,), chunk_policies={domain: policy},
        checkpoint_storage_bytes=1024)
    items[2:4] = graph, physical
    ref = persist_completed_source_boundary(work=work, domain_id=domain, source_cursor=cursor,
        store=store, bounds=bounds)
    # Construct only once as v3: the explicit new media is forbidden in v2.
    legacy = completion(items, None, schema='demiflow.work_completion.v1', sources=(cursor,))
    done = replace(legacy, schema='demiflow.work_completion.v3', boundary_ref=ref,
        source_window_usage=(SourceWindowUsage(SourceWindowGrant('1', 4, 4096), 3, 64),))
    raw = encode_wire(done, type_name='WorkCompletion', bounds=bounds)
    complete_ref = store.put(iter((raw,)), max_bytes=len(raw), media_type='application/x-demiflow-work-completion-v1')
    request = chunk_cut(work, cut_id=cut.cut_id, work_assignments=cut.work_assignments,
                        handoff_completions={work.work_id: complete_ref})
    from demiflow.execution.contracts.chunk_boundary import work_identity
    document = dict(schema=local.LOCAL_BOUNDARY_SCHEMA_V3, cut_id=request.cut_id,
        work_id=work.work_id, plan_revision=physical.plan_revision, inputs=[], outputs=[],
        pending_inputs=[], gaps=[], state_ids=[], prefix=dict(inputs=[], outputs=[], output_positions=[]),
        chunk_state=dict(completed_digest=None, work_identity=work_identity(work), input_cursor=None,
            input_origins=[], processed_input=None, output=None, building_chunks=[], ready_chunks=[], retained_chunks=[]))
    raw = local.encode_local_boundary(document, bounds=bounds)
    wrapper_ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=local.LOCAL_BOUNDARY_MEDIA_V3)
    value = CutContribution(request.cut_id, done.participant_id, done.boot_id, done.sources,
        {}, {}, (), (), {}, False, schema='demiflow.dataflow_cut_contribution.v6',
        work_id=work.work_id, allocation_id=done.allocation_id, assignment_epoch=done.assignment_epoch,
        completion_ref=complete_ref, local_boundary_ref=wrapper_ref)
    args = dict(work=work, graph=graph, physical=physical, store=store, bounds=bounds)
    return done, value, request, document, args


@pytest.mark.parametrize('mode', ['memory_incremental', 'durable_incremental'])
def test_source_eof_uses_actual_cursor_and_explicit_domain_without_fictitious_output(mode):
    done, value, request, document, args = original_source(mode)
    facts, policy = _completed_source_boundary_facts(done, **{key: args[key] for key in
        ('work', 'physical', 'store', 'bounds')})
    assert facts['source_cursor']['next_sequence'] == 3
    assert facts['domain_id'] == policy.domain_id
    checked, digest = read_saved_boundary(value, completion=done, **args)
    assert checked['inputs'] == checked['outputs'] == checked['state_ids'] == ()
    assert checked['chunk_state']['completed_digest'] is None
    assert value.sources == done.sources and done.source_window_usage[0].consumed_rows == 3
    image = RecoveryImage(sha('source-ack'), request, (value,), {}, done.sources,
        schema='demiflow.dataflow_recovery_image.v6', completed_work={done.work_id: value.completion_ref},
        chunk_frontiers={}, resume_work_ids=(), material_roots=(value.local_boundary_ref,
            value.completion_ref, done.boundary_ref), evidence_refs=(), drained_outputs=())
    recovered, recovered_digest = read_confirmed_chunk_boundary(value, image=image, completion=done,
        **{key: argument for key, argument in args.items() if key != 'work'})
    assert recovered == checked and recovered_digest == digest
    with pytest.raises(DataflowError, match='original active work'):
        read_dispatched_chunk_boundary(value, **args)
    with pytest.raises(DataflowError, match='source cursors'):
        read_saved_boundary(value, **args)


@pytest.mark.parametrize('fault', ['domain', 'cursor', 'work', 'owner', 'contribution_cursor', 'common_input'])
def test_changed_source_or_wrapper_evidence_is_rejected(fault):
    done, value, request, document, args = original_source()
    store, bounds = args['store'], args['bounds']
    if fault in ('domain', 'cursor', 'work'):
        from demiflow.execution.contracts.checkpoint import cursor_json
        changed = dict(schema=local.COMPLETED_SOURCE_BOUNDARY_SCHEMA,
            work_id=done.work_id, domain_id=next(iter(args['physical'].chunk_policies)),
            source_cursor=cursor_json(done.sources[0]))
        if fault == 'domain': changed['domain_id'] = sha('foreign-domain')
        elif fault == 'work': changed['work_id'] = sha('foreign-work')
        else: changed['source_cursor']['next_sequence'] = 4
        from demiflow.execution.contracts.recovery_contract import document as encode
        raw = encode(changed)
        ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=local.COMPLETED_SOURCE_BOUNDARY_MEDIA)
        done = replace(done, boundary_ref=ref)
    elif fault == 'owner':
        value = replace(value, boot_id='another-boot')
    elif fault == 'contribution_cursor':
        value = replace(value, sources=(replace(done.sources[0], next_sequence=4),))
    else:
        facts = source_original()[0][-1]
        document.update(inputs=facts['inputs'], outputs=facts['outputs'])
        raw = local.encode_local_boundary(document, bounds=bounds)
        ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=local.LOCAL_BOUNDARY_MEDIA_V3)
        value = replace(value, local_boundary_ref=ref)
    with pytest.raises(DataflowError):
        read_saved_boundary(value, completion=done, **args)


def test_source_identity_and_read_budget_are_checked_before_natural_material_io(monkeypatch):
    done, value, request, document, args = original_source()
    reads = []
    monkeypatch.setattr(args['store'], 'read', lambda *a, **k: reads.append(a) or iter(()))
    call = {key: args[key] for key in ('work', 'physical', 'store', 'bounds')}
    with pytest.raises(DataflowError, match='original independent work'):
        _completed_source_boundary_facts(done, **dict(call, work=replace(args['work'], work_id=sha('other'))))
    with pytest.raises(DataflowError, match='metadata window'):
        _completed_source_boundary_facts(done, **dict(call, bounds=replace(args['bounds'], max_state_bytes=1)))
    assert reads == []


@contextmanager
def original_source_bodies(tmp_path, *, mode='memory_incremental'):
    from demiflow.data.sources import RangeSource
    from demiflow.execution.contracts.dataflow import PartitionWork, TransportEndpoint
    from demiflow.execution.contracts.dataflow_codec import compute_chunk_work_id, compute_participant_id
    from demiflow.execution.exchange.dataflow_transport import PeerBuffers
    from demiflow.execution.sources import snapshots as source
    from test_checkpoint_capture_registration import _bound_worker, _register
    from test_module_05_native_followthrough import fixture as source_fixture
    from test_chunk_contract import frontier as domain_frontier
    from test_work_completion_contract import completion as make_completion
    with _bound_worker(tmp_path) as (parent, service, lease, whole, _, worker_store):
        root, key, _, _ = _register(service, lease, whole, size=512 * 1024)
        store = parent.for_checkpoint(key)
        bounds = service._bounds
        snapshot, split, services = source_fixture(RangeSource(3), bounds=bounds)
        services.store = store
        services.host_store_domains = (store.store_id,)
        work = replace(whole, source_split_ids=(split.split_id,))
        services.work = work
        services.assignment_epoch = 3
        _, _, _, _, basis = original_source()
        terminal = basis['graph'].nodes[1]
        occurrences = snapshot.source_id, terminal.occurrence_id
        domain = compute_chunk_domain_id(service._action.action_id, 0, occurrences, (split.split_id,))
        policy = replace(next(iter(basis['physical'].chunk_policies.values())), domain_id=domain,
            occurrences=occurrences, source_split_ids=(split.split_id,), max_rows=2,
            max_pending_chunks=4, max_input_bytes=bounds.max_resident_bytes,
            max_chunk_resident_bytes=bounds.max_resident_bytes,
            max_chunk_metadata_bytes=bounds.max_control_bytes,
            source_cursor_metadata_bytes=bounds.max_control_bytes,
            source_record_metadata_bytes=bounds.max_control_bytes,
            max_chunk_spill_bytes=0)
        stages = (replace(basis['physical'].stages[0], stage_id=work.stage_id,
                          partitions=(work.partition_id,), occurrences=(snapshot.source_id,)),
                  basis['physical'].stages[1])
        spec = replace(basis['physical'].exchanges[0], producer_partitions=(work.partition_id,), chunk_domain_id=domain)
        physical = replace(basis['physical'], bounds=bounds, plan_id=root['plan_id'], plan_revision=0,
            stages=stages, exchanges=(spec,), sources=(snapshot,), splits=(split,), chunk_policies={domain: policy},
            checkpoint_storage_bytes=root['reserved_bytes'], policy=replace(basis['physical'].policy, store_id=store.store_id))
        process = service._action.action_id
        endpoint = TransportEndpoint(lease.allocation_id, None, lease.boot_id, 'host', process, None,
                                     ('local_ref', 'local_channel'), ('records',))
        controller = TransportEndpoint(None, 'controller', 'controller-boot', 'host', process, None,
                                       ('local_ref', 'local_channel'), ('records',))
        producer = PeerBuffers(bounds=bounds, endpoint=endpoint, serve=False)
        receiver = PeerBuffers(bounds=bounds, endpoint=controller, serve=False)
        producer.bind_peer(controller, shared_allowed=True)
        receiver.bind_peer(endpoint, shared_allowed=True)
        def put(records, **options):
            return producer.put(records, carriers=('local_channel',), deadline_ms=1000, **options)
        openings = []
        try:
            reader = source.open_source_reader(snapshot, split, cursor=None, services=services,
                chunk_policy=policy, put_peer=put, register_opening=openings.append)
            chunks = []
            while True:
                status, chunk, _ = reader.next_chunk(max_records=2, deadline_ms=1000)
                assert status == 'chunk'
                chunks.append(chunk)
                reader.accept_chunk(reader._ready[chunk.chunk_ordinal][1])
                if chunk.last_in_split:
                    break
            cursor = chunks[-1].end_cursor
            openings[0].close()  # Original opening retains both reader and chunk wrapper.
            ref = persist_completed_source_boundary(work=work, domain_id=domain, source_cursor=cursor,
                store=store, bounds=bounds)
            done = make_completion(schema='demiflow.work_completion.v3', run_id=root['run_id'],
                action_id=process, attempt=root['attempt'], fence=root['fence'], plan_id=root['plan_id'],
                work_id=work.work_id, stage_id=work.stage_id, partition_id=work.partition_id,
                participant_id=compute_participant_id(work.stage_id, work.partition_id),
                allocation_id=lease.allocation_id, boot_id=lease.boot_id, sources=(cursor,),
                boundary_ref=ref, source_window_usage=())
            raw = encode_wire(done, type_name='WorkCompletion', bounds=bounds)
            complete_ref = store.put(iter((raw,)), max_bytes=len(raw), media_type='application/x-demiflow-work-completion-v1')
            ready = tuple(PartitionWork('demiflow.partition_work.v1', compute_chunk_work_id(process, 0,
                stages[1].stage_id, 'c', domain, 0, chunk.chunk_ordinal), stages[1].stage_id, 'c', (),
                (chunk.input_ref,), chunk) for chunk in chunks)
            frontier = domain_frontier(domain_id=domain, source_cursors=(cursor,), ready_work=ready,
                                       next_split_ordinal=0, next_chunk_ordinal=0, finished=False)
            request = chunk_cut(work, cut_id=root['cut_id'], work_assignments={work.work_id:
                (done.allocation_id, done.boot_id, done.assignment_epoch)}, chunk_frontiers={domain: frontier},
                handoff_completions={work.work_id: complete_ref})
            def frame_call(function, *a, retained=0, _frame_retained=0, **kw):
                return function(*a, resident_bytes=bounds.max_resident_bytes,
                                retained=retained + max(0, _frame_retained), **kw)
            args = dict(cut=request, work=work, physical=physical, store=store, bounds=bounds,
                transport=receiver, deadline_ms=5000, frame_call=frame_call, maximum_frame_bytes=256 * 1024)
            if mode == 'reliable_memory':
                from demiflow.execution.exchange.local_capture import persist_completed_chunk_boundary
                from demiflow.execution.contracts.dataflow_codec import decode_wire_document
                from demiflow.execution.contracts.dataflow import thaw_json
                _, saved, _ = persist_completed_chunk_boundary(done, **args)
                chunks = [decode_wire_document(thaw_json(encoded), type_name='WorkChunk', bounds=bounds)
                          for encoded in saved['chunk_state']['retained_chunks']]
                frontier = replace(frontier, ready_work=tuple(replace(member, chunk=chunk,
                    input_refs=(chunk.input_ref,)) for member, chunk in zip(frontier.ready_work, chunks)))
                args['cut'] = replace(request, chunk_frontiers={domain: frontier})
            yield done, args, chunks, producer, parent, service
        finally:
            for opening in openings:
                opening.close()
            receiver.close(cancelled=True)
            producer.close(cancelled=True)
            store.close()


@pytest.mark.parametrize('mode', ['memory_incremental', 'reliable_memory'])
def test_original_source_material_survives_reader_close_and_saves_in_same_p(tmp_path, mode):
    from demiflow.execution.exchange.local_capture import persist_completed_chunk_boundary
    from demiflow.execution.contracts.dataflow_codec import decode_wire_document, wire_digest
    from demiflow.execution.contracts.dataflow import ArtifactRef, thaw_json
    from test_checkpoint_capture_registration import _amounts
    with original_source_bodies(tmp_path, mode=mode) as (done, args, chunks, producer, parent, service):
        before, charge = wire_digest(done, 'WorkCompletion', args['bounds']), _amounts(service._journal)[0]
        ref, local_boundary, digest = persist_completed_chunk_boundary(done, **args)
        saved = [decode_wire_document(thaw_json(encoded), type_name='WorkChunk', bounds=args['bounds'])
                 for encoded in local_boundary['chunk_state']['retained_chunks']]
        assert len(saved) == len(chunks) == 2
        assert all(type(chunk.input_ref) is ArtifactRef and parent.inspect(chunk.input_ref) for chunk in saved)
        assert [(chunk.start_cursor, chunk.end_cursor, chunk.row_count) for chunk in saved] == [
            (chunk.start_cursor, chunk.end_cursor, chunk.row_count) for chunk in chunks]
        assert before == wire_digest(done, 'WorkCompletion', args['bounds'])
        assert local_boundary['chunk_state']['completed_digest'] is None
        assert _amounts(service._journal)[0] == charge
        args['transport'].drain_releases()
        assert not args['transport']._borrows
        if mode == 'memory_incremental':
            assert all(chunk.input_ref.peer['key'] in producer._buffers for chunk in chunks)
            assert any(a.encoded_bytes != b.encoded_bytes for a, b in zip(chunks, saved))
        else:
            assert saved == chunks  # Reliable original source bytes are verified and reused.


@pytest.mark.parametrize('failure', ['publisher', 'frame_bound', 'changed_ref'])
def test_source_save_failure_keeps_original_physical_body_and_no_success_wrapper(tmp_path, failure):
    from concurrent.futures import ThreadPoolExecutor
    from demiflow.execution.exchange.local_capture import persist_completed_chunk_boundary
    from demiflow.execution.contracts.dataflow import thaw_json
    with original_source_bodies(tmp_path) as (done, args, chunks, producer, parent, service):
        if failure == 'publisher':
            frontier = next(iter(args['cut'].chunk_frontiers.values()))
            member = frontier.ready_work[0]
            peer = thaw_json(member.chunk.input_ref.peer)
            peer['producer']['boot_id'] = 'foreign-boot'
            chunk = replace(member.chunk, input_ref=replace(member.chunk.input_ref, peer=peer))
            member = replace(member, chunk=chunk, input_refs=(chunk.input_ref,))
            frontier = replace(frontier, ready_work=(member, *frontier.ready_work[1:]))
            args['cut'] = replace(args['cut'], chunk_frontiers={frontier.domain_id: frontier})
        elif failure == 'frame_bound':
            args['maximum_frame_bytes'] = 1
        else:
            done = replace(done, source_window_usage=(SourceWindowUsage(SourceWindowGrant('1', 4, 4096), 3, 64),))
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(persist_completed_chunk_boundary, done, **args)
        assert isinstance(future.exception(), DataflowError)
        args['transport'].drain_releases()
        assert not args['transport']._borrows
        assert all(chunk.input_ref.peer['key'] in producer._buffers for chunk in chunks)


@pytest.mark.parametrize('carrier', ['ready', 'completed_ref', 'retained_ref'])
def test_original_demand_projection_binds_publishers_before_any_peer_read(tmp_path, monkeypatch, carrier):
    from demiflow.execution.exchange.local_capture import completed_source_chunks
    from demiflow.execution.contracts.dataflow_codec import compute_participant_id
    from test_work_completion_contract import completion as make_completion
    import demiflow.execution.exchange.dataflow_transport as transport
    with original_source_bodies(tmp_path) as (done, args, chunks, producer, parent, service):
        frontier = next(iter(args['cut'].chunk_frontiers.values()))
        if carrier != 'ready':
            refs = {}
            for work in frontier.ready_work:
                completed = make_completion(run_id=done.run_id, action_id=done.action_id, plan_id=done.plan_id,
                    work_id=work.work_id, stage_id=work.stage_id, partition_id=work.partition_id,
                    participant_id=compute_participant_id(work.stage_id, work.partition_id, work_id=work.work_id),
                    completion_reason='chunk_exhausted', chunk=work.chunk)
                raw = encode_wire(completed, type_name='WorkCompletion', bounds=args['bounds'])
                refs[work.work_id] = args['store'].put(iter((raw,)), max_bytes=len(raw),
                    media_type='application/x-demiflow-work-completion-v1')
            frontier = replace(frontier, ready_work=(), **{
                'completed' if carrier == 'completed_ref' else 'retained_deliveries': refs})
            args['cut'] = replace(args['cut'], chunk_frontiers={frontier.domain_id: frontier})
        def forbidden(*a, **kw):
            raise AssertionError('binding projection cannot read original source body')
        monkeypatch.setattr(transport, 'read_peer', forbidden)
        selected = completed_source_chunks(done, **{key: args[key] for key in
            ('cut', 'work', 'physical', 'store', 'bounds', 'frame_call', 'deadline_ms')})
        assert selected == tuple(chunks)
        moved = replace(frontier, released_position=(0, 1), next_chunk_ordinal=1,
                        ready_work=frontier.ready_work[1:])
        selected = completed_source_chunks(done, **dict({key: args[key] for key in
            ('work', 'physical', 'store', 'bounds', 'frame_call', 'deadline_ms')},
            cut=replace(args['cut'], chunk_frontiers={moved.domain_id: moved})))
        assert selected == (chunks[1],)
        assert not args['transport']._borrows
        assert all(chunk.input_ref.peer['key'] in producer._buffers for chunk in chunks)


def test_actual_source_stop_carrier_authenticates_domain_cursor_and_authorization():
    from test_module_13_downstream_satisfaction import scenario, r4_provider
    from demiflow.execution.contracts.dataflow import SourceSplit, thaw_json
    from demiflow.execution.contracts.recovery_contract import document
    owner, cut, value, graph, fact, entry = scenario(r4_provider.__wrapped__())
    physical, store = owner._physical, owner._store
    bounds = physical.bounds
    work = cut.work_specs[value.work_id]
    source_id = entry['stream']['source_id']
    source = make('SourceSnapshot',source_id=source_id)
    split = SourceSplit(value.sources[0].split_id,source_id,{}, {'index':0},None,'local')
    occurrences = tuple(n.occurrence_id for n in graph.nodes)
    domain = compute_chunk_domain_id(graph.action_id,physical.plan_revision,occurrences,(split.split_id,))
    policy = ChunkPolicy('demiflow.chunk-policy.v1',domain,occurrences,(split.split_id,),
        2,bounds.max_resident_bytes,2,'memory_incremental',bounds.max_resident_bytes,0,
        bounds.max_control_bytes,bounds.max_control_bytes,bounds.max_control_bytes)
    physical = replace(physical,schema='demiflow.physical_dataflow.v7',sources=(source,),splits=(split,),
        exchanges=tuple(replace(e,chunk_domain_id=domain,mode='memory_incremental') for e in physical.exchanges),
        chunk_policies={domain:policy},checkpoint_storage_bytes=1024)
    ref = persist_completed_source_boundary(work=work,domain_id=domain,source_cursor=value.sources[0],
        satisfaction_ids=(fact['satisfaction_id'],),store=store,bounds=bounds)
    value = replace(value,boundary_ref=ref)
    kwargs = dict(work=work,physical=physical,store=store,bounds=bounds)
    facts, actual = _completed_source_boundary_facts(value,**kwargs)
    assert actual == policy and not facts['source_cursor']['end_of_input']
    assert facts['satisfaction_ids'] == (fact['satisfaction_id'],)
    for key, changed in [('domain_id','f'*64),('satisfaction_ids',['e'*64]),
                         ('source_cursor',{**thaw_json(facts['source_cursor']),'end_of_input':True})]:
        body=thaw_json(facts);body[key]=changed
        raw=document(body)
        altered=store.put(iter((raw,)),max_bytes=len(raw),media_type=local.COMPLETED_SOURCE_BOUNDARY_MEDIA_V2)
        with pytest.raises(DataflowError):
            _completed_source_boundary_facts(replace(value,boundary_ref=altered),**kwargs)
