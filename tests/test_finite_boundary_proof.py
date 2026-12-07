"""Finite mixed candidates use original manifests and global frame positions."""
from copy import deepcopy
from dataclasses import asdict, replace
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts import local_boundary as contract
from demiflow.execution.contracts.dataflow import FiniteScope, ProducerCompletion, WorkCompletion
from demiflow.execution.contracts.dataflow_codec import compute_participant_id
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import encode_frame
from demiflow.execution.exchange import dataflow_channels as channels
from demiflow.execution.exchange.boundary_proof import prove_local_boundaries
from demiflow.execution.exchange.finite_boundary import verify_finite_manifest, FiniteBoundaryVerifier
from demiflow.execution.storage.segments import FINITE_RECORDS_MEDIA, SegmentForest
from test_d14_boundary_proof import fixture, evidence
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_x import make_record


def manifest(store, bounds, targets, *, values=None):
    frames = [encode_frame(make_record({'value': i if values is None else values[i]}, sequence=i), bounds, target=target)
              for i, target in enumerate(targets)]
    forest = SegmentForest(store, bounds)
    for raw in frames:
        ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=FINITE_RECORDS_MEDIA)
        forest.append(ref, rows=1)
    return forest.seal()


def finite_fixture(store, *, total=4, position=2, exact=False):
    _, _, graph, physical, cut, works, boundaries = fixture()
    bounds = store._bounds
    spec = replace(physical.exchanges[0], mode='finite_sealed', scope_id='finite-scope', storage_bytes=bounds.max_spill_bytes)
    physical = replace(physical, exchanges=(spec,), bounds=bounds,
                       scopes=(FiniteScope(spec.scope_id, spec.route_epoch, ('p',), 'input_eoi'),))
    ref = manifest(store, bounds, ['c'] * total)
    member = ProducerCompletion('p', spec.route_epoch, 'succeeded', total - 1, ref)
    state = channels.open_channels((spec,), services=SimpleNamespace(store=store, bounds=bounds, check_stop=lambda: None))
    state.register_completion(spec.channel_id, member)
    stream = dict(kind='edge', edge_id=spec.edge_id, producer_partition='p', target_partition='c', route_epoch=spec.route_epoch)
    coverage = dict(kind='finite', manifest_ref=asdict(ref), ranges=[[0, total]] if total else [])
    refs = channels.snapshot_channels(state, cut=None, store=store, work_id=works['p'].work_id,
        frontier=dict(closed_inputs=[], emitted_eoi=[spec.edge_id], durable_deliveries={}, consumed_deliveries={}, transport_tails={}),
        exact_coverage=dict(inputs=[], outputs=[dict(stream=stream, coverage=coverage)],
            prefix=dict(inputs=[],outputs=[],output_positions=[])) if exact else None)
    work = works['p']; allocation, boot, epoch = cut.work_assignments[work.work_id]
    completed = WorkCompletion('demiflow.work_completion.v1', 'run', graph.action_id, 1, 'fence',
        physical.plan_id, physical.plan_revision, work.stage_id, work.partition_id, work.work_id,
        compute_participant_id(work.stage_id, work.partition_id), allocation, boot, epoch, (), {},
        {key: dict(kind='whole_frontier', state_ref=asdict(value)) for key, value in refs.items()}, (ref,), (), {}, 'source_exhausted')
    boundary = boundaries[works['c'].work_id]
    boundary.update(schema=contract.LOCAL_BOUNDARY_SCHEMA_V2, prefix=dict(inputs=[], outputs=[], output_positions=[]))
    inp = boundary['inputs'][0]
    inp['coverage'] = {**coverage, 'ranges': [[0, position]] if position else []}
    output = boundary['outputs'][0]
    output['input_slices'][0]['coverage'] = deepcopy(inp['coverage'])
    output['output_id'] = contract.checkpoint_output_id(output, work_id=boundary['work_id'], bounds=bounds)
    digest = contract.local_boundary_digest(**{key: boundary[key] for key in
        ('cut_id','work_id','plan_revision','inputs','outputs','pending_inputs','prefix')}, state_digests={}, bounds=bounds)
    boundary['gaps'] = [dict(stream=stream, downstream_boundary=digest,
        coverage={**coverage, 'ranges': [[position,total]]}, recovery=dict(kind='material', materials=[dict(
            kind='finite', data_ref=asdict(ref), frame_start=position, frame_end=total)]))] if position < total else []
    return (bounds,store,graph,physical,cut,works,{boundary['work_id']:boundary}), completed


def prove(items, completed):
    bounds,store,graph,physical,cut,works,boundaries = items
    return prove_local_boundaries(boundaries, cut=cut, physical=physical, graph=graph, store=store, bounds=bounds,
        delivery_evidence=evidence(boundaries,cut,graph,bounds), terminal_evidence={},
        completed_evidence={completed.work_id: completed})


@pytest.mark.parametrize('total,position,exact', [(4,2,False),(4,0,True),(4,4,True),(0,0,True)])
def test_mixed_original_finite_producer_preserves_nonzero_rows_despite_zero_routing_ordinal(tmp_path,total,position,exact):
    with store_fixture(tmp_path) as (_,store,_):
        items, completed = finite_fixture(store,total=total,position=position,exact=exact)
        raw_before = {key: b''.join(store.read(ref, max_bytes=max(1,ref.size_bytes)))
                      for key,ref in [('manifest',completed.buffers[0])]}
        proof = prove(items,completed)
        assert proof.completed_digests.keys() == {completed.work_id}
        doc, = channels.read_completion_frontiers(completed,physical=items[3],store=store,bounds=items[0]).values()
        assert doc['channel_state']['routing_ordinal'] == 0
        boundary, = items[-1].values()
        assert contract.local_boundary_roots(boundary,bounds=items[0]) == (completed.buffers[0],)
        assert b''.join(store.read(completed.buffers[0],max_bytes=max(1,completed.buffers[0].size_bytes))) == raw_before['manifest']
        assert proof.next_prefixes[boundary['work_id']]['inputs'] == ()


def test_finite_global_positions_are_not_target_row_counts(tmp_path):
    with store_fixture(tmp_path) as (_,store,_):
        items,_ = finite_fixture(store)
        bounds=items[0]; spec=replace(items[3].exchanges[0],routing='rebalance',consumer_partitions=('c','d'))
        ref=manifest(store,bounds,['c','d','c','d'])
        result=verify_finite_manifest(spec=spec,producer_partition='p',manifest_ref=ref,total_frames=4,
            selections={'c':[[0,3]],'d':[[0,3]]},store=store,bounds=bounds)
        assert dict(result.target_rows)=={'c':2,'d':2}
        assert dict(result.selected_rows)=={'c':2,'d':1}
        with pytest.raises(DataflowError,match='original manifest frame count'):
            verify_finite_manifest(spec=spec,producer_partition='p',manifest_ref=ref,total_frames=4,
                selections={'c':[[0,5]],'d':[]},store=store,bounds=bounds)
        wrong=manifest(store,bounds,['c','c','c','d'])
        with pytest.raises(DataflowError,match='actual frame target'):
            verify_finite_manifest(spec=spec,producer_partition='p',manifest_ref=wrong,total_frames=4,
                selections={'c':[[0,4]],'d':[[0,4]]},store=store,bounds=bounds)


@pytest.mark.parametrize('routing', ['forward', 'rebalance', 'broadcast', 'hash'])
def test_confirmed_prefix_counts_target_rows_without_reading_an_unused_tail(tmp_path, routing):
    from demiflow.execution.exchange.finite_boundary import confirmed_finite_prefix_rows
    with store_fixture(tmp_path) as (_, store, _):
        items, _ = finite_fixture(store)
        bounds = items[0]
        targets = ('c',) if routing == 'forward' else ('c', 'd')
        spec = replace(items[3].exchanges[0], routing=routing, consumer_partitions=targets,
            keys=('value',) if routing == 'hash' else ())
        forest = SegmentForest(store, bounds)
        expected, bodies = [], []
        for index in range(6):
            ordinal = index // 2 if routing == 'broadcast' else index
            record = make_record({'value': ordinal}, sequence=ordinal)
            target = (targets[index % len(targets)] if routing == 'broadcast' else
                channels._route_targets(record, spec=spec, ordinal=index, window=spec.storage_bytes)[0])
            expected.append(target)
            raw = encode_frame(record, bounds, target=target)
            ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=FINITE_RECORDS_MEDIA)
            bodies.append(ref)
            forest.append(ref, rows=1)
        manifest_ref = forest.seal()
        verify_finite_manifest(spec=spec, producer_partition='p', manifest_ref=manifest_ref, total_frames=6,
            selections={target: () for target in targets}, store=store, bounds=bounds)
        reads = []
        class Reads:
            def __getattr__(self, name):
                return getattr(store, name)
            def read(self, ref, **kwargs):
                reads.append(ref)
                return store.read(ref, **kwargs)
        for target in targets:
            assert confirmed_finite_prefix_rows(spec=spec, producer_partition='p', target_partition=target,
                manifest_ref=manifest_ref, total_frames=6, position=3, store=Reads(), bounds=bounds) == expected[:3].count(target)
        if routing == 'hash':
            assert reads and not set(reads).intersection(bodies[3:])
        else:
            assert not reads


def test_finite_append_checks_only_new_bodies_with_original_global_routing(tmp_path):
    from demiflow.execution.exchange.finite_boundary import verify_finite_append
    from demiflow.execution.storage.segments import block_totals
    with store_fixture(tmp_path) as (_, store, _):
        items, _ = finite_fixture(store)
        bounds = items[0]
        spec = replace(items[3].exchanges[0], routing='rebalance', consumer_partitions=('c', 'd'))
        forest = SegmentForest(store, bounds)
        prefix = set()
        for index in range(16):
            raw = encode_frame(make_record({'value': index}, sequence=index), bounds, target=('c', 'd')[index % 2])
            ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=FINITE_RECORDS_MEDIA)
            forest.append(ref, rows=1)
            if index < 6:
                prefix.add(ref.key)
            if index == 5:
                root = forest.seal()
                previous = dict(ref=asdict(root), count=6, bytes=block_totals(store, root, bounds)[1])
                verify_finite_manifest(spec=spec, producer_partition='p', manifest_ref=root, total_frames=6,
                    selections={'c': [], 'd': []}, store=store, bounds=bounds)
        root = forest.seal()
        current = dict(ref=asdict(root), count=16, bytes=block_totals(store, root, bounds)[1])
        read = []
        class ConfirmedPrefix:
            def __getattr__(self, name): return getattr(store, name)
            def read(self, ref, **kwargs):
                assert ref.key not in prefix, 'Rescanned an already confirmed immutable body'
                if ref.media_type == FINITE_RECORDS_MEDIA:
                    read.append(ref.key)
                yield from store.read(ref, **kwargs)
        assert verify_finite_append(previous, current, previous_counts={'c': 3, 'd': 3}, spec=spec,
            producer_partition='p', store=ConfirmedPrefix(), bounds=bounds) == {'c': 8, 'd': 8}
        assert len(read) == len(set(read)) == 10


def test_finite_full_validation_checks_each_indexed_leaf_count(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        items, _ = finite_fixture(store)
        bounds, spec = items[0], items[3].exchanges[0]
        forest = SegmentForest(store, bounds)
        for index, declared in enumerate((2, 0)):
            raw = encode_frame(make_record({'value': index}, sequence=index), bounds, target='c')
            ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=FINITE_RECORDS_MEDIA)
            forest.append(ref, rows=declared)
        with pytest.raises(DataflowError, match='indexed frame count'):
            verify_finite_manifest(spec=spec, producer_partition='p', manifest_ref=forest.seal(),
                total_frames=2, selections={'c': []}, store=store, bounds=bounds)


def test_finite_descriptor_size_is_rejected_before_physical_read(tmp_path):
    from demiflow.execution.checkpoint.operator_finite import read_finite_spool
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.execution.exchange.finite_boundary import FINITE_SPOOL_DOCUMENT_BYTES
    with store_fixture(tmp_path) as (_, store, _):
        ref = ArtifactRef(digest='f' * 64, store_id=store.store_id, key='oversized',
            media_type='application/json', size_bytes=FINITE_SPOOL_DOCUMENT_BYTES + 1)
        class Unread:
            def read(self, *args, **kwargs):
                raise AssertionError('Oversized descriptor reached storage')
        with pytest.raises(DataflowError, match='stored document exceeds'):
            read_finite_spool(ref, store=Unread(), bounds=store._bounds)


def test_finite_gap_cannot_hide_missing_frames_or_change_manifest(tmp_path):
    with store_fixture(tmp_path) as (_,store,_):
        items,completed=finite_fixture(store)
        boundary,=items[-1].values()
        boundary['gaps']=[]
        with pytest.raises(DataflowError,match='missing or changed consumer coverage'):
            prove(items,completed)
        items,completed=finite_fixture(store)
        boundary,=items[-1].values(); gap=boundary['gaps'][0]
        other=manifest(store,items[0],['c']*4,values=[9]*4)
        gap['coverage']['manifest_ref']=asdict(other); gap['recovery']['materials'][0]['data_ref']=asdict(other)
        with pytest.raises(DataflowError,match='change.*original manifest'):
            prove(items,completed)


def test_finite_variant_requires_explicit_boundary_v2(tmp_path):
    with store_fixture(tmp_path) as (_,store,_):
        items,_=finite_fixture(store)
        boundary=deepcopy(next(iter(items[-1].values())))
        boundary.pop('prefix'); boundary['schema']=contract.LOCAL_BOUNDARY_SCHEMA
        with pytest.raises(DataflowError,match='v2'):
            contract.encode_local_boundary(boundary,bounds=items[0])


def test_finite_actual_content_hash_is_checked_even_when_store_inspect_succeeds(tmp_path):
    with store_fixture(tmp_path) as (_,store,_):
        items,completed=finite_fixture(store)
        class CorruptRead:
            def __getattr__(self,key): return getattr(store,key)
            def read(self,ref,*,max_bytes,**kwargs):
                for raw in store.read(ref,max_bytes=max_bytes,**kwargs):
                    yield raw.replace(b'"sequence":0',b'"sequence":9') if ref.media_type==FINITE_RECORDS_MEDIA else raw
        changed=(items[0],CorruptRead(),*items[2:])
        with pytest.raises(DataflowError,match='content identity'):
            prove(changed,completed)


def test_completed_projection_reads_finite_manifest_not_zero_route_counter(tmp_path):
    from demiflow.execution.exchange.finite_boundary import project_completed_streams
    with store_fixture(tmp_path) as (_,store,_):
        items,completed=finite_fixture(store,total=4)
        projected=project_completed_streams(completed,physical=items[3],store=store,bounds=items[0])
        assert len(projected['outputs'])==1
        coverage=projected['outputs'][0]['coverage']
        assert coverage['kind']=='finite' and coverage['ranges']==((0,4),)
        assert dict(coverage['manifest_ref'])==asdict(completed.buffers[0])
        with pytest.raises(TypeError): coverage['ranges']=()


@pytest.mark.parametrize('total', [0, 4])
def test_live_finite_full_projection_uses_original_owner_without_fake_completion(tmp_path, total):
    from demiflow.execution.exchange.finite_boundary import project_finite_completion_coverage
    with store_fixture(tmp_path) as (_, store, _):
        items, completed = finite_fixture(store, total=total, position=total)
        bounds, spec = items[0], items[3].exchanges[0]
        member = ProducerCompletion('p', spec.route_epoch, 'succeeded', total - 1, completed.buffers[0])
        state = channels.open_channels((spec,), services=SimpleNamespace(
            store=store, bounds=bounds, check_stop=lambda: None))
        state.register_completion(spec.channel_id, member)
        producer = project_finite_completion_coverage(spec=spec, partition='p', channel_state=state,
            store=store, bounds=bounds)
        assert producer['inputs'] == []
        assert producer['outputs'][0]['coverage']['ranges'] == ([[0, total]] if total else [])
        seal = channels.seal_scope(spec.scope_id, (member,), store=store)
        state.set_seal(spec.channel_id, seal)
        state.mark_eoi(spec.channel_id, 'p')
        with pytest.raises(DataflowError, match='consumed frame cursors'):
            project_finite_completion_coverage(spec=spec, partition='c', channel_state=state,
                store=store, bounds=bounds)
        positions = {'p': total}
        consumer = project_finite_completion_coverage(spec=spec, partition='c', channel_state=state,
            consumed_positions=positions, store=store, bounds=bounds)
        assert consumer['outputs'] == []
        assert consumer['inputs'] == producer['outputs']
        assert positions == {'p': total}


def test_live_finite_full_projection_never_promotes_partial_or_foreign_cursors(tmp_path):
    from demiflow.execution.exchange.finite_boundary import project_finite_completion_coverage
    with store_fixture(tmp_path) as (_, store, _):
        items, completed = finite_fixture(store)
        bounds, spec = items[0], items[3].exchanges[0]
        member = ProducerCompletion('p', spec.route_epoch, 'succeeded', 3, completed.buffers[0])
        state = channels.open_channels((spec,), services=SimpleNamespace(
            store=store, bounds=bounds, check_stop=lambda: None))
        state.set_seal(spec.channel_id, channels.seal_scope(spec.scope_id, (member,), store=store))
        state.mark_eoi(spec.channel_id, 'p')
        for positions, code in [({'p': 0}, 'CAPACITY_PENDING'), ({'p': 2}, 'CAPACITY_PENDING'),
                                ({'p': 5}, 'FENCED'), ({'p': True}, 'FENCED'), ({'other': 4}, 'FENCED')]:
            original = dict(positions)
            with pytest.raises(DataflowError) as error:
                project_finite_completion_coverage(spec=spec, partition='c', channel_state=state,
                    consumed_positions=positions, store=store, bounds=bounds)
            assert error.value.code == code
            assert positions == original
        class CorruptRead:
            def __getattr__(self, key):
                return getattr(store, key)
            def read(self, ref, *, max_bytes, **kwargs):
                for raw in store.read(ref, max_bytes=max_bytes, **kwargs):
                    yield raw.replace(b'"sequence":0', b'"sequence":9') if ref.media_type == FINITE_RECORDS_MEDIA else raw
        with pytest.raises(DataflowError, match='content identity'):
            project_finite_completion_coverage(spec=spec, partition='c', channel_state=state,
                consumed_positions={'p': 4}, store=CorruptRead(), bounds=bounds)


def test_finite_material_replay_selects_target_and_preserves_global_position(tmp_path):
    from demiflow.execution.exchange.material_replay import iter_material_records
    with store_fixture(tmp_path) as (_,store,_):
        items,_=finite_fixture(store)
        bounds=items[0]; spec=replace(items[3].exchanges[0],routing='rebalance',consumer_partitions=('c','d'))
        ref=manifest(store,bounds,['c','d','c','d'])
        material=dict(kind='finite',data_ref=asdict(ref),frame_start=1,frame_end=4)
        stream=dict(kind='edge',edge_id=spec.edge_id,producer_partition='p',target_partition='c',route_epoch=spec.route_epoch)
        calls=[]
        def frame_call(function,*args,retained=0,**kwargs):
            calls.append((function.__name__,retained))
            return function(*args,retained=retained,**kwargs)
        records=list(iter_material_records(material,stream=stream,spec=spec,store=store,bounds=bounds,
            frame_call=frame_call,finite_total_frames=4))
        assert [(record.inline,index) for record,index in records]==[({'value':2},2)]
        assert any(name=='decode_frame' for name,_ in calls)
        assert any(retained>0 for _,retained in calls)
        with pytest.raises(DataflowError,match='original complete manifest'):
            list(iter_material_records(material,stream=stream,spec=spec,store=store,bounds=bounds))
        wrong=manifest(store,bounds,['c','d','c','c'])
        material['data_ref']=asdict(wrong)
        reader=iter_material_records(material,stream=stream,spec=spec,store=store,bounds=bounds,finite_total_frames=4)
        with pytest.raises(DataflowError,match='actual frame target'):
            next(reader)  # A corrupt late frame must fail before yielding even the valid first selected row.


def test_block_material_replay_uses_original_block_indices(tmp_path):
    from demiflow.execution.exchange.material_replay import iter_material_records
    from demiflow.execution.contracts.record_codec import RECORD_FRAMES_MEDIA_TYPE
    from test_runtime_v3_c import sha
    with store_fixture(tmp_path) as (_,store,_):
        items,_=finite_fixture(store); bounds=items[0]
        spec=replace(items[3].exchanges[0],mode='memory_incremental',scope_id=None)
        raw=b''.join(encode_frame(make_record({'value':i},sequence=i),bounds) for i in range(3))
        ref=store.put(iter((raw,)),max_bytes=len(raw),media_type=RECORD_FRAMES_MEDIA_TYPE)
        material=dict(kind='block',data_ref=asdict(ref),frame_start=1,frame_end=3,
            delivery_id=sha('delivery'),block_id=sha('block'),block_row_start=4)
        stream=dict(kind='edge',edge_id=spec.edge_id,producer_partition='p',target_partition='c',route_epoch=spec.route_epoch)
        values=list(iter_material_records(material,stream=stream,spec=spec,store=store,bounds=bounds))
        assert [(r.inline,index) for r,index in values]==[({'value':1},4),({'value':2},5)]


def consumer_completion(items, member):
    bounds,store,graph,physical,cut,works,_=items
    spec,=physical.exchanges
    state=channels.open_channels((spec,),services=SimpleNamespace(store=store,bounds=bounds,check_stop=lambda:None))
    seal=channels.seal_scope(spec.scope_id,(member,),store=store)
    state.set_seal(spec.channel_id,seal); state.mark_eoi(spec.channel_id,'p')
    work=works['c']; allocation,boot,epoch=cut.work_assignments[work.work_id]
    refs=channels.snapshot_channels(state,cut=None,store=store,work_id=work.work_id,
        frontier=dict(closed_inputs=[spec.edge_id],emitted_eoi=[],durable_deliveries={},consumed_deliveries={},transport_tails={}))
    return WorkCompletion('demiflow.work_completion.v1','run',graph.action_id,1,'fence',physical.plan_id,
        physical.plan_revision,work.stage_id,work.partition_id,work.work_id,compute_participant_id(work.stage_id,work.partition_id),
        allocation,boot,epoch,(),{},{key:dict(kind='whole_frontier',state_ref=asdict(ref)) for key,ref in refs.items()},(),(),{},'source_exhausted')


def test_completed_consumer_must_read_same_original_producer_seal(tmp_path):
    with store_fixture(tmp_path) as (_,store,_):
        items,producer=finite_fixture(store)
        bounds,store,graph,physical,cut,_,_=items
        member=ProducerCompletion('p',physical.exchanges[0].route_epoch,'succeeded',3,producer.buffers[0])
        consumer=consumer_completion(items,member)
        proof=prove_local_boundaries({},cut=cut,physical=physical,graph=graph,store=store,bounds=bounds,
            delivery_evidence={},terminal_evidence={},completed_evidence={p.work_id:p for p in (producer,consumer)})
        assert len(proof.completed_digests)==2
        wrong=manifest(store,bounds,['c']*4,values=[9]*4)
        consumer=consumer_completion(items,replace(member,manifest_ref=wrong))
        with pytest.raises(DataflowError,match='consumer seal differs'):
            prove_local_boundaries({},cut=cut,physical=physical,graph=graph,store=store,bounds=bounds,
                delivery_evidence={},terminal_evidence={},completed_evidence={p.work_id:p for p in (producer,consumer)})


def test_forward_finite_proof_accepts_only_original_ordinal_pair(tmp_path):
    with store_fixture(tmp_path) as (_,store,_):
        items,_=finite_fixture(store); bounds=items[0]
        spec=replace(items[3].exchanges[0],producer_partitions=('p','q'),consumer_partitions=('c','d'))
        ref=manifest(store,bounds,['d','d'])
        result=verify_finite_manifest(spec=spec,producer_partition='q',manifest_ref=ref,total_frames=2,
            selections={'d':[[0,2]]},store=store,bounds=bounds)
        assert dict(result.target_rows)=={'d':2}
        with pytest.raises(DataflowError,match='reachable sealed targets'):
            verify_finite_manifest(spec=spec,producer_partition='q',manifest_ref=ref,total_frames=2,
                selections={'c':[[0,2]],'d':[[0,2]]},store=store,bounds=bounds)


def test_broadcast_finite_manifest_requires_identical_original_copy_per_target(tmp_path):
    with store_fixture(tmp_path) as (_,store,_):
        items,_=finite_fixture(store); bounds=items[0]
        spec=replace(items[3].exchanges[0],routing='broadcast',consumer_partitions=('c','d'))
        forest=SegmentForest(store,bounds)
        record=make_record({'value':'original'},sequence=10)
        for target in ('c','d'):
            raw=encode_frame(record,bounds,target=target)
            forest.append(store.put(iter((raw,)),max_bytes=len(raw),media_type=FINITE_RECORDS_MEDIA),rows=1)
        proof=verify_finite_manifest(spec=spec,producer_partition='p',manifest_ref=forest.seal(),total_frames=2,
            selections={'c':[[0,2]],'d':[[0,2]]},store=store,bounds=bounds)
        assert dict(proof.target_rows)=={'c':1,'d':1}
        changed=manifest(store,bounds,['c','d'])
        with pytest.raises(DataflowError,match='broadcast copies differ'):
            verify_finite_manifest(spec=spec,producer_partition='p',manifest_ref=changed,total_frames=2,
                selections={'c':[[0,2]],'d':[[0,2]]},store=store,bounds=bounds)


def test_confirmed_finite_candidate_reads_original_completion_and_boundary_without_live_event(tmp_path,monkeypatch):
    from demiflow.execution.contracts.dataflow import CutContribution, RecoveryImage, WORK_COMPLETION_MEDIA
    from demiflow.execution.contracts.dataflow_codec import encode_wire
    from demiflow.execution.contracts import checkpoint_control
    from demiflow.execution.exchange.boundary_proof import prove_confirmed_local_boundaries
    from test_d14_boundary_proof import saved_image
    with store_fixture(tmp_path) as (_,store,_):
        items,completion=finite_fixture(store)
        bounds,store,graph,physical,cut,works,boundaries=items
        boundary,=boundaries.values()
        raw_boundary=contract.encode_local_boundary(boundary,bounds=bounds)
        boundary_ref=store.put(iter((raw_boundary,)),max_bytes=len(raw_boundary),media_type=contract.LOCAL_BOUNDARY_MEDIA_V2)
        work=works['c']; allocation,boot,epoch=cut.work_assignments[work.work_id]
        active=CutContribution(cut.cut_id,compute_participant_id(work.stage_id,work.partition_id),boot,(),{},{},(),(),{},False,
            schema='demiflow.dataflow_cut_contribution.v5',work_id=work.work_id,allocation_id=allocation,
            assignment_epoch=epoch,local_boundary_ref=boundary_ref)
        digests={work.work_id:contract.local_boundary_digest(**{key:boundary[key] for key in
            ('cut_id','work_id','plan_revision','inputs','outputs','pending_inputs','prefix')},state_digests={},bounds=bounds)}
        raw=encode_wire(completion,type_name='WorkCompletion',bounds=bounds)
        ref=store.put(iter((raw,)),max_bytes=len(raw),media_type=WORK_COMPLETION_MEDIA)
        contribution=CutContribution(cut.cut_id,completion.participant_id,completion.boot_id,(),{}, {},completion.buffers,(),{},False,
            schema='demiflow.dataflow_cut_contribution.v4',work_id=completion.work_id,allocation_id=completion.allocation_id,
            assignment_epoch=completion.assignment_epoch,completion_ref=ref)
        image=RecoveryImage('a'*64,cut,(contribution,active),{},(),schema='demiflow.dataflow_recovery_image.v5',
            completed_work={completion.work_id:ref},resume_work_ids=(active.work_id,),
            material_roots=(ref,active.local_boundary_ref,*completion.buffers))
        monkeypatch.setattr(checkpoint_control,'decode_checkpoint_captured',
            lambda *a,**k: (_ for _ in ()).throw(AssertionError('invented live event')))
        proof=prove_confirmed_local_boundaries(boundaries,image=image,physical=physical,graph=graph,store=store,
            bounds=bounds,boundary_digests=digests,terminal_evidence={})
        assert set(proof.boundary_digests)=={active.work_id}


def test_unsealed_finite_scope_cannot_be_claimed_empty(tmp_path):
    with store_fixture(tmp_path) as (_,store,_):
        items,_=finite_fixture(store)
        verifier=FiniteBoundaryVerifier(specs=items[3].exchanges,store=store,bounds=items[0])
        with pytest.raises(DataflowError,match='lacks an original successful producer'):
            verifier.prove()


def test_empty_processed_finite_input_needs_no_fabricated_zero_output(tmp_path):
    with store_fixture(tmp_path) as (_,store,_):
        items,completed=finite_fixture(store,total=4,position=0)
        boundary,=items[-1].values()
        boundary['outputs']=[]
        boundary['gaps'][0]['downstream_boundary']=contract.local_boundary_digest(**{key:boundary[key] for key in
            ('cut_id','work_id','plan_revision','inputs','outputs','pending_inputs','prefix')},state_digests={},bounds=items[0])
        assert prove(items,completed).cut_id==items[4].cut_id


@pytest.mark.parametrize('finite',[False,True])
def test_material_reader_exposes_suspended_buffers_until_actual_close(tmp_path,finite):
    from demiflow.execution.exchange.material_replay import iter_material_records
    from demiflow.execution.contracts.record_codec import RECORD_FRAMES_MEDIA_TYPE
    from test_runtime_v3_c import sha
    with store_fixture(tmp_path) as (_,store,_):
        items,_=finite_fixture(store); bounds=items[0]
        spec=items[3].exchanges[0]
        if finite:
            ref=manifest(store,bounds,['c']*3)
            material=dict(kind='finite',data_ref=asdict(ref),frame_start=0,frame_end=3)
        else:
            spec=replace(spec,mode='memory_incremental',scope_id=None)
            raw=b''.join(encode_frame(make_record({'n':i},sequence=i),bounds) for i in range(3))
            ref=store.put(iter((raw,)),max_bytes=len(raw),media_type=RECORD_FRAMES_MEDIA_TYPE)
            material=dict(kind='block',data_ref=asdict(ref),frame_start=0,frame_end=3,
                delivery_id=sha('delivery'),block_id=sha('block'),block_row_start=0)
        stream=dict(kind='edge',edge_id=spec.edge_id,producer_partition='p',target_partition='c',route_epoch=spec.route_epoch)
        reader=iter_material_records(material,stream=stream,spec=spec,store=store,bounds=bounds,
            finite_total_frames=3 if finite else None)
        first,index=next(reader)
        assert index==0 and reader.retained_bytes>512
        held=reader.retained_bytes
        assert reader.retained_bytes==held
        reader.close()
        assert reader.retained_bytes==0 and list(reader)==[]
        assert first.inline is not None


def test_completed_stream_projection_fixes_gap_without_fake_captured_output():
    from demiflow.execution.exchange.finite_boundary import project_completed_streams
    from demiflow.execution.exchange.gap_capture import GapCapture
    from test_d14_boundary_proof import completed_producer
    items=fixture(); completed=completed_producer(items)
    bounds,store,graph,physical,cut,works,boundaries=items
    original=boundaries[works['c'].work_id]
    stream=original['inputs'][0]['stream']
    gap=GapCapture(cut_id=cut.cut_id,capture_id='a'*64,work_id=works['c'].work_id,assignment_epoch=3,
        stream=stream,downstream_boundary='b'*64,processed=original['inputs'][0]['coverage'],
        pending=dict(kind='edge',through_route=0,blocks=[]),bounds=bounds)
    assert gap.retained_bytes>0  # Real independent constructor metadata, before any body/frontier.
    gap.adopt_saved_gap(original['gaps'][0])
    projection=project_completed_streams(completed,physical=physical,store=store,bounds=bounds)
    gap.set_completed_frontier(projection)
    saved=gap.snapshot()
    assert saved['downstream_boundary']=='b'*64
    assert saved['coverage']['blocks'][0]['rows']==((1,2),)
    gap.close(); assert gap.retained_bytes==0
