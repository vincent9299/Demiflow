"""Actual finite seals keep processed and authorized unused suffixes separate."""
from copy import deepcopy
from dataclasses import asdict, replace
from types import SimpleNamespace
import pytest

from demiflow.execution.contracts.dataflow import ProducerCompletion, thaw_json
from demiflow.execution.contracts.work_satisfaction import make_work_satisfaction
from demiflow.execution.contracts import local_boundary as contract
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.exchange import dataflow_channels as channels
from demiflow.execution.exchange.finite_boundary import project_finite_completion_coverage, FiniteBoundaryVerifier, project_completed_streams
from demiflow.execution.exchange.local_capture import persist_completion_boundary, bind_completed_boundary
from test_finite_boundary_proof import finite_fixture, consumer_completion
from demiflow.execution.storage.segments import FINITE_RECORDS_MEDIA
from test_runtime_v3_artifact_accounting import store_fixture


def authorized(items, *, position=1, allow=True):
    bounds, store, graph, physical, cut, works, boundaries = items
    work = works['c']
    inp = deepcopy(boundaries[work.work_id]['inputs'][0])
    inp['coverage']['ranges'] = [[0, position]] if position else []
    return make_work_satisfaction(dict(schema='demiflow.work_satisfaction.v2', action_id=graph.action_id,
        plan_id=physical.plan_id, plan_revision=physical.plan_revision, work_id=work.work_id,
        assignment_epoch=cut.work_assignments[work.work_id][2], kind='local_limit',
        occurrence_id=inp['port']['occurrence_id'], limit=1, accepted_rows=1,
        satisfied_ports=[inp['port']], affected_inputs=[inp['port']] if allow else [],
        boundary_frontier=dict(inputs=[inp], pending_inputs=[])), bounds=bounds)


def setup(items, producer):
    bounds, store, graph, physical, cut, works, boundaries = items
    spec = physical.exchanges[0]
    member = ProducerCompletion('p', spec.route_epoch, 'succeeded', 3, producer.buffers[0])
    state = channels.open_channels((spec,), services=SimpleNamespace(store=store, bounds=bounds, check_stop=lambda: None))
    state.set_seal(spec.channel_id, channels.seal_scope(spec.scope_id, (member,), store=store))
    return bounds, store, physical, spec, member, state


def test_authorized_tail_preserves_later_actual_prefix_and_never_reads_unused_body(tmp_path, monkeypatch):
    with store_fixture(tmp_path) as (_, store, _):
        items, producer = finite_fixture(store)
        bounds, store, physical, spec, member, state = setup(items, producer)
        proof = authorized(items)
        original_read = store.read
        def metadata_only(ref, **kw):
            assert ref.media_type != FINITE_RECORDS_MEDIA, 'unused body was read'
            return original_read(ref, **kw)
        monkeypatch.setattr(store, 'read', metadata_only)
        value = project_finite_completion_coverage(spec=spec, partition='c', channel_state=state,
            consumed_positions={'p': 2}, work_satisfactions=(proof,), store=store, bounds=bounds)
        assert value['inputs'][0]['coverage']['ranges'] == [[0, 2]]
        assert value['unused_inputs'][0]['coverage']['ranges'] == [[2, 4]]
        assert value['unused_inputs'][0]['proof_digest'] == proof['proof_digest']
        assert not state.eoi_partitions(spec.channel_id)  # Authorization is not producer EOF.
        for position, facts in ((0, (proof,)), (2, (authorized(items, allow=False),)), (2, ())):
            with pytest.raises(DataflowError):
                project_finite_completion_coverage(spec=spec, partition='c', channel_state=state,
                    consumed_positions={'p': position}, work_satisfactions=facts, store=store, bounds=bounds)


def test_unused_completion_survives_original_write_read_bind_and_proof(tmp_path, monkeypatch):
    with store_fixture(tmp_path) as (_, store, _):
        items, producer = finite_fixture(store)
        bounds, store, physical, spec, member, state = setup(items, producer)
        _, _, graph, _, cut, works, boundaries = items
        work = works['c']; proof = authorized(items)
        # The fixture originally marks c as a transform despite declaring its
        # terminal output. Use the actual terminal kind for whole-boundary proof.
        graph = replace(graph, nodes=tuple(replace(node, kind='terminal')
            if node.occurrence_id == graph.terminals[0] else node for node in graph.nodes))
        exact = project_finite_completion_coverage(spec=spec, partition='c', channel_state=state,
            consumed_positions={'p': 2}, work_satisfactions=(proof,), store=store, bounds=bounds)
        refs = channels.snapshot_channels(state, cut=None, store=store, work_id=work.work_id,
            frontier=dict(closed_inputs=[spec.edge_id], emitted_eoi=[], durable_deliveries={}, consumed_deliveries={}, transport_tails={}),
            exact_coverage=exact)
        assert refs[spec.channel_id].media_type.endswith('channel_completion.v5')
        boundary = boundaries[work.work_id]
        natural = persist_completion_boundary(work=work, inputs=boundary['inputs'], outputs=boundary['outputs'],
            pending_inputs=[], gaps=[], prefix=boundary['prefix'], state_ids=[], store=store, bounds=bounds)
        done = replace(consumer_completion(items, member), schema='demiflow.work_completion.v4',
            completion_reason='terminal_satisfied', source_window_usage=(), work_satisfactions=(proof,), boundary_ref=natural,
            channels={key: dict(kind='whole_frontier', state_ref=asdict(ref)) for key, ref in refs.items()})
        doc, = channels.read_completion_frontiers(done, physical=physical, store=store, bounds=bounds).values()
        assert doc['exact_coverage'] == exact
        projected = project_completed_streams(done, physical=physical, store=store, bounds=bounds)
        assert thaw_json(projected['inputs']) == exact['inputs'] and thaw_json(projected['unused_inputs']) == exact['unused_inputs']
        bound = channels.bind_completion_channels(done, cut=cut, physical=physical, store=store, bounds=bounds)
        assert bound[spec.channel_id].media_type.endswith('channel_state.v7')
        _, restored, _ = bind_completed_boundary(done, cut=cut, work=work, graph=graph, physical=physical, store=store, bounds=bounds)
        assert restored['inputs'][0]['coverage']['ranges'] == ((0, 2),) and not restored['gaps']
        verifier = FiniteBoundaryVerifier(specs=(spec,), store=store, bounds=bounds)
        verifier.producer(spec, member); verifier.completion(done, doc)
        real_read, opened = store.read, []
        def observed_read(ref, **kwargs):
            if ref.media_type == FINITE_RECORDS_MEDIA: opened.append(ref)
            return real_read(ref, **kwargs)
        monkeypatch.setattr(store, 'read', observed_read)
        result = verifier.prove()[(spec.edge_id, 'p')]
        assert len(opened) == len(set(opened)) == 2  # Following unused leaves stay unopened.
        assert result.verified_frames == 2 and result.selected_rows['c'] == 2
        assert result.total_frames == 4
        with pytest.raises(DataflowError):
            channels.read_completion_frontiers(replace(done, work_satisfactions=(authorized(items, allow=False),)),
                physical=physical, store=store, bounds=bounds)


def test_shared_other_consumer_keeps_original_tail_and_historical_version_cannot_gain_unused(tmp_path):
    from demiflow.execution.exchange.completion_coverage import decode_completion_coverage
    from test_finite_boundary_proof import manifest
    with store_fixture(tmp_path) as (_, store, _):
        items, producer = finite_fixture(store)
        bounds, store, physical, spec, member, state = setup(items, producer)
        exact = project_finite_completion_coverage(spec=spec, partition='c', channel_state=state,
            consumed_positions={'p': 2}, work_satisfactions=(authorized(items),), store=store, bounds=bounds)
        for values in (dict(exact, unused_inputs=[]), dict(exact, unused_inputs=exact['unused_inputs']*2)):
            if values['unused_inputs']:
                with pytest.raises(DataflowError): decode_completion_coverage(values, bounds=bounds)
        changed=deepcopy(exact); changed['unused_inputs'][0]['coverage']['ranges']=[[3,4]]
        with pytest.raises(DataflowError): decode_completion_coverage(changed,bounds=bounds)
        with pytest.raises(DataflowError):
            decode_completion_coverage(exact,bounds=replace(bounds,max_state_bytes=1))
        shared = replace(spec, routing='rebalance', consumer_partitions=('c','d'))
        ref = manifest(store,bounds,['c','d','c','d'])
        member = replace(member,manifest_ref=ref)
        verifier=FiniteBoundaryVerifier(specs=(shared,),store=store,bounds=bounds)
        verifier.producer(shared,member)
        # One authorized consumer is finished. The other still needs the same
        # original material; no completion or release is inferred for it.
        verifier.finished_consumers[(shared.edge_id,'c')]={'p':member}
        verifier.unused[(shared.edge_id,'p','c')]=2
        stream=dict(kind='edge',edge_id=shared.edge_id,producer_partition='p',target_partition='d',route_epoch=shared.route_epoch)
        with pytest.raises(DataflowError, match='missing or changed consumer coverage'): verifier.prove()
        verifier.coverage(stream,dict(kind='finite',manifest_ref=asdict(ref),ranges=[[0,4]]))
        result=verifier.prove()[(shared.edge_id,'p')]
        assert result.verified_frames==4 and result.selected_rows=={'c':1,'d':2}
        assert store.inspect(ref)


def test_v3_downstream_stop_consumes_original_finite_prefix_without_local_limit_counter(tmp_path):
    """11 consumes an already-authorized16 fact; graph authority stays with03."""
    from demiflow.execution.contracts.dataflow import PartitionWork
    from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id, encode_wire
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.exchange.finite_unused import validate_finite_completed_input
    import json
    with store_fixture(tmp_path) as (_,store,_):
        items,producer=finite_fixture(store)
        bounds,store,physical,spec,member,state=setup(items,producer)
        graph,cut,works=items[2],items[4],items[5]
        target=works['c'];target_fact=authorized(items)
        origin=PartitionWork('demiflow.partition_work.v1',compute_whole_work_id(graph.action_id,1,'limit','limit'),
            'limit','limit',(),())
        port=dict(occurrence_id=identity('downstream-limit'),input_port='main')
        local=make_work_satisfaction(dict(schema='demiflow.work_satisfaction.v2',action_id=graph.action_id,
            plan_id=physical.plan_id,plan_revision=1,work_id=origin.work_id,assignment_epoch=3,
            kind='local_limit',occurrence_id=port['occurrence_id'],limit=1,accepted_rows=1,
            satisfied_ports=[port],affected_inputs=[],boundary_frontier=dict(inputs=[],pending_inputs=[])),bounds=bounds)
        payload=json.loads(encode_wire(origin,type_name='PartitionWork',bounds=bounds))['payload']
        proof=make_work_satisfaction(dict(schema='demiflow.work_satisfaction.v3',kind='downstream_satisfied',
            action_id=graph.action_id,plan_id=physical.plan_id,plan_revision=1,work_id=target.work_id,assignment_epoch=3,
            affected_inputs=target_fact['affected_inputs'],boundary_frontier=target_fact['boundary_frontier'],
            origins=[dict(run_id='run',allocation_id='limit-allocation',boot_id='limit-boot',work=payload,satisfaction=local)],
            demand_edges=[dict(stream=dict(kind='edge',edge_id=identity('downstream-edge'),producer_partition='c',
                target_partition='limit',route_epoch=1),consumer_work=payload,consumer_assignment_epoch=3,
                origin_ids=[local['satisfaction_id']])]),bounds=bounds)
        exact=project_finite_completion_coverage(spec=spec,partition='c',channel_state=state,
            consumed_positions={'p':2},work_satisfactions=(proof,),store=store,bounds=bounds)
        assert 'limit' not in proof and 'accepted_rows' not in proof
        assert exact['inputs'][0]['coverage']['ranges']==[[0,2]]
        assert exact['unused_inputs'][0]['coverage']['ranges']==[[2,4]]
        assert validate_finite_completed_input(exact['inputs'][0],unused_inputs=exact['unused_inputs'],
            member=member,work_satisfactions=(proof,),bounds=bounds)==2
        with pytest.raises(DataflowError):
            project_finite_completion_coverage(spec=spec,partition='c',channel_state=state,
                consumed_positions={'p':0},work_satisfactions=(proof,),store=store,bounds=bounds)
