"""R4 real11 ledger, channel-v8 and original16 v2 origins (no invented EOF)."""
from dataclasses import asdict, replace
from types import SimpleNamespace
import json
import pytest
from demiflow.execution.contracts.dataflow import PartitionWork, CutContribution
from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.work_satisfaction import make_work_satisfaction
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.exchange import dataflow_channels as channels
from demiflow.execution.exchange.deliveries import DeliveryExchange
from demiflow.execution.exchange.demand_evidence import freeze_evidence, merge_evidence, read_evidence, evidence_document, public_evidence
from test_runtime_v3_artifact_accounting import store_fixture
from test_whole_channel_completion import _channel, _physical, _services, _completion, _cut, _frontier


def proof_for(physical, spec, consumer, *, producer='p', epoch=3, work=None):
    stage=next(s for s in physical.stages if consumer in s.partitions)
    work=work or PartitionWork('demiflow.partition_work.v1', compute_whole_work_id('action-1',1,stage.stage_id,consumer),stage.stage_id,consumer,(),())
    port=dict(occurrence_id=stage.occurrences[0],input_port='in')
    fact=make_work_satisfaction(dict(schema='demiflow.work_satisfaction.v2', action_id='action-1',plan_id=physical.plan_id,plan_revision=1,
        work_id=work.work_id,assignment_epoch=epoch,kind='local_limit',occurrence_id=stage.occurrences[0],limit=1,accepted_rows=1,
        satisfied_ports=[port],affected_inputs=[],boundary_frontier=dict(inputs=[],pending_inputs=[])),bounds=physical.bounds)
    stream=dict(kind='edge',edge_id=spec.edge_id,producer_partition=producer,target_partition=consumer,route_epoch=spec.route_epoch)
    return freeze_evidence(dict(origins=[dict(run_id='run-1',allocation_id='allocation',boot_id='boot',work=work,satisfaction=fact)],
        demand_edges=[dict(stream=stream,consumer_work=work,consumer_assignment_epoch=epoch,origin_ids=[fact['satisfaction_id']])]),bounds=physical.bounds)


def test_all_shared_consumers_need_real_evidence_and_retry_is_immutable(tmp_path):
    with store_fixture(tmp_path) as (_,store,_):
        spec=replace(_channel('shared','p','c1'), consumer_partitions=('c1','c2'),routing='broadcast')
        physical=_physical(store,(),spec);ex=DeliveryExchange(bounds=physical.bounds,physical=physical,store=store)
        one,two=(proof_for(physical,spec,c) for c in ('c1','c2'))
        ex.record_input_satisfied(spec.edge_id,'c1',evidence=one)
        assert ex.output_demand_evidence(spec,'p') is None
        ex.record_input_satisfied(spec.edge_id,'c2')
        assert ex.output_demand_evidence(spec,'p') is None
        ex.record_input_satisfied(spec.edge_id,'c2',evidence=two)
        result=ex.output_demand_evidence(spec,'p')
        assert len(result['origins'])==len(result['demand_edges'])==2
        with pytest.raises(TypeError):result['origins']=()
        cost=ex._control_metadata();ex.record_input_satisfied(spec.edge_id,'c1',evidence=one)
        assert ex._control_metadata()==cost
        with pytest.raises(DataflowError,match='changed'):
            ex.record_input_satisfied(spec.edge_id,'c1',evidence=proof_for(physical,spec,'c1',epoch=4))
        assert ex.output_demand_evidence(spec,'p')==result


def test_forward_checks_only_reachable_targets_and_budget_refusal_is_atomic(tmp_path):
    with store_fixture(tmp_path) as (_,store,_):
        spec=replace(_channel('forward','p','c'),producer_partitions=('p','q'),consumer_partitions=('c','d'))
        physical=_physical(store,(),spec);ex=DeliveryExchange(bounds=physical.bounds,physical=physical,store=store)
        one=proof_for(physical,spec,'c')
        original=ex._bounds
        ex._bounds=replace(original,max_state_bytes=ex._control_metadata()+1)
        with pytest.raises(DataflowError):ex.record_input_satisfied(spec.edge_id,'c',evidence=one)
        assert not ex._demand_evidence and not ex._satisfied_consumers
        ex._bounds=original;ex.record_input_satisfied(spec.edge_id,'c',evidence=one)
        assert ex.output_demand_evidence(spec,'p')==public_evidence(one,bounds=physical.bounds) and ex.output_demand_evidence(spec,'q') is None
        bad=dict(one,demand_edges=[dict(one['demand_edges'][0],stream=dict(one['demand_edges'][0]['stream'],producer_partition='q'))])
        with pytest.raises(DataflowError):ex.record_input_satisfied(spec.edge_id,'c',evidence=bad)


def test_two_hop_proof_stays_flat_and_wire_roundtrips_original_works(tmp_path):
    with store_fixture(tmp_path) as (_,store,_):
        first,second=_channel('up','p','m'),_channel('down','m','c')
        physical=_physical(store,(),first,second);leaf=proof_for(physical,second,'c',producer='m')
        mid=PartitionWork('demiflow.partition_work.v1',compute_whole_work_id('action-1',1,'stage-m','m'),'stage-m','m',(),())
        row=dict(stream=dict(kind='edge',edge_id=first.edge_id,producer_partition='p',target_partition='m',route_epoch=2),
                 consumer_work=mid,consumer_assignment_epoch=5,origin_ids=[leaf['origins'][0]['satisfaction']['satisfaction_id']])
        whole=freeze_evidence(dict(leaf,demand_edges=[*leaf['demand_edges'],row]),bounds=physical.bounds)
        ex=DeliveryExchange(bounds=physical.bounds,physical=physical,store=store)
        ex.record_input_satisfied(first.edge_id,'m',evidence=whole)
        assert ex.output_demand_evidence(first,'p')==public_evidence(whole,bounds=physical.bounds)
        assert read_evidence(evidence_document(whole,bounds=physical.bounds),bounds=physical.bounds)==whole
        assert merge_evidence((whole,leaf),bounds=physical.bounds)==whole
        from demiflow.execution.contracts.work_satisfaction import freeze_demand_evidence
        public=public_evidence(whole,bounds=physical.bounds)
        assert freeze_demand_evidence(public,bounds=physical.bounds)==public


def test_channel_v8_snapshot_restore_cut_projection_and_completion_media(tmp_path):
    with store_fixture(tmp_path) as (_,store,_):
        spec=_channel('input','p','c');physical=_physical(store,(),spec);proof=proof_for(physical,spec,'c')
        state=channels.open_channels((spec,),services=_services(store));before=state.resident_bytes
        state.record_demand_evidence(proof)
        assert state.resident_bytes>before
        completion=_completion(physical,{},partition='c');cut=_cut(completion)
        refs=channels.snapshot_channels(state,cut=cut,store=store)
        ref=refs[spec.channel_id];assert ref.media_type==channels.CHANNEL_STATE_MEDIA_V8
        doc=json.loads(b''.join(store.read(ref,max_bytes=ref.size_bytes)))
        assert read_evidence(doc['demand_evidence'],bounds=physical.bounds)==proof
        assert channels.channel_material_refs(doc,media_type=ref.media_type,bounds=physical.bounds)==()
        with pytest.raises(DataflowError,match='original bounds'):
            channels.channel_material_refs(doc,media_type=ref.media_type)
        restored=channels.restore_channels((spec,),refs,services=_services(store))
        assert restored.snapshot_document(spec.channel_id)['demand_evidence']==doc['demand_evidence']
        contribution=CutContribution(cut.cut_id,completion.participant_id,'boot',(),{}, {spec.channel_id:asdict(ref)},(),(),{},False,
            schema='demiflow.dataflow_cut_contribution.v4',work_id=completion.work_id,allocation_id='allocation',assignment_epoch=3)
        assert channels.read_cut_demand_evidence(contribution,physical=physical,store=store,bounds=physical.bounds,material_roots=(ref,))==proof
        with pytest.raises(DataflowError,match='ACK'):
            channels.read_cut_demand_evidence(contribution,physical=physical,store=store,bounds=physical.bounds,material_roots=())
        refs=channels.snapshot_channels(state,cut=None,store=store,work_id=completion.work_id,frontier=_frontier(closed=(spec.edge_id,)))
        assert refs[spec.channel_id].media_type==channels.CHANNEL_COMPLETION_MEDIA_V4
        completion=replace(completion,channels={k:dict(kind='whole_frontier',state_ref=asdict(v)) for k,v in refs.items()})
        bound=channels.bind_completion_channels(completion,cut=cut,physical=physical,store=store,bounds=physical.bounds)
        assert bound[spec.channel_id].media_type==channels.CHANNEL_STATE_MEDIA_V8
        old=dict(doc,schema='demiflow.channel_state.v6')
        with pytest.raises(DataflowError):channels.channel_material_refs(old,media_type=channels.CHANNEL_STATE_MEDIA_V6,bounds=physical.bounds)


def test_current_ack_restores_origin_not_legacy_closed_boolean(tmp_path):
    from demiflow.execution.contracts.dataflow import RecoveryImage, RECOVERY_IMAGE_SCHEMA
    with store_fixture(tmp_path) as (_,store,_):
        spec=_channel('input','p','c');physical=_physical(store,(),spec);proof=proof_for(physical,spec,'c')
        state=channels.open_channels((spec,),services=_services(store));state.record_demand_evidence(proof)
        done=_completion(physical,{},partition='c');cut=_cut(done)
        refs=channels.snapshot_channels(state,cut=cut,store=store);ref=refs[spec.channel_id]
        contribution=CutContribution(cut.cut_id,done.participant_id,'boot',(),{}, {spec.channel_id:asdict(ref)},(),(),{},False,
            schema='demiflow.dataflow_cut_contribution.v4',work_id=done.work_id,allocation_id='allocation',assignment_epoch=3)
        image=RecoveryImage(identity('confirmed-demand'),cut,(contribution,),{},(),schema=RECOVERY_IMAGE_SCHEMA,
            resume_work_ids=(done.work_id,),material_roots=(ref,))
        prior=dict(deliveries={},edge_eoi=[],satisfied_inputs=[])
        target=DeliveryExchange(bounds=physical.bounds,physical=physical,store=store)
        calls=[]
        def custody(actual,parked):assert actual is image and parked is prior;calls.append(actual)
        target.restore_parked_channels(prior,image=image,assert_recovered_custody=custody)
        assert calls==[image] and target.output_demand_evidence(spec,'p')==public_evidence(proof,bounds=physical.bounds)
        legacy=DeliveryExchange(bounds=physical.bounds,physical=physical,store=store)
        legacy.restore_parked_channels(dict(prior,satisfied_inputs=[[spec.edge_id,'c']]))
        assert legacy.output_demand_evidence(spec,'p') is None
        refused=DeliveryExchange(bounds=physical.bounds,physical=physical,store=store)
        def reject(*_):raise DataflowError('FENCED','not the current ACK')
        with pytest.raises(DataflowError):refused.restore_parked_channels(prior,image=image,assert_recovered_custody=reject)
        assert refused.output_demand_evidence(spec,'p') is None


def test_retired_completion_preserves_original_demand_proof_in_current_ack(tmp_path):
    from demiflow.execution.contracts.dataflow import WORK_COMPLETION_MEDIA
    from demiflow.execution.contracts.dataflow_codec import encode_wire
    with store_fixture(tmp_path) as (_,store,_):
        spec=_channel('input','p','c');physical=_physical(store,(),spec);proof=proof_for(physical,spec,'c')
        state=channels.open_channels((spec,),services=_services(store));done=_completion(physical,{},partition='c')
        refs=channels.snapshot_channels(state,cut=None,store=store,work_id=done.work_id,
            frontier=_frontier(closed=(spec.edge_id,)),demand_evidence=proof)
        done=replace(done,channels={k:dict(kind='whole_frontier',state_ref=asdict(v)) for k,v in refs.items()})
        raw=encode_wire(done,type_name='WorkCompletion',bounds=physical.bounds)
        ref=store.put(iter((raw,)),max_bytes=len(raw),media_type=WORK_COMPLETION_MEDIA);cut=_cut(done)
        contribution=CutContribution(cut.cut_id,done.participant_id,'boot',(),{}, {},(),(),{},False,
            schema='demiflow.dataflow_cut_contribution.v4',work_id=done.work_id,allocation_id='allocation',assignment_epoch=3,completion_ref=ref)
        assert channels.read_cut_demand_evidence(contribution,physical=physical,store=store,bounds=physical.bounds,material_roots=(ref,))==proof
        with pytest.raises(DataflowError):
            channels.read_cut_demand_evidence(replace(contribution,assignment_epoch=4),physical=physical,store=store,bounds=physical.bounds,material_roots=(ref,))


def test_original_chunk_work_payload_roundtrip_roots_and_sealed_domain(tmp_path):
    from demiflow.execution.contracts.dataflow import SourceCursor, WorkChunk
    from demiflow.execution.contracts.dataflow_codec import compute_chunk_work_id, compute_physical_digest
    from demiflow.execution.exchange.demand_evidence import evidence_roots
    from test_chunk_contract import policy
    from test_runtime_v3_c import make
    from test_whole_channel_completion import _stage
    with store_fixture(tmp_path) as (_,store,_):
        spec=_channel('chunk','p','c');physical=_physical(store,(),spec);source=_stage('source')
        split=make('SourceSplit',split_id='b'*64,source_id=source.occurrences[0])
        cp=policy(occurrences=tuple(o for s in (source,*physical.stages) for o in s.occurrences),
            handoff_mode='durable_incremental',max_chunk_spill_bytes=1<<20)
        spec=replace(spec,chunk_domain_id=cp.domain_id,storage_bytes=0)
        upstream=replace(_channel('source','source','p'),chunk_domain_id=cp.domain_id,storage_bytes=0)
        physical=replace(physical,schema='demiflow.physical_dataflow.v7',stages=(source,*physical.stages),exchanges=(upstream,spec),
            splits=(split,),chunk_policies={cp.domain_id:cp},checkpoint_storage_bytes=1<<20)
        physical=replace(physical,plan_id=compute_physical_digest(physical))
        root=store.put(iter((b'original',)),max_bytes=8,media_type='application/octet-stream')
        start=SourceCursor(split.split_id,{'next':0},0,False,None,())
        chunk=WorkChunk('demiflow.work_chunk.v1',cp.domain_id,0,0,root,start,replace(start,offset={'next':1},next_sequence=1),1,8,False)
        work=PartitionWork('demiflow.partition_work.v1',compute_chunk_work_id('action-1',1,'stage-c','c',cp.domain_id,0,0),
            'stage-c','c',(),(root,),chunk)
        proof=proof_for(physical,spec,'c',work=work)
        public=public_evidence(proof,bounds=physical.bounds)
        assert freeze_evidence(public,bounds=physical.bounds)==proof
        assert evidence_roots(proof,bounds=physical.bounds)==(root,)
        ex=DeliveryExchange(bounds=physical.bounds,physical=physical,store=store)
        ex.record_input_satisfied(spec.edge_id,'c',evidence=public)
        assert ex.output_demand_evidence(spec,'p')==public
        # Real16 v3/v5, original legal chunk and current-ACK completion root.
        from demiflow.execution.contracts.dataflow import WORK_COMPLETION_MEDIA
        from demiflow.execution.contracts.dataflow_codec import encode_wire, decode_wire, compute_participant_id
        from demiflow.execution.contracts.local_boundary import checkpoint_input_id
        target=replace(work,stage_id='stage-p',partition_id='p',work_id=compute_chunk_work_id('action-1',1,'stage-p','p',cp.domain_id,0,0))
        port=dict(occurrence_id=next(s for s in physical.stages if s.stage_id=='stage-p').occurrences[0],input_port='in')
        stream=dict(kind='edge',edge_id=upstream.edge_id,producer_partition='source',target_partition='p',route_epoch=upstream.route_epoch)
        boundary=dict(input_id=checkpoint_input_id(target.work_id,port,stream),port=port,stream=stream,
            coverage=dict(kind='edge',through_route=0,blocks=[]),cursor=None,state_ids=[])
        fact=make_work_satisfaction(dict(schema='demiflow.work_satisfaction.v3',kind='downstream_satisfied',
            action_id='action-1',plan_id=physical.plan_id,plan_revision=1,work_id=target.work_id,assignment_epoch=3,
            affected_inputs=[port],boundary_frontier=dict(inputs=[boundary],pending_inputs=[]),**public),bounds=physical.bounds)
        done=replace(_completion(physical,{},partition='p'),schema='demiflow.work_completion.v5',chunk=chunk,
            work_id=target.work_id,participant_id=compute_participant_id(target.stage_id,target.partition_id,work_id=target.work_id),
            source_window_usage=(),completion_reason='terminal_satisfied',work_satisfactions=(fact,))
        raw=encode_wire(done,type_name='WorkCompletion',bounds=physical.bounds)
        assert decode_wire(raw,type_name='WorkCompletion',bounds=physical.bounds)==done
        completion_ref=store.put(iter((raw,)),max_bytes=len(raw),media_type=WORK_COMPLETION_MEDIA)
        contribution=CutContribution(identity('retired-chunk'),done.participant_id,done.boot_id,(),{}, {},(),(),{},False,
            schema='demiflow.dataflow_cut_contribution.v4',work_id=done.work_id,allocation_id=done.allocation_id,
            assignment_epoch=done.assignment_epoch,completion_ref=completion_ref)
        assert channels.read_cut_demand_evidence(contribution,physical=physical,store=store,bounds=physical.bounds,
            material_roots=(completion_ref,))==proof
        with pytest.raises(DataflowError,match='ACK'):
            channels.read_cut_demand_evidence(contribution,physical=physical,store=store,bounds=physical.bounds,material_roots=())
        changed_chunk=replace(chunk,domain_id='f'*64)
        foreign_work=replace(work,chunk=changed_chunk,work_id=compute_chunk_work_id('action-1',1,'stage-c','c','f'*64,0,0))
        foreign_proof=proof_for(physical,spec,'c',work=foreign_work)
        with pytest.raises(DataflowError):ex.record_input_satisfied(spec.edge_id,'c',evidence=foreign_proof)


def test_new_v5_consumer_calls_official_complete_authorization_validation(tmp_path,monkeypatch):
    """Use the delivered16 v5 DTO and spy on its real authorization validator."""
    from demiflow.execution.contracts import work_satisfaction as contract
    with store_fixture(tmp_path) as (_,store,_):
        spec=_channel('input','p','c');physical=_physical(store,(),spec);proof=proof_for(physical,spec,'c')
        state=channels.open_channels((spec,),services=_services(store));done=_completion(physical,{},partition='c')
        refs=channels.snapshot_channels(state,cut=None,store=store,work_id=done.work_id,frontier=_frontier(closed=(spec.edge_id,)),demand_evidence=proof)
        done=replace(done,channels={k:dict(kind='whole_frontier',state_ref=asdict(v)) for k,v in refs.items()})
        from demiflow.execution.exchange.local_capture import persist_completion_boundary
        boundary=persist_completion_boundary(work=proof['origins'][0]['work'], inputs=[], outputs=[],
            pending_inputs=[],gaps=[],prefix=dict(inputs=[],outputs=[],output_positions=[]),state_ids=[],store=store,bounds=physical.bounds)
        done=replace(done,schema='demiflow.work_completion.v5',source_window_usage=(),
            work_satisfactions=(proof['origins'][0]['satisfaction'],),boundary_ref=boundary)
        seen=[]
        original_validate=contract.validate_work_completion_satisfactions
        def validate(actual,values,*,bounds):
            assert actual is done and values is done.work_satisfactions and bounds==physical.bounds
            for v in values:
                contract.freeze_work_satisfaction(v,bounds=bounds)
                assert v['work_id']==actual.work_id and v['assignment_epoch']==actual.assignment_epoch
            seen.append(actual);return original_validate(actual,values,bounds=bounds)
        monkeypatch.setattr(contract,'validate_work_completion_satisfactions',validate)
        bound=channels.bind_completion_channels(done,cut=_cut(done),physical=physical,store=store,bounds=physical.bounds)
        assert seen and bound[spec.channel_id].media_type==channels.CHANNEL_STATE_MEDIA_V8
        monkeypatch.setattr(contract,'validate_work_completion_satisfactions',original_validate)
        # Simulate corrupt received fields; the consumer must invoke the real
        # validator even when the DTO was constructed before the corruption.
        changed=proof_for(physical,spec,'c',epoch=4)['origins'][0]['satisfaction']
        object.__setattr__(done,'work_satisfactions',(changed,))
        with pytest.raises(DataflowError,match='another work satisfaction'):
            channels.read_completion_frontiers(done,physical=physical,store=store,bounds=physical.bounds)
