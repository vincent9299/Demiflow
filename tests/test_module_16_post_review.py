"""POST-REVIEW R4/Q3: real M16 code, bounded contracts and historical gates."""
from dataclasses import replace
import hashlib
import json
from types import MappingProxyType
import pytest
from demiflow.execution.contracts import dataflow as d, dataflow_codec as wire
from demiflow.execution.contracts import work_satisfaction as ws, terminal_prefix as tp
from demiflow.execution.contracts import record_codec as rc, buffer_layout as bl
from demiflow.execution.contracts import physical_composition as pc
from demiflow.execution.contracts import completion_bounds as cb, chunk_bounds
from test_runtime_v3_c import bounds, make
from test_module_16_fixtures import work, done, completion, chunk, cut, frontier, policy, source, ref
from test_module_16_unified_decisions import physical_pair
B=bounds()


def payload(value, kind):
    return json.loads(wire.encode_wire(value,type_name=kind,bounds=B))['payload']


def downstream():
    target=work()
    origin_work=replace(target,stage_id='limit-stage',partition_id='limit-partition',
        work_id=wire.compute_chunk_work_id('action-1',0,'limit-stage','limit-partition',
            target.chunk.domain_id,0,0))
    port=dict(occurrence_id='d'*64,input_port='in')
    origin=ws.make_work_satisfaction(dict(schema=ws.SCHEMA_V2,action_id='action-1',plan_id='a'*64,
        plan_revision=0,work_id=origin_work.work_id,assignment_epoch=3,kind='local_limit',
        occurrence_id=port['occurrence_id'],limit=1,accepted_rows=1,satisfied_ports=[port],
        affected_inputs=[],boundary_frontier=dict(inputs=[],pending_inputs=[])),bounds=B)
    stream=dict(source(),split_id=target.source_split_ids[0]);target_port=dict(occurrence_id=stream['source_id'],input_port=None)
    entry=dict(input_id=ws.checkpoint_input_id(target.work_id,target_port,stream),port=target_port,
        stream=stream,coverage=dict(kind='source',through=1,complete=[]),
        cursor=dict(split_id=stream['split_id'],offset={'index':1},next_sequence=1,end_of_input=False,
            lease_ref=ref('lease'),pending_refs=[]),state_ids=[])
    raw=dict(schema=ws.SCHEMA_V3,kind='downstream_satisfied',action_id='action-1',plan_id='a'*64,
        plan_revision=0,work_id=target.work_id,assignment_epoch=3,affected_inputs=[target_port],
        boundary_frontier=dict(inputs=[entry],pending_inputs=[]),origins=[dict(run_id='run',
            allocation_id='origin-allocation',boot_id='origin-boot',work=payload(origin_work,'PartitionWork'),
            satisfaction=d.thaw_json(origin))],demand_edges=[dict(stream=dict(kind='edge',edge_id='edge',
                producer_partition=target.partition_id,target_partition=origin_work.partition_id,route_epoch=1),
                consumer_work=payload(origin_work,'PartitionWork'),consumer_assignment_epoch=3,
                origin_ids=[origin['satisfaction_id']])])
    return ws.make_work_satisfaction(raw,bounds=B)


def finished():
    return done(schema=d.WORK_COMPLETION_SCHEMA_V5,source_window_usage=(),
        completion_reason='terminal_satisfied',work_satisfactions=(downstream(),))


def test_r4_v3_control_v4_completion_v5_roots_replay_and_immutability():
    fact=downstream(); result=finished()
    assert 'limit' not in fact and 'accepted_rows' not in fact and 'satisfied_ports' not in fact
    assert ws.decode_work_satisfaction(ws.encode_work_satisfaction(fact,bounds=B),bounds=B)==fact
    command=ws.work_satisfied_command(fact,run_id='run',allocation_id='allocation',boot_id='boot',
        work=work(),assignment_epoch=3,bounds=B)
    assert command['schema']==ws.CONTROL_SCHEMA_V4
    assert tp.decode_terminal_satisfied_command(command,bounds=B)['satisfaction']==fact
    assert ws.validate_work_satisfaction_replay(fact,fact,bounds=B)==fact
    with pytest.raises(TypeError):fact['origins'][0]['run_id']='else'
    roots=ws.work_satisfaction_roots(fact,bounds=B)
    assert {r.key for r in roots}=={ref('lease')['key'],'c'*64}
    raw=wire.encode_wire(result,type_name='WorkCompletion',bounds=B)
    assert json.loads(raw)['schema']=='demiflow.runtime_wire.v14'
    assert wire.decode_wire(raw,type_name='WorkCompletion',bounds=B)==result
    assert {r.key for r in wire.wire_artifact_roots(json.loads(raw),type_name='WorkCompletion',bounds=B)} >= {ref('lease')['key'],'c'*64}
    tp.validate_terminal_completion_stop(result,fact,bounds=B)
    with pytest.raises(d.DataflowError):replace(result,schema=d.WORK_COMPLETION_SCHEMA_V4)
    with pytest.raises(d.DataflowError):replace(result,work_satisfactions=())
    with pytest.raises(d.DataflowError):replace(result,run_id='other')
    for version in ('demiflow.runtime_wire.v13','demiflow.runtime_wire.v15'):
        old=json.loads(raw);old['schema']=version
        with pytest.raises(d.DataflowError):wire.decode_wire_document(old,type_name='WorkCompletion',bounds=B)
    old=dict(command,schema=ws.CONTROL_SCHEMA_V3)
    with pytest.raises(d.DataflowError):tp.decode_terminal_satisfied_command(old,bounds=B)


@pytest.mark.parametrize('mutation',[
    lambda f:f.update(limit=1),
    lambda f:f.update(origins=[]),
    lambda f:f['origins'].append(f['origins'][0]),
    lambda f:f['origins'][0]['satisfaction'].update(schema=ws.SCHEMA_V3),
    lambda f:f['origins'][0]['work'].update(work_id='f'*64),
    lambda f:f['origins'][0]['satisfaction'].update(accepted_rows=2),
    lambda f:f['demand_edges'][0].update(consumer_assignment_epoch=2),
    lambda f:f['demand_edges'][0].update(origin_ids=[]),
    lambda f:f['demand_edges'][0].update(origin_ids=['f'*64]),
    lambda f:f['demand_edges'][0]['stream'].update(target_partition='other'),
    lambda f:f['demand_edges'].append(f['demand_edges'][0]),
    lambda f:f.update(affected_inputs=[]),
    lambda f:f.update(boundary_frontier=dict(inputs=[],pending_inputs=[])),
])
def test_r4_closed_origin_and_flat_table_reject_invalid_facts(mutation):
    fact=d.thaw_json(downstream());fact.pop('proof_digest');mutation(fact)
    with pytest.raises(d.DataflowError):ws.make_work_satisfaction(fact,bounds=B)


def test_r4_identity_cannot_change_content_and_target_owner_is_checked():
    fact=downstream(); changed=d.thaw_json(fact);changed.pop('proof_digest')
    changed['boundary_frontier']['inputs'][0]['cursor']['offset']['index']=2
    new=ws.make_work_satisfaction(changed,bounds=B)
    assert new['satisfaction_id']==fact['satisfaction_id']
    with pytest.raises(d.DataflowError):ws.validate_work_satisfaction_replay(fact,new,bounds=B)
    a=make('WorkerAssignment',run_id='run',action_id='action-1',plan_id='a'*64,plan_revision=0,
        stages=(make('StageSpec',stage_id=work().stage_id,occurrences=(source()['source_id'],)),),bounds=B)
    assert ws.validate_work_satisfaction_owner(fact,assignment=a,work=work(),assignment_epoch=3,bounds=B)==fact
    with pytest.raises(d.DataflowError):ws.validate_work_satisfaction_owner(fact,assignment=a,work=work(),assignment_epoch=4,bounds=B)
    changed=d.thaw_json(fact);changed.pop('proof_digest');changed['origins'][0]['run_id']='other'
    alien=ws.make_work_satisfaction(changed,bounds=B)
    with pytest.raises(d.DataflowError):ws.validate_work_satisfaction_owner(alien,assignment=a,work=work(),assignment_epoch=3,bounds=B)


def test_r4_nested_frontier_cut_image_event_and_prefix_require_wire14():
    c=finished();f=frontier(completed={c.work_id:c})
    request=cut(work(),chunk_frontiers={f.domain_id:f},handoff_completions={c.work_id:c},work_assignments={c.work_id:('allocation','boot',3)})
    for value,name in ((f,'ChunkFrontier'),(request,'CutRequest')):
        raw=wire.encode_wire(value,type_name=name,bounds=B);frame=json.loads(raw)
        assert frame['schema']=='demiflow.runtime_wire.v14'
        assert wire.decode_wire(raw,type_name=name,bounds=B)==value
        frame['schema']='demiflow.runtime_wire.v13'
        with pytest.raises(d.DataflowError):wire.decode_wire_document(frame,type_name=name,bounds=B)


def test_q13_supported_versions_are_immutable_actual_set():
    assert wire.RUNTIME_WIRE_SCHEMAS==frozenset(f'demiflow.runtime_wire.v{i}' for i in range(3,20))
    with pytest.raises(AttributeError):wire.RUNTIME_WIRE_SCHEMAS.add('demiflow.runtime_wire.v999')


def test_q3_snapshot_residual_is_mandatory_bounded_and_immutable():
    import pyarrow as pa
    batch=pa.record_batch([pa.array([1,2,3])],names=['x'])
    facts=bl.native_buffer_holding_facts(batch,bounds=B)
    with pytest.raises(TypeError):bl.NativeHoldingSnapshot(1,(('batch',facts),))
    for invalid in (True,-1,2**63,1.2):
        with pytest.raises(d.DataflowError):bl.NativeHoldingSnapshot(1,(('batch',facts),),invalid)
    snap=bl.NativeHoldingSnapshot(1,(('batch',facts),),32)
    assert snap.non_native_retained_bytes==32 and snap.holdings[0][1].block is batch
    with pytest.raises(AttributeError):snap.non_native_retained_bytes=0


def native_record():
    record=make('Record',inline={'body':b'x'*100},encoded_bytes=rc._typed_shape({'body':b'x'*100},B.max_row_bytes,need='encoded')[0])
    block=bl.describe_buffer_block((record,),bounds=B)
    return bl.restore_buffer_block(block.layout,block.buffers,owner=block.owner,bounds=B)[0]


def test_q3_codec_basis_pins_real_native_and_keeps_copy_increment_and_standalone_gate():
    record=native_record();seen=[]
    def callback(peak,retained,maximum,*,native_basis):
        assert type(native_basis) is tuple
        assert all(type(item) is MappingProxyType for item in native_basis)
        seen.append((peak,retained,maximum,native_basis))
    with rc.codec_workspace_scope(callback):
        rc.admit_row_copies(record.inline,B,resident_bytes=B.max_resident_bytes,retained=71)
    peak,held,maximum,basis=seen.pop()
    assert held==71 and len(basis)==1
    f=basis[0]['facts'];included=basis[0]['included_bytes']
    assert f.block is record.inline.block and included==f.backing_bytes+f.layout_bytes
    native=rc._typed_shape(record.inline,B.max_row_bytes,need='native')[1]
    assert peak==71+2*native+128+1024*len(basis) and peak-included>=71+native
    rc.admit_row_copies(record.inline,B,resident_bytes=peak,retained=71)
    with pytest.raises(d.DataflowError):rc.admit_row_copies(record.inline,B,resident_bytes=peak-1,retained=71)
    with rc.codec_workspace_scope(callback):
        raw=rc.encode_frame(record,B)
        rc.admit_encoded_record(record,rc.encode_document(record,B),B)
        size,parts=rc.frame_parts(record,B)
        assert rc.coalesce_frame_parts(parts,record,B,size=size,max_write_bytes=size,admit=lambda *a:True) is not None
        assert all(item[3] for item in seen)
        seen.clear()
        rc.decode_frame(raw,B)
        rc.admit_workspace(32,B)
        assert seen and all(item[3]==() for item in seen)
    with rc.codec_workspace_scope(lambda a,b,c:None):
        with pytest.raises(TypeError):rc.admit_workspace(1,B)


def test_q3_scope_unwinds_on_failure_and_plain_buffers_get_no_invented_basis():
    def fail(*args, native_basis):raise RuntimeError('denied')
    with pytest.raises(RuntimeError):
        with rc.codec_workspace_scope(fail):rc.encode_frame(native_record(),B)
    rc.admit_workspace(1,B)
    seen=[]
    with rc.codec_workspace_scope(lambda *args,native_basis:seen.append(native_basis)):
        rc.encode_frame(make('Record',encoded_bytes=rc.row_bytes({},max_bytes=B.max_row_bytes)),B)
    assert seen and all(v==() for v in seen)


def test_r4_complete_format_proof_whole_chunk_and_unknown_fields():
    limit=cb.CompletionMemberLimit
    one=ws.work_satisfaction_v3_member_limit(origin_count=2,demand_edge_count=4,affected_input_count=2,
        work_limit=limit(1,10000,80),local_satisfaction_limit=limit(1,16000,120),frontier_limit=limit(1,16000,120),bounds=B)
    assert one.count==1 and one.encoded_bytes>2*16000+6*10000
    assert ws.work_satisfaction_v3_member_limit(origin_count=1,demand_edge_count=1,affected_input_count=1,
        work_limit=None,local_satisfaction_limit=limit(1,1,1),frontier_limit=limit(1,1,1),bounds=B) is None
    raw=ws.encode_work_satisfaction(downstream(),bounds=B)
    assert one.encoded_bytes>=len(raw)+2
    limits={k:limit(0,0,0) for k in cb.COMPLETION_FIELDS_V4}
    limits.update(boundary_ref=limit(1,20000,32),work_satisfactions=one)
    whole=cb.work_completion_format_bound(limits,schema=d.WORK_COMPLETION_SCHEMA_V5)
    assert whole.peak_bytes>whole.decoded_resident_bytes>whole.encoded_bytes>one.encoded_bytes
    assert cb.work_completion_format_bound(dict(limits,work_satisfactions=None),schema=d.WORK_COMPLETION_SCHEMA_V5) is None
    metadata=chunk_bounds.chunk_metadata_bounds(policy(),source_cursor_bytes=4096,transfer_bytes=4096,
        input_refs=1,channels=1,buffers=0,effects=0,sinks=1,bounds=B,
        completion_schema=d.WORK_COMPLETION_SCHEMA_V5,work_satisfactions_bytes=one.encoded_bytes,
        work_satisfactions_memory=2048*one.nodes+8*one.encoded_bytes)
    assert metadata is not None and metadata['work_completion']>len(wire.encode_wire(finished(),type_name='WorkCompletion',bounds=B))


def test_physical_composition_real_services_sequential_stage_views_and_guards():
    from test_module_16_unified_decisions import composition
    from demiflow.resources.contracts import document
    physical,assignment,grant=physical_pair()
    first=physical.stages[0]
    second=replace(first,stage_id='second',partitions=('p1',),occurrences=('b'*64,),
        output_distributions={'b'*64:make('Distribution',partitions=('p1',))})
    comp=composition(('stage','second'))
    physical=replace(physical,stages=(first,second),physical_compositions={comp['composition_id']:comp})
    grant=dict(grant,composition_id=comp['composition_id'])
    raw=document(grant)
    grant_ref=d.ArtifactRef(hashlib.sha256(raw).hexdigest(),len(raw),'run','grant','application/json')
    binding=dict(assignment.physical_binding,composition_id=comp['composition_id'],grant_ref=wire.artifact_reference_fields(grant_ref))
    assignment=replace(assignment,stages=physical.stages,physical_binding=binding,
        lease=replace(assignment.lease,grant_ref=grant_ref,stage_id='stage',partition_ids=('p0',)))
    assert pc.validate_physical_assignment(assignment,physical=physical,grant=grant,
        control_bytes=100,loading_bytes=100,bounds=B)['stage_ids']==('stage','second')
    services=make('RuntimeServices',assignment=assignment,bounds=B,request_bindings=assignment.request_bindings)
    def unit(stage,partition):
        return d.PartitionWork('demiflow.partition_work.v1',wire.compute_whole_work_id(
            assignment.action_id,assignment.plan_revision,stage,partition),stage,partition,(),())
    for stage,partition in (('stage','p0'),('second','p1')):
        private=services.with_work(unit(stage,partition),assignment_epoch=2,journal=services.journal,store=services.store)
        assert private.bounds.max_resident_bytes==500 and private.store is services.store
        assert private.programs is services.programs and private.assignment is assignment
        assert services.work is None
    for stage,partition in (('outside','p0'),('second','p0')):
        with pytest.raises(d.DataflowError):services.with_work(unit(stage,partition),assignment_epoch=2,journal=services.journal,store=services.store)
    legacy=replace(services,assignment=replace(assignment,physical_binding=None))
    with pytest.raises(d.DataflowError):legacy.with_work(unit('second','p1'),assignment_epoch=2,journal=services.journal,store=services.store)
    with pytest.raises(d.DataflowError):replace(assignment,physical_binding=dict(binding,boot_id='wrong'))
    with pytest.raises(d.DataflowError):services.with_work(unit('second','p1'),assignment_epoch=0,journal=services.journal,store=services.store)
    with pytest.raises(d.DataflowError):services.with_work(replace(unit('second','p1'),work_id='f'*64),assignment_epoch=2,journal=services.journal,store=services.store)


def test_q3_original_borrow_formula_and_embedded_state_codec_keep_native_basis():
    from demiflow.execution.contracts import state_codec
    record=native_record();block=record.inline.block
    owner=bl._shared_backing_owner(object(),backing_bytes=block.resident_bytes,buffers=block.buffers)
    borrowed=bl.restore_buffer_block(block.layout,block.buffers,owner=owner,bounds=B)[0]
    seen=[]
    with rc.codec_workspace_scope(lambda peak,held,maximum,*,native_basis:seen.append((peak,native_basis))):
        rc.encode_frame(borrowed,B)
    for peak,basis in seen:
        assert len(basis)==1 and basis[0]['facts'].body_charge==0
        assert basis[0]['included_bytes']==block.resident_bytes+block._layout_resident_bytes
        assert peak>basis[0]['included_bytes']
    seen.clear()
    with rc.codec_workspace_scope(lambda peak,held,maximum,*,native_basis:seen.append((peak,native_basis))):
        _,peak=state_codec.measure([record,record],max_bytes=B.max_state_bytes,workspace_bytes=B.max_resident_bytes)
    assert seen[-1][0]==peak and len(seen[-1][1])==1
    assert seen[-1][1][0]['facts'].block is block


def test_r4_nested_member_proof_drained_image_and_event_gate_and_roots():
    from dataclasses import asdict
    from test_module_16_fixtures import image
    c=finished();w=work();base=image()
    manifest=make('ArtifactRef',key='sink-output',media_type='application/x-demiflow-sink-manifest-v4')
    c=replace(c,sinks={'sink':manifest})
    proof=tp.terminal_member_proof(w,c,terminal_binding=dict(allocation_id=c.allocation_id,
        boot_id=c.boot_id,assignment_epoch=c.assignment_epoch),kind='current',bounds=B)
    consumed=dict(schema=tp.CONSUMPTION_SCHEMA_V2,action_id=c.action_id,plan_id=c.plan_id,plan_revision=0,
        cut_id=base.cut.cut_id,domain_id=w.chunk.domain_id,sink_id='sink',terminal_id='take',
        action_kind='take',limit=1,accepted_rows=1,satisfied=True,ranges=[dict(work_id=w.work_id,
        split_ordinal=0,chunk_ordinal=0,last_in_split=False,start=0,end=1,total_rows=2,data_ref=asdict(manifest))])
    prefix=tp.qualify_terminal_prefix(consumed,prior_ack=None,confirmed_work={},
        member_proofs={w.work_id:proof},bounds=B)
    output=d.DrainedDomainOutput('demiflow.drained_domain_output.v2',base.cut.cut_id,w.chunk.domain_id,'sink',
        {w.source_split_ids[0]:w.chunk.start_cursor},{w.source_split_ids[0]:w.chunk.end_cursor},manifest,1,1,
        'terminal_satisfied',prefix)
    roots=d.canonical_recovery_roots((*base.material_roots,manifest,*tp.terminal_prefix_roots(prefix,bounds=B)),())[0]
    recovery=replace(base,material_roots=roots,drained_outputs=(output,))
    event=make('WorkerEvent',schema='demiflow.dataflow_event.v5',kind='work_finished',
        run_id=c.run_id,attempt=c.attempt,fence=c.fence,allocation_id=c.allocation_id,boot_id=c.boot_id,
        plan_revision=c.plan_revision,work_id=c.work_id,assignment_epoch=c.assignment_epoch,payload_ref=None,
        payload={'completion_wire':json.loads(wire.encode_wire(c,type_name='WorkCompletion',bounds=B))})
    for value,name in ((output,'DrainedDomainOutput'),(recovery,'RecoveryImage'),(event,'WorkerEvent')):
        raw=wire.encode_wire(value,type_name=name,bounds=B);frame=json.loads(raw)
        assert frame['schema']=='demiflow.runtime_wire.v14'
        assert wire.decode_wire(raw,type_name=name,bounds=B)==value
        frame['schema']='demiflow.runtime_wire.v13'
        with pytest.raises(d.DataflowError):wire.decode_wire_document(frame,type_name=name,bounds=B)
    assert {ref('lease')['key'],'sink-output','c'*64} <= {r.key for r in roots}


def test_r4_whole_v5_actual_member_limit_and_complete_set_port_identity():
    from demiflow.execution.contracts.local_boundary import COMPLETED_BOUNDARY_MEDIA
    target=completion(schema=d.WORK_COMPLETION_SCHEMA_V5,source_window_usage=(),work_satisfactions=(),
        boundary_ref=make('ArtifactRef',media_type=COMPLETED_BOUNDARY_MEDIA))
    original=d.thaw_json(downstream());original.pop('satisfaction_id');original.pop('proof_digest')
    original['work_id']=target.work_id
    entry=original['boundary_frontier']['inputs'][0]
    entry['input_id']=ws.checkpoint_input_id(target.work_id,entry['port'],entry['stream'])
    fact=ws.make_work_satisfaction(original,bounds=B)
    target=replace(target,completion_reason='terminal_satisfied',work_satisfactions=(fact,))
    fields={k:cb.CompletionMemberLimit(0,0,0) for k in cb.COMPLETION_FIELDS_V4}
    fields.update(boundary_ref=cb.CompletionMemberLimit(1,20000,32),
        work_satisfactions=cb.CompletionMemberLimit(1,100000,2000))
    proof=cb.validate_work_completion_limits(target,fields,bounds=B)
    raw=wire.encode_wire(target,type_name='WorkCompletion',bounds=B)
    assert wire.decode_wire(raw,type_name='WorkCompletion',bounds=B)==target
    assert len(raw)<=proof.encoded_bytes
    fields['work_satisfactions']=cb.CompletionMemberLimit(1,1,1)
    with pytest.raises(d.DataflowError):cb.validate_work_completion_limits(target,fields,bounds=B)
    expanded=d.thaw_json(fact);expanded.pop('proof_digest');expanded.pop('satisfaction_id')
    port=dict(occurrence_id='f'*64,input_port='more')
    expanded['affected_inputs'].append(port)
    edge=dict(kind='edge',edge_id='next',producer_partition='p0',target_partition=target.partition_id,route_epoch=1)
    expanded['boundary_frontier']['inputs'].append(dict(port=port,stream=edge,
        input_id=ws.checkpoint_input_id(target.work_id,port,edge),coverage=dict(kind='edge',through_route=0,blocks=[]),cursor=None,state_ids=[]))
    expanded['boundary_frontier']['inputs'].sort(key=lambda i:i['input_id'])
    wider=ws.make_work_satisfaction(expanded,bounds=B)
    assert wider['satisfaction_id']!=fact['satisfaction_id']
    with pytest.raises(d.DataflowError):ws.freeze_work_satisfactions(sorted([fact,wider],key=lambda f:f['satisfaction_id']),bounds=B)


def test_q3_snapshot_last_pin_has_real_finalization_boundary():
    import weakref,gc
    snapshot=bl.NativeHoldingSnapshot(1,(),512);released=[]
    final=weakref.finalize(snapshot,released.append,'released')
    held=snapshot;del snapshot;gc.collect()
    assert final.alive and not released
    del held;gc.collect()
    assert not final.alive and released==['released']


def test_q3_basis_allocation_uses_original_reduced_caller_window(monkeypatch):
    record=native_record();seen=[]
    original=bl.buffer_block_holding_facts
    def facts(block):
        seen.append(block)
        return original(block)
    monkeypatch.setattr(bl,'buffer_block_holding_facts',facts)
    with rc.codec_workspace_scope(lambda *args,native_basis:None):
        with pytest.raises(d.DataflowError,match='native basis metadata'):
            rc.admit_row_copies(record.inline,B,resident_bytes=1151)
    assert not seen


@pytest.mark.parametrize('kind', ['action_take', 'local_limit'])
def test_global_action_take_keeps_local_affected_input_ownership(kind):
    prior = downstream()
    raw = dict(schema=ws.SCHEMA_V2, action_id=prior['action_id'], plan_id=prior['plan_id'],
        plan_revision=prior['plan_revision'], work_id=prior['work_id'], assignment_epoch=3,
        kind=kind, occurrence_id='d'*64, limit=1, accepted_rows=1,
        satisfied_ports=[dict(occurrence_id='d'*64, input_port='in')],
        affected_inputs=d.thaw_json(prior['affected_inputs']),
        boundary_frontier=d.thaw_json(prior['boundary_frontier']))
    fact = ws.make_work_satisfaction(raw, bounds=B)
    assignment = make('WorkerAssignment', run_id='run', action_id='action-1', plan_id='a'*64,
        plan_revision=0, stages=(make('StageSpec', stage_id=work().stage_id,
            occurrences=(source()['source_id'],)),), bounds=B)
    if kind == 'local_limit':
        with pytest.raises(d.DataflowError, match='another logical occurrence'):
            ws.validate_work_satisfaction_owner(fact, assignment=assignment, work=work(),
                                                assignment_epoch=3, bounds=B)
    else:
        assert ws.validate_work_satisfaction_owner(fact, assignment=assignment, work=work(),
                                                    assignment_epoch=3, bounds=B) == fact
        changed = replace(assignment, stages=(replace(assignment.stages[0], occurrences=('d'*64,)),))
        with pytest.raises(d.DataflowError, match='another logical occurrence'):
            ws.validate_work_satisfaction_owner(fact, assignment=changed, work=work(),
                                                assignment_epoch=3, bounds=B)
