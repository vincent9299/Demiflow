"""Second ruling: actual native bytes, original carriers and cross-version authority."""
from dataclasses import replace,asdict
import hashlib,json
import pytest
import pyarrow as pa
from demiflow.execution.contracts import dataflow as d,dataflow_codec as wire
from demiflow.execution.contracts import work_satisfaction as ws,terminal_prefix as tp
from demiflow.execution.contracts import restore_index as ri
from demiflow.execution.contracts import native_ipc as ipc
from demiflow.execution.contracts.buffer_layout import native_buffer_holding_facts,NativeHoldingSnapshot
from demiflow.execution.contracts.source_native import SourceNativeIdentity,encode_source_rows,source_rows_metadata,SOURCE_ROWS_KEY
from demiflow.execution.contracts import kernel_spill as spill,whole_registration as whole
from test_runtime_v3_c import bounds,make
from test_module_16_fixtures import work,done,chunk,ref,source
from test_module_16_unified_decisions import physical_pair
B=bounds()


def native_cases():
    a=pa.DictionaryArray.from_arrays(pa.array([0,1,0]),pa.array(['alpha','beta']))
    return [
        pa.record_batch([pa.array([1,2,3])],names=['x']),
        pa.record_batch([a],names=['x']),
        pa.record_batch([a.slice(1,1)],names=['x']),
        pa.record_batch([pa.ListArray.from_arrays(pa.array([0,2,3]),a)],names=['x']),
        pa.record_batch([pa.StructArray.from_arrays([a],names=['x'])],names=['s']),
        pa.record_batch([a,a],names=['x','y']),
        pa.record_batch([a.slice(0,0)],names=['x']),
        pa.record_batch([pa.DictionaryArray.from_arrays(pa.array([0,1]),pa.ListArray.from_arrays(pa.array([0,2,3]),a))],names=['x']),
    ]


@pytest.mark.parametrize('batch',native_cases())
def test_full_dictionary_stream_bound_covers_real_writer_and_pins(batch):
    proof=ipc.native_ipc_storage_bound(batch,bounds=B)
    sink=pa.BufferOutputStream()
    with pa.ipc.new_stream(sink,batch.schema,options=ipc.native_ipc_write_options()) as writer:
        writer.write_batch(batch)
    raw=sink.getvalue()
    assert raw.size<=proof['storage_bytes']
    assert pa.ipc.open_stream(raw).read_next_batch().equals(batch)
    facts=native_buffer_holding_facts(batch,bounds=B)
    assert facts.block is batch and facts.body_charge==facts.backing_bytes
    assert proof['save_workspace_bytes']>=proof['sizing_workspace_bytes']+facts.backing_bytes+4*proof['storage_bytes']
    assert NativeHoldingSnapshot(1,(('first',facts),),non_native_retained_bytes=0).holdings[0][1].block is batch
    with pytest.raises(d.DataflowError):
        native_buffer_holding_facts(batch,bounds=replace(B,max_resident_bytes=facts.backing_bytes+2*facts.layout_bytes-1))


def test_original_parent_across_slices_and_unknown_owners_not_free():
    batch=native_cases()[1];a=batch.slice(0,1);b=batch.slice(2,1)
    left=native_buffer_holding_facts(a,bounds=B);right=native_buffer_holding_facts(b,bounds=B)
    assert left.parent_spans==right.parent_spans and left.body_charge==right.backing_bytes>0
    with pytest.raises(d.DataflowError):NativeHoldingSnapshot(1,(('bad',replace(left,body_charge=0)),),non_native_retained_bytes=0)
    with pytest.raises(d.DataflowError):native_buffer_holding_facts(object(),bounds=B)


def test_source_identity_leaf_preserves_record_fields_and_dictionary_body():
    batch=native_cases()[1]
    identities=tuple(SourceNativeIdentity(hashlib.sha256(str(i).encode()).hexdigest(),
        {'fragment':1,'row':i},i,None,()) for i in range(3))
    raw=encode_source_rows(identities,bounds=B)
    leaf=batch.replace_schema_metadata({SOURCE_ROWS_KEY:raw})
    assert source_rows_metadata(leaf,bounds=B)==identities
    assert native_buffer_holding_facts(batch,bounds=B).parent_spans==native_buffer_holding_facts(leaf,bounds=B).parent_spans
    assert ipc.native_ipc_storage_bound(leaf,bounds=B)['storage_bytes']>ipc.native_ipc_storage_bound(batch,bounds=B)['storage_bytes']
    with pytest.raises(d.DataflowError):
        source_rows_metadata(leaf.replace_schema_metadata({SOURCE_ROWS_KEY:raw,b'demiflow.result.positions.v1':b'{}'}),bounds=B)
    with pytest.raises(d.DataflowError):source_rows_metadata(leaf.slice(0,1),bounds=B)


def satisfaction(occurrence='d'*64):
    c=done(schema='demiflow.work_completion.v3',source_window_usage=())
    logical=dict(occurrence_id=occurrence,input_port='in')
    return ws.make_work_satisfaction(dict(schema=ws.SCHEMA_V2,action_id=c.action_id,plan_id=c.plan_id,
        plan_revision=c.plan_revision,work_id=c.work_id,assignment_epoch=c.assignment_epoch,kind='local_limit',
        occurrence_id=occurrence,limit=1,accepted_rows=1,satisfied_ports=[logical],affected_inputs=[],
        boundary_frontier={'inputs':[],'pending_inputs':[]}),bounds=B)


def test_multiple_limits_report_authorization_completion_and_conflict():
    a,b=satisfaction(),satisfaction('e'*64)
    facts=tuple(sorted((a,b),key=lambda f:f['satisfaction_id']))
    report=ws.make_work_satisfaction_report({k:v for k,v in d.thaw_json(a).items() if k not in ('proof_digest','affected_inputs','schema')}|
        {'schema':ws.REPORT_SCHEMA},bounds=B)
    assert 'affected_inputs' not in report
    c=done(schema='demiflow.work_completion.v4',source_window_usage=(),completion_reason='terminal_satisfied',work_satisfactions=facts)
    raw=wire.encode_wire(c,type_name='WorkCompletion',bounds=B)
    assert json.loads(raw)['schema']=='demiflow.runtime_wire.v12'
    assert wire.decode_wire(raw,type_name='WorkCompletion',bounds=B)==c
    changed=d.thaw_json(a);changed['limit']=changed['accepted_rows']=2;changed.pop('proof_digest')
    changed=ws.make_work_satisfaction(changed,bounds=B)
    assert changed['satisfaction_id']==a['satisfaction_id']
    with pytest.raises(d.DataflowError):ws.validate_work_satisfaction_replay(a,changed,bounds=B)
    with pytest.raises(d.DataflowError):replace(c,work_satisfactions=(a,a))
    with pytest.raises(d.DataflowError):replace(c,schema='demiflow.work_completion.v3')
    command=ws.work_satisfied_command(a,run_id=c.run_id,allocation_id=c.allocation_id,boot_id=c.boot_id,
        work=work(),assignment_epoch=c.assignment_epoch,bounds=B)
    assert tp.decode_terminal_satisfied_command(command,bounds=B)['schema']==ws.CONTROL_SCHEMA_V3


def test_frontier_event_preserves_real_source_progress_and_pending_roots():
    stream=source();port={'occurrence_id':stream['source_id'],'input_port':None};wid=work().work_id
    cursor=dict(split_id=stream['split_id'],offset={'index':4},next_sequence=4,end_of_input=False,lease_ref=ref('lease'),pending_refs=[])
    entry=dict(input_id=ws.checkpoint_input_id(wid,port,stream),port=port,stream=stream,
        coverage={'kind':'source','through':2,'complete':[]},cursor=cursor,state_ids=[])
    pending=dict(input_id=entry['input_id'],port=port,stream=stream,
        coverage={'kind':'source','through':0,'complete':[[2,4]]},
        materials=[dict(kind='source',data_ref=ref('pending'),frame_start=0,frame_end=2,sequence_start=2)])
    frontier=dict(inputs=[entry],pending_inputs=[pending])
    payload=ws.work_frontier_payload(request_id='a'*64,boundary_frontier=frontier,work_id=wid,bounds=B)
    assert {r.key for r in ws.boundary_frontier_roots(frontier,work_id=wid,bounds=B)}=={ref('lease')['key'],ref('pending')['key']}
    event=make('WorkerEvent',schema='demiflow.dataflow_event.v4',kind='work_frontier',
        work_id=wid,assignment_epoch=3,payload=d.thaw_json(payload),payload_ref=None)
    raw=wire.encode_wire(event,type_name='WorkerEvent',bounds=B)
    assert wire.decode_wire(raw,type_name='WorkerEvent',bounds=B)==event
    bad=d.thaw_json(payload);bad['boundary_frontier']['inputs'][0]['coverage']['through']=3
    with pytest.raises(d.DataflowError):ws.validate_work_frontier_payload(bad,work_id=wid,bounds=B)


def test_retired_prefix_members_keep_true_birth_and_v4_output_roots():
    from demiflow.execution.contracts.memory_retirement import MemoryRetirementFact,SCHEMA
    ranges=[];proofs={}
    for ordinal,count in ((0,2),(1,2),(2,1)):
        w=work(chunk(ordinal));out=d.ArtifactRef(str(ordinal+1)*64,30,'run',str(ordinal+1)*64,'application/x-demiflow-sink-manifest-v4')
        c=done(w.chunk,schema='demiflow.work_completion.v3',source_window_usage=(),sinks={'sink':out})
        binding=dict(allocation_id=c.allocation_id,boot_id=c.boot_id,assignment_epoch=c.assignment_epoch)
        proofs[w.work_id]=tp.terminal_member_proof(w,c,terminal_binding=binding,kind='retired' if ordinal<2 else 'current',bounds=B)
        ranges.append(dict(work_id=w.work_id,split_ordinal=0,chunk_ordinal=ordinal,last_in_split=False,start=0,end=count,total_rows=2,data_ref=asdict(out)))
    consumption=dict(schema=tp.CONSUMPTION_SCHEMA_V2,action_id='action-1',plan_id='a'*64,plan_revision=0,
        cut_id='b'*64,domain_id='a'*64,sink_id='sink',terminal_id='terminal',action_kind='take',limit=5,accepted_rows=5,satisfied=True,ranges=ranges)
    small=replace(B,max_resident_bytes=1<<20)
    prefix=tp.qualify_terminal_prefix(consumption,prior_ack=None,confirmed_work={},member_proofs=proofs,bounds=small)
    assert prefix['schema']==tp.PREFIX_SCHEMA_V2
    assert len(tp.terminal_prefix_consumed_work_ids(prefix))==2
    with pytest.raises(d.DataflowError):tp.freeze_terminal_prefix(prefix,bounds=replace(small,max_resident_bytes=1024))
    assert tp.terminal_prefix_roots(prefix,bounds=small)==tp.terminal_prefix_roots(prefix)
    assert {r.key for r in tp.terminal_prefix_roots(prefix)}>={str(i)*64 for i in (1,2,3)}
    bad=d.thaw_json(prefix);bad['member_proofs'][ranges[0]['work_id']]['terminal_binding']['boot_id']='wrong'
    with pytest.raises(d.DataflowError):tp.freeze_terminal_prefix(bad,bounds=B)
    with pytest.raises(d.DataflowError):tp.qualify_terminal_prefix(consumption,prior_ack=None,confirmed_work={},bounds=B)


def test_restore_v2_origin_phase_roots_and_historical_bytes():
    w=make('PartitionWork');current=make('ArtifactRef',media_type='application/x-demiflow-recovery-image-v3')
    old=replace(current,digest='f'*64,key='f'*64)
    restore=make('ArtifactRef',key='restore')
    original=dict(participant_id=wire.compute_participant_id(w.stage_id,w.partition_id),work_id=w.work_id,
        stage_id=w.stage_id,partition_id=w.partition_id,work_digest=wire.wire_digest(w,'PartitionWork',B),restore_ref=asdict(restore))
    oldindex=dict(schema=ri.LEGACY_SCHEMA,run_id='run',action_id='action',plan_id='a'*64,plan_revision=1,
        commit_id='b'*64,image_ref=asdict(current),members=[original])
    oldraw=ri.encode_restore_index(oldindex,bounds=B)
    value=dict(oldindex,schema=ri.SCHEMA_V2,members=[dict(original,phase='parked',origin_commit_id='c'*64,origin_image_ref=asdict(old),prior_assignment_epoch=3)])
    raw=ri.encode_restore_index(value,bounds=B)
    indexref=d.ArtifactRef(hashlib.sha256(raw).hexdigest(),len(raw),'run','index',ri.MEDIA_V2)
    binding=ri.restore_index_binding(value,index_ref=indexref,bounds=B)
    assert ri.decode_restore_index(raw,binding=binding,bounds=B)['members'][0]['phase']=='parked'
    assert set(ri.restore_index_roots(value,bounds=B))=={current,old,restore}
    assert ri.encode_restore_index(oldindex,bounds=B)==oldraw
    with pytest.raises(d.DataflowError):ri.freeze_restore_index(dict(value,members=[dict(value['members'][0],phase='finished')]),bounds=B)


def test_physical_control_layout_new_wire_and_legacy_digest():
    physical,assignment,grant=physical_pair()
    old=wire.compute_physical_digest(physical)
    layout=dict(schema='demiflow.control_budget_layout.v2',capacity_bytes=1000,raw_window_bytes=0,
        operation_bytes=0,completion_peak_bytes=400,control_retained_bytes=300,completion_bytes=400,
        failure_bytes=100,ingress_bytes=100,optional_bytes=0)
    current=replace(physical,schema='demiflow.physical_dataflow.v9',control_layout=layout)
    raw=wire.encode_wire(current,type_name='PhysicalDataflow',bounds=B)
    assert wire.decode_wire(raw,type_name='PhysicalDataflow',bounds=B)==current
    assert wire.compute_physical_digest(current)!=old
    assert wire.compute_physical_digest(replace(physical,control_layout=None))==old
    with pytest.raises(d.DataflowError):replace(current,control_layout=dict(layout,completion_bytes=399))


def test_kernel_scope_cannot_enlarge_or_change_work():
    _,a,_=physical_pair();w=make('PartitionWork')
    value=dict(schema=spill.SCHEMA,run_id=a.run_id,action_id=a.action_id,plan_id=a.plan_id,
        plan_revision=a.plan_revision,allocation_id=a.lease.allocation_id,boot_id=a.lease.boot_id,
        work_id=w.work_id,assignment_epoch=1,stage_id=w.stage_id,occurrence_id='a'*64,kernel_spill_bytes=1234)
    scope=spill.make_kernel_spill_scope(value,bounds=B)
    assert spill.validate_kernel_spill_scope(scope,assignment=a,work=w,assignment_epoch=1,occurrence_id='a'*64,kernel_spill_bytes=1234,bounds=B)==scope
    with pytest.raises(d.DataflowError):spill.freeze_kernel_spill_scope(dict(scope,kernel_spill_bytes=1235),bounds=B)
    assert spill.decode_kernel_spill_scope(spill.encode_kernel_spill_scope(scope,bounds=B),bounds=B)==scope


def test_whole_registration_pending_order_and_real_started_identity():
    _,a,_=physical_pair();w=make('PartitionWork')
    edge=make('ExchangeSpec',consumer_partitions=(w.partition_id,))
    r=make('ArtifactRef');w=replace(w,input_refs=(r,));a=replace(a,inputs=(edge,))
    values=dict(schema=whole.SCHEMA,run_id=a.run_id,action_id=a.action_id,plan_id=a.plan_id,
        plan_revision=a.plan_revision,allocation_id=a.lease.allocation_id,boot_id=a.lease.boot_id,
        work_id=w.work_id,assignment_epoch=1,entries=[dict(edge_id=edge.edge_id,
            channel_id=edge.channel_id,delivery_id='d'*64,input_ref=asdict(r))])
    registration=whole.make_whole_input_registration(values,bounds=B)
    assert whole.validate_whole_input_registration(registration,assignment=a,work=w,assignment_epoch=1,bounds=B)==registration
    event=make('WorkerEvent',schema='demiflow.dataflow_event.v4',kind='work_started',
        run_id=a.run_id,allocation_id=a.lease.allocation_id,boot_id=a.lease.boot_id,
        plan_revision=a.plan_revision,work_id=w.work_id,assignment_epoch=1,payload={},payload_ref=None)
    assert whole.validate_whole_inputs_started(registration,started_event=event,bounds=B)==registration
    with pytest.raises(d.DataflowError):whole.validate_whole_inputs_started(registration,started_event=replace(event,assignment_epoch=2),bounds=B)
    assert whole.decode_whole_input_registration(whole.encode_whole_input_registration(registration,bounds=B),bounds=B)==registration


def test_retirement_v2_keeps_different_source_and_terminal_births():
    from demiflow.execution.contracts.memory_retirement import MemoryRetirementFact,SCHEMA
    from test_module_16_unified_decisions import retirement
    old=retirement();w=work(old.chunk)
    c=done(w.chunk,schema='demiflow.work_completion.v3',source_window_usage=(),
        allocation_id='terminal-allocation',boot_id='terminal-boot',assignment_epoch=7)
    fact=replace(old,schema=SCHEMA,action_id=c.action_id,terminal_work_id=w.work_id,
        output_custody={**old.output_custody,'work_id':w.work_id},terminal_work=w,terminal_completion=c,
        terminal_binding=dict(allocation_id=c.allocation_id,boot_id=c.boot_id,assignment_epoch=c.assignment_epoch))
    assert fact.allocation_id!=fact.terminal_binding['allocation_id']
    assert fact.terminal_work is w and fact.terminal_completion is c
    with pytest.raises(d.DataflowError):replace(fact,terminal_completion=replace(c,boot_id='forged'))


def test_real_v4_v6_restore_root_fields_including_source_frontier():
    from demiflow.execution.contracts.chunk_restore import cut_contribution_roots,chunk_work_restore_roots,SCHEMA
    from test_module_16_fixtures import image
    value=image().contributions[0]
    frame=json.loads(wire.encode_wire(value,type_name='CutContribution',bounds=B))
    roots=cut_contribution_roots(frame,bounds=B)
    assert value.local_boundary_ref in roots and value.chunk.input_ref in roots
    body={'schema':SCHEMA,'contribution':frame,'source_frontier':None}
    assert chunk_work_restore_roots(body,bounds=B)==roots
    bad=dict(body,untyped={'ref':asdict(make('ArtifactRef'))})
    with pytest.raises(d.DataflowError):chunk_work_restore_roots(bad,bounds=B)


def test_network_binding_and_unknown_birth_ack_shape():
    from demiflow.execution.contracts.browser_network import freeze_network_binding,browser_network_policy_digest
    from demiflow.resources import contracts as resource
    from test_module_16_contract_delivery_20261204 import birth_fixture
    child=birth_fixture()
    value=dict(schema='demiflow.browser_network_binding.v1',child_intent=dict(
        schema='demiflow.child_process_control.v1',operation_id='d'*64,intent_id=child.intent_id,occurrence_id='a'*64),
        allocation_id=child.allocation_id,boot_id=child.boot_id,policy='deny_external_v1',
        policy_digest=browser_network_policy_digest(bounds=B),isolation_id='netns-1',observation_revision=1)
    assert freeze_network_binding(value,bounds=B)['child_intent']['intent_id']==child.intent_id
    with pytest.raises(d.DataflowError):freeze_network_binding(dict(value,policy_digest='0'*64),bounds=B)
    proof=dict(schema='demiflow.child_process_exit.v1',intent_id=child.intent_id,kind='tree_exited',
        evidence_ref='original-exit-proof',observed_at_ms=1,birth_digest='a'*64,
        guardian_gone=True,command_gone=True,descendants_empty=True)
    member=dict(intent_id=child.intent_id,owner={k:getattr(child,k) for k in
        ('run_id','attempt','fence','scope_id','allocation_id','boot_id')},occurrence_id='a'*64,birth=None,exit_proof=proof)
    assert resource.validate_child_inventory_member(member,allocation_id=child.allocation_id)['birth'] is None
    with pytest.raises(resource.ResourceError):
        resource.validate_child_inventory_member(dict(member,exit_proof=dict(proof,descendants_empty=False)),allocation_id=child.allocation_id)


def test_new_completion_format_bounds_cover_collection_and_unknown_is_not_zero():
    from demiflow.execution.contracts import completion_bounds as cb,chunk_bounds
    from demiflow.execution.contracts.local_boundary import COMPLETED_BOUNDARY_MEDIA
    from test_module_16_fixtures import completion,policy
    c=completion(schema='demiflow.work_completion.v4',source_window_usage=(),work_satisfactions=(),
        boundary_ref=make('ArtifactRef',media_type=COMPLETED_BOUNDARY_MEDIA))
    values={name:cb.CompletionMemberLimit(0,0,0) for name in cb.COMPLETION_FIELDS_V4}
    values['boundary_ref']=cb.CompletionMemberLimit(1,16384,32)
    proof=cb.validate_work_completion_limits(c,values,bounds=B)
    assert len(wire.encode_wire(c,type_name='WorkCompletion',bounds=B))<=proof.encoded_bytes
    assert cb.work_completion_format_bound({k:v for k,v in values.items() if k!='work_satisfactions'},schema=c.schema) is None
    args=dict(source_cursor_bytes=4096,transfer_bytes=4096,input_refs=1,channels=1,buffers=0,effects=0,sinks=1,bounds=B)
    assert chunk_bounds.chunk_metadata_bounds(policy(),completion_schema=c.schema,**args) is None
    assert chunk_bounds.chunk_metadata_bounds(policy(),completion_schema=c.schema,work_satisfactions_bytes=2,**args) is not None


def test_new_restore_assignment_preserves_index_roots_and_original_k3_purpose():
    from demiflow.execution.contracts.worker import worker_restore_payload,validate_payload
    _,a,_=physical_pair()
    image=make('ArtifactRef',media_type='application/x-demiflow-recovery-image-v3')
    value=dict(schema=ri.SCHEMA_V2,run_id=a.run_id,action_id=a.action_id,plan_id=a.plan_id,
        plan_revision=a.plan_revision,commit_id='b'*64,image_ref=asdict(image),members=[])
    raw=ri.encode_restore_index(value,bounds=B)
    r=d.ArtifactRef(hashlib.sha256(raw).hexdigest(),len(raw),'run','index',ri.MEDIA_V2)
    binding=ri.restore_index_binding(value,index_ref=r,bounds=B)
    a=replace(a,restore_refs=(),restore_index=binding)
    frame=json.loads(wire.encode_wire(a,type_name='WorkerAssignment',bounds=B))
    assert frame['schema']=='demiflow.runtime_wire.v12'
    assert {r,image}<=set(wire.wire_artifact_roots(frame,type_name='WorkerAssignment',bounds=B))
    payload=worker_restore_payload(a)
    assert validate_payload('Restore',payload)==payload


def test_host_network_capability_roundtrip_is_versioned_and_closed():
    original=make('HostDescriptor');raw=wire.encode_wire(original,type_name='HostDescriptor',bounds=B)
    assert 'browser_network' not in json.loads(raw)['payload']
    value=replace(original,browser_network='isolated_http_v1')
    current=wire.encode_wire(value,type_name='HostDescriptor',bounds=B)
    assert json.loads(current)['schema']=='demiflow.runtime_wire.v12'
    assert wire.decode_wire(current,type_name='HostDescriptor',bounds=B)==value
    with pytest.raises(d.DataflowError):replace(original,browser_network='flags_only')


def test_kernel_scope_travels_original_artifact_rpc_and_preserves_old_bytes():
    _,a,_=physical_pair();w=make('PartitionWork')
    scope=spill.make_kernel_spill_scope(dict(schema=spill.SCHEMA,run_id=a.run_id,
        action_id=a.action_id,plan_id=a.plan_id,plan_revision=a.plan_revision,
        allocation_id=a.lease.allocation_id,boot_id=a.lease.boot_id,work_id=w.work_id,
        assignment_epoch=1,stage_id=w.stage_id,occurrence_id='a'*64,kernel_spill_bytes=1234),bounds=B)
    old=d.ArtifactCommand('b'*64,'begin_staging',None,'store',32)
    old_raw=wire.encode_wire(old,type_name='ArtifactCommand',bounds=B)
    assert 'kernel_scope' not in json.loads(old_raw)['payload']
    command=replace(old,kernel_scope=scope)
    frame=json.loads(wire.encode_wire(command,type_name='ArtifactCommand',bounds=B))
    assert frame['schema']=='demiflow.runtime_wire.v12'
    assert wire.decode_artifact_command(frame['payload'],work_wire=True)==command
    assert wire.decode_wire_document(frame,type_name='ArtifactCommand',bounds=B)==command
    event=make('WorkerEvent',schema='demiflow.dataflow_event.v4',kind='artifact',
        work_id=w.work_id,assignment_epoch=1,payload=frame['payload'],payload_ref=None)
    raw=wire.encode_wire(event,type_name='WorkerEvent',bounds=B)
    assert json.loads(raw)['schema']=='demiflow.runtime_wire.v12'
    assert wire.decode_wire(raw,type_name='WorkerEvent',bounds=B)==event
    with pytest.raises(d.DataflowError):replace(command,kind='inspect')
    assert wire.encode_wire(replace(command,kernel_scope=None),type_name='ArtifactCommand',bounds=B)==old_raw


def test_gap_query_cannot_hide_uncovered_ranges_or_change_delivery_identity():
    from demiflow.execution.contracts.checkpoint_gap_control import freeze_gap_coverage
    empty=dict(kind='edge',through_route=0,blocks=[])
    block=dict(delivery_id='a'*64,block_id='b'*64,first_route_sequence=0,last_route_sequence=2,
        row_count=3,rows=[[0,3]])
    required=dict(empty,blocks=[block]);available=dict(empty,blocks=[dict(block,rows=[[0,1]])])
    value=dict(capture_id='c'*64,stream=dict(kind='edge',edge_id='d'*64,producer_partition='p',
        target_partition='c',route_epoch=1),required=required,available=available,registered=available,
        uncovered=dict(empty,blocks=[dict(block,rows=[[1,3]])]),
        deliveries=[dict(delivery_id='a'*64,coverage=available)])
    assert freeze_gap_coverage(value,bounds=B)['uncovered']['blocks'][0]['rows']==((1,3),)
    with pytest.raises(d.DataflowError):freeze_gap_coverage(dict(value,uncovered=empty),bounds=B)
    with pytest.raises(d.DataflowError):freeze_gap_coverage(dict(value,registered=required),bounds=B)
    with pytest.raises(d.DataflowError):freeze_gap_coverage(dict(value,deliveries=[dict(delivery_id='e'*64,coverage=available)]),bounds=B)


def test_parked_ref_can_group_deliveries_but_not_reorder_or_rebind_them():
    _,a,_=physical_pair();w=make('PartitionWork');r=make('ArtifactRef')
    edge=make('ExchangeSpec',consumer_partitions=(w.partition_id,));a=replace(a,inputs=(edge,))
    w=replace(w,input_refs=(r,))
    entry=dict(edge_id=edge.edge_id,channel_id=edge.channel_id,delivery_id='d'*64,input_ref=asdict(r))
    values=dict(schema=whole.SCHEMA,run_id=a.run_id,action_id=a.action_id,plan_id=a.plan_id,
        plan_revision=a.plan_revision,allocation_id=a.lease.allocation_id,boot_id=a.lease.boot_id,
        work_id=w.work_id,assignment_epoch=1,entries=[entry,dict(entry,delivery_id='e'*64)])
    reg=whole.make_whole_input_registration(values,bounds=B)
    assert len(whole.validate_whole_input_registration(reg,assignment=a,work=w,assignment_epoch=1,bounds=B)['entries'])==2
    with pytest.raises(d.DataflowError):whole.make_whole_input_registration(dict(values,entries=[entry,entry]),bounds=B)
    with pytest.raises(d.DataflowError):whole.make_whole_input_registration(dict(values,
        entries=[entry,dict(entry,delivery_id='e'*64,channel_id='foreign')]),bounds=B)


def test_original_recovery_member_preserves_epoch_and_phase_without_new_authority():
    from test_module_16_fixtures import image
    value=image();c=value.contributions[0];w=value.cut.work_specs[c.work_id]
    item=dict(work=w,participant_id=c.participant_id,phase='parked',origin_commit_id=value.commit_id,
        origin_image_ref=make('ArtifactRef',media_type='application/x-demiflow-recovery-image-v3'),
        assignment_epoch=c.assignment_epoch,contribution=c)
    frozen=ri.freeze_recovery_members((item,),bounds=B)
    assert frozen[0]['work'] is w and frozen[0]['contribution'] is c
    assert ri.freeze_recovery_members((dict(item,phase='resume'),),bounds=B)[0]['phase']=='resume'
    with pytest.raises(d.DataflowError):ri.freeze_recovery_members((dict(item,assignment_epoch=c.assignment_epoch+1),),bounds=B)
    with pytest.raises(d.DataflowError):ri.freeze_recovery_members((item,item),bounds=B)


def test_source_restore_frontier_keeps_all_typed_roots_and_original_cursor():
    from test_module_16_fixtures import image,frontier
    from demiflow.execution.contracts.chunk_restore import chunk_work_restore_roots,SCHEMA
    original=image().contributions[0]
    cursor=replace(original.sources[0],lease_ref=make('ArtifactRef',key='source-lease'),
        pending_refs=(make('ArtifactRef',key='source-pending'),))
    contribution=replace(original,chunk=None,sources=(cursor,))
    source_frontier=frontier(source_cursors=(cursor,))
    def body(f):
        return dict(schema=SCHEMA,contribution=json.loads(wire.encode_wire(contribution,type_name='CutContribution',bounds=B)),
            source_frontier=json.loads(wire.encode_wire(f,type_name='ChunkFrontier',bounds=B)))
    roots=set(chunk_work_restore_roots(body(source_frontier),bounds=B))
    assert {cursor.lease_ref,*cursor.pending_refs,contribution.local_boundary_ref}<=roots
    with pytest.raises(d.DataflowError):
        chunk_work_restore_roots(body(replace(source_frontier,source_cursors=(replace(cursor,next_sequence=1),))),bounds=B)
