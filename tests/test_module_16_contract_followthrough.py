"""Latest owner seams: whole wire, sealed identity, mixed cut and finite refs."""
from dataclasses import asdict, replace
import json
from typing import get_type_hints

import pytest

from demiflow.execution.contracts import dataflow as d, dataflow_codec as wire
from demiflow.execution.contracts import chunk_bounds as sizes
from demiflow.execution.contracts import dataflow_kinds as kinds
from demiflow.execution.contracts.record_codec import metadata_structure_bound, SEAL_MEDIA_TYPE, STATE_MEDIA_TYPE
from test_runtime_v3_c import bounds, make
from test_module_16_fixtures import chunk, policy, frontier


def test_whole_edge_omitted_domain_roundtrips_both_plan_and_assignment():
    edge = make('ExchangeSpec',chunk_domain_id=None)
    for value in (make('PhysicalDataflow',exchanges=(edge,)),make('WorkerAssignment',inputs=(edge,))):
        name = type(value).__name__
        raw = wire.encode_wire(value,type_name=name,bounds=bounds())
        assert 'chunk_domain_id' not in json.loads(raw)['payload']['exchanges' if name=='PhysicalDataflow' else 'inputs'][0]
        assert wire.decode_wire(raw,type_name=name,bounds=bounds()) == value
        # Missing required fields are not given the optional None default.
        doc = json.loads(raw)
        del doc['payload']['exchanges' if name=='PhysicalDataflow' else 'inputs'][0]['producer_partitions']
        with pytest.raises(d.DataflowError):wire.decode_wire_document(doc,type_name=name,bounds=bounds())


def test_host_identity_annotation_preserves_original_physical_and_optional_work():
    assert get_type_hints(d.HostEndpoint.logical_worker_identity.fget)['return'] == tuple[tuple[str,str],tuple[str,int]|None]
    from demiflow.execution.hosts.endpoints import _EndpointBase
    endpoint = _EndpointBase.__new__(_EndpointBase)
    endpoint._allocation_id,endpoint._boot_id = 'allocation','boot'
    endpoint._work_binding = None
    assert endpoint.logical_worker_identity == (('allocation','boot'),None)
    endpoint._work_binding = ('a'*64,2)
    assert endpoint.logical_worker_identity == (('allocation','boot'),('a'*64,2))


def test_native_sealed_version_changes_original_digest_and_gates_imageless_history():
    old = make('PhysicalDataflow')
    original = wire.encode_wire(old,type_name='PhysicalDataflow',bounds=bounds())
    digest = wire.compute_physical_digest(old)
    assert 'native_call_schema' not in json.loads(original)['payload']
    # No kernel image is needed to reject this missing sealed fact.
    with pytest.raises(d.DataflowError,match='INCOMPATIBLE_HISTORY'):
        kinds.require_native_work_identity(old)
    current = replace(old,native_call_schema=kinds.NATIVE_WORK_SCOPE_SCHEMA)
    assert wire.compute_physical_digest(current) != digest
    assignment = make('WorkerAssignment',plan_id=current.plan_id,plan_revision=current.plan_revision,
        native_call_schema=current.native_call_schema)
    assert kinds.require_native_work_identity(current,assignment=assignment) == kinds.NATIVE_WORK_SCOPE_SCHEMA
    for value in (current,assignment):
        name=type(value).__name__
        assert wire.decode_wire(wire.encode_wire(value,type_name=name,bounds=bounds()),type_name=name,bounds=bounds())==value
    for bad in (replace(assignment,native_call_schema=None),replace(assignment,plan_revision=assignment.plan_revision+1)):
        with pytest.raises(d.DataflowError):kinds.require_native_work_identity(current,assignment=bad)
    assert wire.encode_wire(replace(current,native_call_schema=None),type_name='PhysicalDataflow',bounds=bounds()) == original
    assert wire.compute_physical_digest(replace(current,native_call_schema=None)) == digest
    with pytest.raises(d.DataflowError):replace(current,native_call_schema='unproven')
    doc=json.loads(wire.encode_wire(current,type_name='PhysicalDataflow',bounds=bounds()))
    doc['payload']['native_call_schema']='unproven'
    with pytest.raises(d.DataflowError):wire.decode_wire_document(doc,type_name='PhysicalDataflow',bounds=bounds())


def test_finite_projection_preserves_sealed_input_order_and_other_original_carriers():
    from demiflow.execution.contracts.whole_finite_input import WholeFiniteSeal,validate_whole_finite_inputs
    work=make('PartitionWork')
    first=make('ExchangeSpec',edge_id='f'*64,channel_id='first',mode='finite_sealed',scope_id='first',
        consumer_partitions=(work.partition_id,),producer_partitions=('p',))
    second=replace(first,edge_id='a'*64,channel_id='second',scope_id='second')
    member=make('ProducerCompletion',partition_id='p',generation=first.route_epoch,status='succeeded')
    first_ref=make('ArtifactRef',digest='1'*64,key='1'*64,media_type=SEAL_MEDIA_TYPE)
    second_ref=replace(first_ref,digest='2'*64,key='2'*64)
    parked=replace(first_ref,digest='3'*64,key='3'*64,media_type=STATE_MEDIA_TYPE)
    seals={first.edge_id:WholeFiniteSeal(first_ref,'first',(member,)),second.edge_id:WholeFiniteSeal(second_ref,'second',(member,))}
    work=replace(work,input_refs=(first_ref,parked,second_ref))
    assert validate_whole_finite_inputs(work,inputs=(first,second),seals=seals,bounds=bounds())==work.input_refs
    for refs in ((second_ref,parked,first_ref),(first_ref,first_ref,second_ref),(first_ref,parked)):
        with pytest.raises(d.DataflowError):validate_whole_finite_inputs(replace(work,input_refs=refs),inputs=(first,second),seals=seals,bounds=bounds())
    same=dict(seals);same[second.edge_id]=WholeFiniteSeal(first_ref,'second',(member,))
    with pytest.raises(d.DataflowError):validate_whole_finite_inputs(work,inputs=(first,second),seals=same,bounds=bounds())


def components():
    b=bounds(max_control_bytes=32<<20,max_state_bytes=64<<20,max_resident_bytes=1<<30)
    results={}
    for domain,window in (('a'*64,2),('b'*64,3)):
        p=policy(domain_id=domain,max_pending_chunks=window)
        metadata=sizes.chunk_metadata_bounds(p,source_cursor_bytes=2048,transfer_bytes=4096,
            source_cursor_memory=16384,transfer_memory=32768,input_refs=1,channels=1,buffers=0,effects=0,sinks=1,bounds=b)
        results[domain]=sizes.chunk_capture_metadata_component(metadata,work_units=2,source_units=1,window=window,input_refs=1,bounds=b)
    return b,results


def test_mixed_cut_composes_each_domain_window_and_one_global_shell():
    from demiflow.execution.contracts.chunk_checkpoint import CUT_SCHEMA,participant
    b,domains=components()
    whole={'outside':dict(count=1,partition_work_bytes=4096,partition_work_memory=65536,
        work_completion_bytes=8192,work_completion_memory=131072,local_bytes=2048,local_memory=32768)}
    result=sizes.compose_capture_metadata_bounds(domains,whole_units=whole,bounds=b)
    works=[];frontiers={}
    for i,(domain,window) in enumerate((('a'*64,2),('b'*64,3))):
        source_id=str(i+1)*64
        source=make('PartitionWork',work_id=wire.compute_whole_work_id('action',0,'source'+str(i),'source'+str(i)),
            stage_id='source'+str(i),partition_id='source'+str(i),source_split_ids=(source_id,))
        works.append(source)
        for ordinal in range(window):
            c=chunk(ordinal,domain_id=domain)
            c=replace(c,start_cursor=replace(c.start_cursor,split_id=source_id),end_cursor=replace(c.end_cursor,split_id=source_id))
            work_id=wire.compute_chunk_work_id('action',0,'stage'+str(i),'partition'+str(i),domain,0,ordinal)
            works.append(d.PartitionWork('demiflow.partition_work.v1',work_id,'stage'+str(i),'partition'+str(i),(source_id,),(c.input_ref,),c))
        frontiers[domain]=frontier(domain_id=domain,next_chunk_ordinal=window,source_cursors=(c.end_cursor,))
    works.append(make('PartitionWork',work_id=wire.compute_whole_work_id('action',0,'outside','outside'),stage_id='outside',partition_id='outside'))
    cut=d.CutRequest('c'*64,1,0,0,tuple(participant(w) for w in works),False,schema=CUT_SCHEMA,
        work_specs={w.work_id:w for w in works},work_assignments={w.work_id:('allocation','boot',i+1) for i,w in enumerate(works)},
        chunk_frontiers=frontiers,handoff_completions={})
    raw=wire.encode_wire(cut,type_name='CutRequest',bounds=b)
    assert len(raw)<=result['global_cut_bytes']
    assert metadata_structure_bound(json.loads(raw))<=result['global_cut_memory']
    assert wire.decode_wire(raw,type_name='CutRequest',bounds=b)==cut
    assert result['all_local_bytes']==sum(v['all_local_bytes'] for v in domains.values())+2048
    expected=result['global_cut_memory']+sum(v['coordinator_local_memory'] for v in domains.values())+32768+131072
    assert result['coordinator_memory']==expected
    for key,value in domains.items():
        assert result['domains'][key]['unit_capture_memory']==result['global_cut_memory']+value['unit_local_memory']
    left=sizes.compose_capture_metadata_bounds({'a'*64:domains['a'*64]},bounds=b)
    right=sizes.compose_capture_metadata_bounds({'b'*64:domains['b'*64]},bounds=b)
    joint=sizes.compose_capture_metadata_bounds(domains,bounds=b)
    assert joint['global_cut_bytes']<left['global_cut_bytes']+right['global_cut_bytes']
    assert sizes.compose_capture_metadata_bounds(domains,whole_units={'outside':None},bounds=b) is None
    assert sizes.compose_capture_metadata_bounds(domains,bounds=replace(b,max_pending_events=1)) is None
    assert sizes.compose_capture_metadata_bounds(domains,bounds=replace(b,max_control_bytes=joint['global_cut_bytes']-1)) is None
    with pytest.raises(d.DataflowError):sizes.compose_capture_metadata_bounds(domains,whole_units={'outside':dict(whole['outside'],count=True)},bounds=b)


def test_restore_index_roots_preserve_only_valid_original_image_and_work_refs():
    from demiflow.execution.contracts import restore_index as index
    work=make('PartitionWork')
    image_ref=make('ArtifactRef',media_type='application/x-demiflow-recovery-image-v3')
    restore_ref=make('ArtifactRef',digest='e'*64,key='work-restore')
    member=dict(participant_id=wire.compute_participant_id(work.stage_id,work.partition_id),
        work_id=work.work_id,stage_id=work.stage_id,partition_id=work.partition_id,
        work_digest=wire.wire_digest(work,'PartitionWork',bounds()),restore_ref=asdict(restore_ref))
    value=dict(schema=index.LEGACY_SCHEMA,run_id='run',action_id='action',plan_id='a'*64,
        plan_revision=1,commit_id='b'*64,image_ref=asdict(image_ref),members=[member])
    assert set(index.restore_index_roots(value,bounds=bounds()))=={image_ref,restore_ref}
    assert index.restore_index_roots(dict(value,members=[]),bounds=bounds())==(image_ref,)
    with pytest.raises(d.DataflowError):index.restore_index_roots(dict(value,metrics={'ref':asdict(restore_ref)}),bounds=bounds())
    with pytest.raises(d.DataflowError):index.restore_index_roots(dict(value,members=[dict(member,restore_ref=dict(member['restore_ref'],digest='bad'))]),bounds=bounds())
    with pytest.raises(d.DataflowError):index.restore_index_roots(value,bounds=bounds(max_control_bytes=100))


def test_chunk_completion_bound_includes_original_boundary_and_terminal_digest():
    from test_module_16_fixtures import completion, done
    from demiflow.execution.contracts.local_boundary import COMPLETED_BOUNDARY_MEDIA
    b=bounds()
    metadata=sizes.chunk_metadata_bounds(policy(),source_cursor_bytes=4096,transfer_bytes=8192,
        input_refs=1,channels=1,buffers=0,effects=0,sinks=1,bounds=b)
    ref=make('ArtifactRef',key='\x01'*1024,media_type=COMPLETED_BOUNDARY_MEDIA,size_bytes=(1<<63)-1)
    value=completion(schema='demiflow.work_completion.v3',boundary_ref=ref,terminal_stop_digest='f'*64,
        source_window_usage=(),completion_reason='terminal_satisfied')
    chunk_value=done(schema='demiflow.work_completion.v3',terminal_stop_digest='f'*64,
        source_window_usage=(),completion_reason='terminal_satisfied')
    for value in (value,chunk_value):
        raw=wire.encode_wire(value,type_name='WorkCompletion',bounds=b)
        assert len(raw)<=metadata['work_completion']
        assert metadata_structure_bound(json.loads(raw))<=metadata['work_completion_memory']
    small=replace(b,max_control_bytes=32)
    assert sizes.chunk_capture_metadata_component(metadata,work_units=2,source_units=1,window=2,input_refs=1,bounds=small) is None
    single=sizes.chunk_capture_metadata_bounds(metadata,work_units=2,source_units=1,window=2,input_refs=1,bounds=b)
    component=sizes.chunk_capture_metadata_component(metadata,work_units=2,source_units=1,window=2,input_refs=1,bounds=b)
    global_=sizes.compose_capture_metadata_bounds({'a'*64:component},bounds=b)
    assert single=={**{k:global_[k] for k in ('global_cut_bytes','global_cut_memory','all_local_bytes','coordinator_memory')},**global_['domains']['a'*64]}
