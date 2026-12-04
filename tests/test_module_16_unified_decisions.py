"""Unified ruling: original carriers, actual-resource binding and cold proofs."""
from dataclasses import replace, asdict
import hashlib
import json
from types import MappingProxyType
import pytest

from demiflow.execution.contracts import dataflow as d, dataflow_codec as wire
from demiflow.execution.contracts import physical_composition as pc, work_satisfaction as ws
from demiflow.execution.contracts import worker, terminal_prefix
from demiflow.execution.contracts import completion_bounds as cb
from demiflow.execution.contracts.memory_retirement import MemoryRetirementFact, freeze_memory_retirements
from demiflow.resources import contracts as resource
from test_runtime_v3_c import make, bounds
from test_module_16_fixtures import completion, chunk

B = bounds()
SHA = 'a'*64


def composition(stages=('stage',), groups=None, **changes):
    value = dict(schema=pc.COMPOSITION_SCHEMA,
        required_profile={'requests':dict(cpu_millis=1000,memory_bytes=1000)},
        stage_ids=list(stages),
        resident_groups=groups or [dict(instance_id='instance',stage_ids=list(stages),resident_bytes=100)],
        fixed_bytes=200,work_window_bytes={s:500 for s in stages})
    value.update(changes)
    return dict(value,composition_id=pc.physical_composition_id(value,bounds=B))


def physical_pair(resources=None):
    stage=make('StageSpec',stage_id='stage',occurrences=(SHA,),partitions=('p0',),
        resident_bytes=600,instance_resident_bytes=100,work_buffer_bytes=500,
        output_distributions={SHA:make('Distribution',partitions=('p0',))})
    comp=composition(**({} if resources is None else {'required_profile':{'requests':resources}}))
    physical=make('PhysicalDataflow',schema='demiflow.physical_dataflow.v8',stages=(stage,),bounds=B,physical_compositions={comp['composition_id']:comp})
    assignment=make('WorkerAssignment',schema='demiflow.dataflow_assignment.v10',request_bindings=make('RequestBindings'),chunk_policies={},stages=(stage,),bounds=B,
        action_id='action',plan_id=physical.plan_id,plan_revision=physical.plan_revision,attempt=1)
    lease=assignment.lease
    binding=dict(schema=pc.BINDING_SCHEMA,run_id=assignment.run_id,action_id=assignment.action_id,
        attempt=assignment.attempt,fence=assignment.fence,controller_epoch=assignment.attempt,
        plan_id=assignment.plan_id,plan_revision=assignment.plan_revision,
        scope_id=wire.runtime_scope_id(assignment.plan_id,assignment.attempt),
        allocation_id=lease.allocation_id,boot_id=lease.boot_id,
        spec_hash=SHA,observation_revision=1,composition_id=comp['composition_id'],
        effective_resources=dict(cpu_millis=2000,memory_bytes=2000) if resources is None else resources)
    grant={k:binding[k] for k in ('run_id','action_id','attempt','fence','controller_epoch','scope_id',
                               'allocation_id','boot_id','plan_id','plan_revision','composition_id')}
    grant.update(grant_id='grant',physical_ref=wire.artifact_reference_fields(assignment.sealed.physical_ref),
                 resource_profile=comp['required_profile'])
    raw=resource.document(grant)
    ref=d.ArtifactRef(hashlib.sha256(raw).hexdigest(),len(raw),'run','grant','application/json')
    binding['grant_ref']=wire.artifact_reference_fields(ref)
    assignment=replace(assignment,lease=replace(lease,grant_ref=ref),physical_binding=binding)
    return physical,assignment,grant


def test_compositions_share_instance_and_count_all_concurrent_instances():
    shared=composition(('a','b'))
    assert pc.freeze_physical_composition(shared,bounds=B)['fixed_bytes']==200
    concurrent=composition(('a','b'),groups=[
        dict(instance_id='one',stage_ids=['a','b'],resident_bytes=100),
        dict(instance_id='two',stage_ids=['b'],resident_bytes=200)])
    assert len(pc.freeze_physical_composition(concurrent,bounds=B)['resident_groups'])==2
    short=composition(('a','b'),groups=[
        dict(instance_id='one',stage_ids=['a'],resident_bytes=301),
        dict(instance_id='two',stage_ids=['b'],resident_bytes=1)])
    with pytest.raises(d.DataflowError,match='RESOURCE_INFEASIBLE'):
        pc.freeze_physical_composition(short,bounds=B)
    concurrent['resident_groups'][0]['resident_bytes']=1
    with pytest.raises(d.DataflowError,match='FENCED'):
        pc.freeze_physical_composition(concurrent,bounds=B)


def test_binding_roundtrip_original_grant_and_startup_calls():
    physical,assignment,grant=physical_pair()
    assert pc.validate_physical_assignment(assignment,physical=physical,grant=grant,
        control_bytes=120,loading_bytes=80,bounds=B)['composition_id']==assignment.physical_binding['composition_id']
    assert pc.decode_physical_binding(pc.encode_physical_binding(assignment.physical_binding,bounds=B),bounds=B)==assignment.physical_binding
    for value,name,field in ((physical,'PhysicalDataflow','physical_compositions'),
                              (assignment,'WorkerAssignment','physical_binding')):
        raw=wire.encode_wire(value,type_name=name,bounds=B)
        assert json.loads(raw)['schema']=='demiflow.runtime_wire.v11'
        assert wire.decode_wire(raw,type_name=name,bounds=B)==value
        old=replace(value,**{field:None}); original=wire.encode_wire(old,type_name=name,bounds=B)
        assert field not in json.loads(original)['payload']
        assert wire.encode_wire(replace(value,**{field:None}),type_name=name,bounds=B)==original
    control=worker.make_worker_control_assignment(assignment,grant=grant,
        manifest_ref={'manifest_id':'manifest','sha256':SHA},ready_deadline_ms=1000)
    assert control['schema_version']=='demiflow.worker_assignment.v2'
    assert worker.worker_restore_payload(assignment)['physical_binding']==d.thaw_json(assignment.physical_binding)
    payload=worker.bind_worker_payload('VerifyArtifactAndCapabilities',
        dict(artifact_manifest_ref={'manifest_id':'manifest','sha256':SHA},required_capabilities=[]),assignment=assignment)
    assert worker.validate_payload('VerifyArtifactAndCapabilities',payload)==payload
    assert wire.compute_physical_digest(physical)!=wire.compute_physical_digest(replace(physical,physical_compositions=None))


@pytest.mark.parametrize('field,value',[('boot_id','wrong'),('composition_id','b'*64),
                                       ('observation_revision',True),('unexpected',1)])
def test_binding_changed_identity_is_rejected(field,value):
    physical,assignment,grant=physical_pair()
    binding=d.thaw_json(assignment.physical_binding);binding[field]=value
    with pytest.raises(d.DataflowError):
        changed=replace(assignment,physical_binding=binding)
        pc.validate_physical_assignment(changed,physical=physical,grant=grant,
            control_bytes=100,loading_bytes=100,bounds=B)


@pytest.mark.parametrize('cpu,memory,fixed',[(999,2000,200),(1000,999,200),(1000,1000,201)])
def test_actual_resource_shortfall_before_work(cpu,memory,fixed):
    physical,assignment,grant=physical_pair()
    binding=d.thaw_json(assignment.physical_binding)
    binding['effective_resources']=dict(cpu_millis=cpu,memory_bytes=memory)
    with pytest.raises(d.DataflowError,match='RESOURCE_INFEASIBLE'):
        pc.validate_physical_assignment(replace(assignment,physical_binding=binding),
            physical=physical,grant=grant,control_bytes=fixed,loading_bytes=0,bounds=B)


def satisfaction(*,kind='local_limit',frontier=False):
    done=completion(schema='demiflow.work_completion.v3',source_window_usage=(),
        boundary_ref=make('ArtifactRef',media_type='application/vnd.demiflow.completed_boundary.v1'))
    port={'occurrence_id':'c'*64,'input_port':None}
    entry=dict(port=port,stream=dict(kind='source',source_id='c'*64,split_id='d'*64,source_version='e'*64),
        coverage=dict(kind='source',through=1,complete=[]),
        cursor=dict(split_id='d'*64,offset={'row':1},next_sequence=1,end_of_input=False,
                    lease_ref=wire.artifact_reference_fields(make('ArtifactRef')),pending_refs=[]))
    value=dict(schema=ws.SCHEMA,action_id=done.action_id,plan_id=done.plan_id,
        plan_revision=done.plan_revision,work_id=done.work_id,assignment_epoch=done.assignment_epoch,
        kind=kind,occurrence_id='c'*64,limit=1,accepted_rows=1,
        affected_inputs=[port] if frontier else [],consumption_frontier=[entry] if frontier else [])
    return ws.make_work_satisfaction(value,bounds=B),done


@pytest.mark.parametrize('kind',['action_take','local_limit'])
def test_satisfaction_channel_whole_completion_cold_roundtrip_and_replay(kind):
    facts,done=satisfaction(kind=kind,frontier=True)
    stage=make('StageSpec',stage_id=done.stage_id,occurrences=('c'*64,),partitions=(done.partition_id,))
    assignment=make('WorkerAssignment',run_id=done.run_id,action_id=done.action_id,plan_id=done.plan_id,
        plan_revision=done.plan_revision,stages=(stage,))
    work=make('PartitionWork',work_id=done.work_id,stage_id=done.stage_id,
              partition_id=done.partition_id,source_split_ids=('d'*64,))
    command=ws.work_satisfied_command(facts,run_id=assignment.run_id,allocation_id=assignment.lease.allocation_id,
        boot_id=assignment.lease.boot_id,work=work,assignment_epoch=done.assignment_epoch,bounds=B)
    assert terminal_prefix.validate_terminal_stop_owner(command,assignment=assignment,work=work,
        assignment_epoch=done.assignment_epoch,bounds=B)['satisfaction']==facts
    assert ws.validate_work_satisfaction_replay(facts,facts,bounds=B)==facts
    done=replace(done,completion_reason='terminal_satisfied',work_satisfaction=facts,
                 terminal_stop_digest=facts['proof_digest'])
    raw=wire.encode_wire(done,type_name='WorkCompletion',bounds=B)
    assert json.loads(raw)['schema']=='demiflow.runtime_wire.v11'
    restored=wire.decode_wire(raw,type_name='WorkCompletion',bounds=B)
    terminal_prefix.validate_terminal_completion_stop(restored,facts,bounds=B)
    assert restored.work_satisfaction['consumption_frontier'][0]['cursor']['end_of_input'] is False
    assert ws.work_satisfaction_roots(facts,bounds=B)==(make('ArtifactRef'),)
    assert ws.decode_work_satisfaction(ws.encode_work_satisfaction(facts,bounds=B),bounds=B)==facts
    with pytest.raises(d.DataflowError,match='FENCED'):
        terminal_prefix.validate_terminal_stop_owner(command,assignment=assignment,work=work,
            assignment_epoch=done.assignment_epoch+1,bounds=B)
    different=d.thaw_json(facts);different.pop('proof_digest');different['limit']=different['accepted_rows']=2
    different=ws.make_work_satisfaction(different,bounds=B)
    with pytest.raises(d.DataflowError,match='FENCED'):
        ws.validate_work_satisfaction_replay(facts,different,bounds=B)


def test_satisfaction_does_not_close_unlisted_input_or_forge_eof():
    facts,done=satisfaction(frontier=True)
    for edit in ('coverage','port','kind','limit','extra'):
        value=d.thaw_json(facts);value.pop('proof_digest')
        if edit=='coverage':value['consumption_frontier'][0]['coverage']['through']=2
        if edit=='port':value['affected_inputs']=[]
        if edit=='kind':value['kind']='cancelled'
        if edit=='limit':value['accepted_rows']=0
        if edit=='extra':value['fake_eof']=True
        with pytest.raises(d.DataflowError):ws.make_work_satisfaction(value,bounds=B)
    with pytest.raises(d.DataflowError):
        replace(done,work_satisfaction=facts,terminal_stop_digest=facts['proof_digest'])
    raw=ws.encode_work_satisfaction(facts,bounds=B)
    with pytest.raises(d.DataflowError,match='BUDGET_EXCEEDED'):
        ws.decode_work_satisfaction(raw,bounds=replace(B,max_resident_bytes=1))


def test_whole_completion_proof_must_include_new_satisfaction():
    facts,done=satisfaction()
    done=replace(done,completion_reason='terminal_satisfied',work_satisfaction=facts,
                 terminal_stop_digest=facts['proof_digest'])
    limits={k:cb.CompletionMemberLimit(0,0,0) for k in cb.COMPLETION_FIELDS-{'work_satisfaction'}}
    limits['boundary_ref']=cb.CompletionMemberLimit(1,1024,10)
    with pytest.raises(d.DataflowError,match='BUDGET_EXCEEDED'):
        cb.validate_work_completion_limits(done,limits,bounds=B)
    limits['work_satisfaction']=cb.CompletionMemberLimit(1,4096,128)
    assert cb.validate_work_completion_limits(done,limits,bounds=B).peak_bytes>0


def custody(c):
    return dict(work_id='e'*64,domain_id=c.domain_id,
        chunk=dict(domain_id=c.domain_id,split_ordinal=c.split_ordinal,chunk_ordinal=c.chunk_ordinal),
        source=c,sink_id='sink',total_rows=2,consumed_range=(0,2),read_rows=2,
        end_of_output=True,complete=True,manifest={},held='reader',prepared=())


def retirement(**changes):
    c=chunk()
    value=dict(schema='demiflow.memory_retirement.v1',action_id='action',plan_id=SHA,
        plan_revision=0,domain_id=c.domain_id,chunk=c,terminal_work_id='e'*64,source_work_id='f'*64,
        allocation_id='allocation',boot_id='boot',assignment_epoch=1,source_owner='source-hold',
        source_ref=None,output_custody=custody(c),bounds=B)
    value.update(changes)
    return MemoryRetirementFact(**value)


def test_local_retirement_copies_custody_and_never_becomes_ack_or_wire():
    actual=custody(chunk());fact=retirement(output_custody=actual)
    actual['consumed_range']=(0,0)
    assert fact.output_custody['consumed_range']==(0,2)
    assert fact.source_ref is None
    assert freeze_memory_retirements((fact,),bounds=B)==(fact,)
    with pytest.raises(d.DataflowError):freeze_memory_retirements((fact,fact),bounds=B)
    with pytest.raises(d.DataflowError):wire.encode_wire(fact,type_name='MemoryRetirementFact',bounds=B)
    for key,value in [('complete',False),('read_rows',1),('consumed_range',(0,1)),('work_id','1'*64)]:
        actual=custody(chunk());actual[key]=value
        with pytest.raises(d.DataflowError):retirement(output_custody=actual)
    with pytest.raises(d.DataflowError):retirement(bounds=replace(B,max_resident_bytes=1))


def exit_fact(**changes):
    value=dict(schema=resource.UNIT_EXIT_VERIFICATION_SCHEMA,run_id='run',prior_attempt=1,
        scope_id='scope',allocation_id='allocation',boot_id='boot',spec_hash=SHA,
        inventory_revision='b'*64,member_count=0,member_digest=resource.unit_exit_member_digest([],bounds=B),
        evidence_kind='complete_zero_intents',exit_evidence_ref='original-exit',fence='fence')
    value.update(changes)
    return value


def test_unit_verification_complete_zero_and_legacy_nonzero_require_unit_proof():
    assert resource.validate_unit_exit_verification(None) is None
    value=exit_fact()
    frozen=resource.validate_unit_exit_verification(value,bounds=B,coverage='complete_v3',boot_id='boot')
    value['boot_id']='changed';assert frozen['boot_id']=='boot'
    for kwargs in ({'boot_id':'other'},{'inventory_revision':'c'*64},{'coverage':'legacy_unknown'}):
        with pytest.raises(resource.ResourceError):resource.validate_unit_exit_verification(exit_fact(),bounds=B,**kwargs)
    with pytest.raises(resource.ResourceError):
        resource.validate_unit_exit_verification(exit_fact(member_count=1),bounds=B)
    value=exit_fact(evidence_kind='physical_unit_exit',member_count=1,member_digest='c'*64)
    assert resource.validate_unit_exit_verification(value,bounds=B,coverage='legacy_unknown',member_count=1)==value
    with pytest.raises(resource.ResourceError):
        resource.validate_unit_exit_verification(value,bounds=replace(B,max_resident_bytes=1))


def test_limit_report_uses_original_event_channel_and_cannot_authorize_itself():
    facts,done=satisfaction()
    event=make('WorkerEvent',schema='demiflow.dataflow_event.v4',kind='work_satisfaction',
        work_id=done.work_id,assignment_epoch=done.assignment_epoch,plan_revision=done.plan_revision,
        payload=d.thaw_json(facts),payload_ref=None)
    raw=wire.encode_wire(event,type_name='WorkerEvent',bounds=B)
    assert json.loads(raw)['schema']=='demiflow.runtime_wire.v11'
    assert wire.decode_wire(raw,type_name='WorkerEvent',bounds=B)==event
    with pytest.raises(d.DataflowError):replace(event,assignment_epoch=done.assignment_epoch+1,payload=d.thaw_json(facts))
    with pytest.raises(d.DataflowError):
        replace(event,payload=d.thaw_json(satisfaction(kind='action_take')[0]))
    with pytest.raises(d.DataflowError):
        wire.decode_wire(raw,bounds=replace(B,max_resident_bytes=1),type_name='WorkerEvent')


def test_chunk_proof_includes_satisfaction_field_and_new_frame_width():
    from demiflow.execution.contracts.chunk_bounds import chunk_metadata_bounds
    from test_module_16_fixtures import policy
    args=dict(source_cursor_bytes=2048,transfer_bytes=1024,input_refs=1,channels=1,buffers=0,effects=0,sinks=0,bounds=B)
    old=chunk_metadata_bounds(policy(),**args)
    new=chunk_metadata_bounds(policy(),**args,work_satisfaction_bytes=4096)
    assert new['work_completion']-old['work_completion']==len(',"work_satisfaction":')+4096+1
    assert new['work_completion_memory']>old['work_completion_memory']
    assert chunk_metadata_bounds(policy(),**args,work_satisfaction_bytes=None) is None


def test_resource_observation_carries_same_unit_birth_and_preserves_unknown():
    observation=dict(allocation_id='allocation',boot_id='boot',phase='TERMINATED',observation='FRESH',
        observed_at_ms=1,cleanup='CONFIRMED',observation_revision=1,evidence_ref='original-exit',
        unit_exit_verification=exit_fact())
    assert resource.validate_observation(observation)==observation
    observation['unit_exit_verification']['boot_id']='different'
    with pytest.raises(resource.ResourceError):resource.validate_observation(observation)
    observation['unit_exit_verification']=None
    assert resource.validate_observation(observation)['unit_exit_verification'] is None


def test_closed_values_reject_before_any_user_hook_or_copy(monkeypatch):
    class Hostile(dict):
        def items(self): raise AssertionError('business hook')
        def __iter__(self): raise AssertionError('business hook')
    for value in (Hostile(), MappingProxyType(Hostile())):
        with pytest.raises(d.DataflowError):pc.freeze_physical_binding(value,bounds=B)
        with pytest.raises(d.DataflowError):ws.freeze_work_satisfaction(value,bounds=B)
    physical,assignment,grant=physical_pair()
    binding=d.thaw_json(assignment.physical_binding)
    from demiflow.execution.contracts import bounded_values
    proof=bounded_values.measured(binding,bounds=B)
    with pytest.raises(d.DataflowError,match='BUDGET_EXCEEDED'):
        pc.freeze_physical_binding(binding,bounds=replace(B,max_resident_bytes=proof['peak_bytes']-1))


@pytest.mark.parametrize('short',['scratch_bytes','accelerators','custom'])
def test_actual_profile_preserves_all_original_units_and_frozen_sequences(short):
    resources=dict(cpu_millis=1000,memory_bytes=1000,scratch_bytes=500,
        accelerators=[dict(type='gpu',count=2)],custom={'fpga':dict(amount=3,unit='devices')})
    physical,assignment,grant=physical_pair(resources)
    pc.validate_physical_assignment(assignment,physical=physical,grant=grant,
        control_bytes=100,loading_bytes=100,bounds=B)
    binding=d.thaw_json(assignment.physical_binding)
    if short=='scratch_bytes':binding['effective_resources'][short]-=1
    elif short=='accelerators':binding['effective_resources'][short][0]['count']-=1
    else:binding['effective_resources'][short]['fpga']['unit']='bytes'
    with pytest.raises(d.DataflowError,match='RESOURCE_INFEASIBLE'):
        pc.validate_physical_assignment(replace(assignment,physical_binding=binding),
            physical=physical,grant=grant,control_bytes=100,loading_bytes=100,bounds=B)


def test_unknown_physical_fact_never_admits_and_projection_preflight_precedes_copy(monkeypatch):
    physical,assignment,grant=physical_pair()
    with pytest.raises(d.DataflowError,match='INCOMPATIBLE_HISTORY'):
        pc.validate_physical_assignment(replace(assignment,physical_binding=None),
            physical=physical,grant=grant,control_bytes=0,loading_bytes=0,bounds=B)
    original=wire._Projection.fixed
    def no_copy(self,*args,**kwargs):
        if self.emit:raise AssertionError('copied before admission')
        return original(self,*args,**kwargs)
    monkeypatch.setattr(wire._Projection,'fixed',no_copy)
    with pytest.raises(d.DataflowError,match='BUDGET_EXCEEDED'):
        wire.encode_wire(assignment,type_name='WorkerAssignment',bounds=replace(B,max_resident_bytes=1))


def test_original_m12_custody_wire_chunk_is_decoded_without_changing_its_identity():
    c=chunk();actual=custody(c)
    actual['source']=wire._project_payload(c,'WorkChunk',bounds=B)
    fact=retirement(output_custody=actual)
    assert fact.output_custody['source']==c
    actual['source']['row_count']+=1
    assert fact.output_custody['source'].row_count==c.row_count
    with pytest.raises(d.DataflowError):retirement(output_custody=actual)
