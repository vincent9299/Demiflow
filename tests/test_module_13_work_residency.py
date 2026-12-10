"""Work residency stays in the original cut and confirmed completion projection."""
from copy import deepcopy
from dataclasses import replace

import pytest

from demiflow.execution.checkpoint import residency
from demiflow.execution.checkpoint.coordinator import _PendingCut
from demiflow.execution.contracts.dataflow import ArtifactRef, CutContribution, CutRequest, RecoveryImage, PartitionWork
from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id, compute_participant_id
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from test_d14_boundary_proof import fixture
from test_module_13_input_gap_contracts import bare


def setup():
    bounds,store,graph,physical,old,works,_=fixture()
    stage=replace(physical.stages[0],partitions=('p','q'))
    physical=replace(physical,stages=(stage,physical.stages[1]))
    p=works['p'];q=PartitionWork('demiflow.partition_work.v1',compute_whole_work_id('action',1,'stage-p','q'),'stage-p','q',(),())
    def cut(work,sequence):
        return CutRequest(identity(['cut',sequence]),sequence,1,1,(compute_participant_id(work.stage_id,work.partition_id),),False,
            schema='demiflow.dataflow_cut_request.v4',work_specs={work.work_id:work},
            work_assignments={work.work_id:('allocation','boot',sequence)},chunk_frontiers={},handoff_completions={})
    first,current=cut(p,1),cut(q,2)
    ref=ArtifactRef(identity('completion'),1,'store',identity('completion'),'application/x-demiflow-work-completion-v1')
    contribution=CutContribution(first.cut_id,first.participants[0],'boot',
        (),{}, {},(),(),{},False,schema='demiflow.dataflow_cut_contribution.v4',work_id=p.work_id,allocation_id='allocation',assignment_epoch=1,completion_ref=ref)
    image=RecoveryImage(identity('commit1'),first,(contribution,),{},(),schema='demiflow.dataflow_recovery_image.v5',
        completed_work={p.work_id:ref},resume_work_ids=(),material_roots=(ref,),evidence_refs=(),chunk_frontiers={})
    inputs=dict(schema=residency.WORK_SCHEMA,epoch=1,active_work_assignments={q.work_id:(q,('allocation','boot',2))},
        completed_work_ids={p.work_id},chunk_frontiers={},phase_done=False,finite_seals={},satisfied_splits=(),
        deliveries={},edge_eoi=(),satisfied_inputs=())
    return physical,store,current,image,inputs,p,q


def test_completed_only_member_query_keeps_bounds_without_writing_an_unused_image(monkeypatch):
    import time
    physical,store,_,image,_,_,_=setup()
    owner,_=bare(physical,store)  # Explicit authenticated-ACK component seam.
    owner._last_image=image
    def unexpected(*args,**kwargs):
        raise AssertionError('No unfinished member needs a current image carrier')
    monkeypatch.setattr('demiflow.execution.checkpoint.recovery_members.save_image',unexpected)
    assert owner.recovery_members(image,bounds=physical.bounds,deadline=time.monotonic()+10)==()
    with pytest.raises(DataflowError,match='DEADLINE_EXCEEDED'):
        owner.recovery_members(image,bounds=physical.bounds,deadline=time.monotonic()-1)
    with pytest.raises(DataflowError,match='BUDGET_EXCEEDED'):
        owner.recovery_members(image,bounds=replace(physical.bounds,max_resident_bytes=1),deadline=time.monotonic()+10)


def test_partial_partition_wave_uses_cut_work_epoch_and_actual_prior_ack():
    physical,store,cut,previous,inputs,p,q=setup()
    value=residency.durable_metadata(physical,cut=cut,confirmed_image=previous,bounds=physical.bounds,**inputs)
    assert value['active_stages']==['stage-p'] and value['active_partitions']==['q']
    assert value['completed_partitions']==['p'] and value['completed_stages']==[]
    assert value['active_work_assignments']=={q.work_id:['allocation','boot',2]}
    assert value['completed_work_ids']==[p.work_id]
    residency.validate_work_residency(physical,cut,value,confirmed_image=previous)
    current=CutContribution(cut.cut_id,cut.participants[0],'boot',
        (),{}, {},(),(),{},False,schema='demiflow.dataflow_cut_contribution.v4',work_id=q.work_id,allocation_id='allocation',assignment_epoch=2)
    image=RecoveryImage(identity('commit2'),cut,(*previous.contributions,current),{},(),
        schema='demiflow.dataflow_recovery_image.v5',completed_work=dict(previous.completed_work),
        resume_work_ids=(q.work_id,),material_roots=previous.material_roots,evidence_refs=(),chunk_frontiers={})
    residency.validate_durable_residency(physical,cut,image.contributions,value,
        current_commit=image.commit_id,store=store,image=image,recovering=True)
    bad=deepcopy(value);bad['active_work_assignments'][q.work_id][2]=3
    with pytest.raises(DataflowError,match='assignment epoch'):
        residency.validate_durable_residency(physical,cut,image.contributions,bad,
            current_commit=image.commit_id,store=store,image=image,recovering=True)


@pytest.mark.parametrize('change', ['epoch','completed','work','owner','frontier','legacy'])
def test_work_residency_rejects_invented_membership(change):
    physical,store,cut,previous,inputs,p,q=setup()
    if change=='epoch': inputs['epoch']=0
    elif change=='completed': inputs['completed_work_ids']={q.work_id}
    elif change=='work': inputs['active_work_assignments']={p.work_id:(p,('allocation','boot',1))}
    elif change=='owner': inputs['active_work_assignments']={q.work_id:(q,('allocation','new-boot',2))}
    elif change=='frontier': inputs['chunk_frontiers']={identity('foreign'):object()}
    else:inputs['active_partitions']=('p','q')
    with pytest.raises(DataflowError):
        residency.durable_metadata(physical,cut=cut,confirmed_image=previous,bounds=physical.bounds,**inputs)


def test_coordinator_supplies_same_cut_and_ack_before_any_residency_update():
    physical,store,cut,previous,inputs,p,q=setup()
    owner,_=bare(physical,store);owner._last_image=previous
    value=owner._durable_metadata(cut,inputs)
    pending=_PendingCut(cut);pending.residency=value;owner._pending={cut.cut_id:pending}
    owner.update_residency(cut,residency_inputs=inputs)
    assert pending.residency==value
    old=deepcopy(value);old['schema']=residency.PARTITION_SCHEMA
    with pytest.raises(DataflowError,match='revert'):
        owner.update_residency(cut,old)
    bad=dict(inputs,completed_work_ids=set())
    with pytest.raises(DataflowError,match='ACKed'):
        owner.update_residency(cut,residency_inputs=bad)
    assert pending.residency==value


def test_begin_builds_work_metadata_from_the_same_actual_cut(monkeypatch):
    physical,store,old_cut,previous,inputs,p,q=setup()
    owner,_=bare(physical,store);owner._last_image=previous
    owner._previous_owner=None;owner._sequence=1;owner._route_epoch=1
    owner._participants=tuple(compute_participant_id(s.stage_id,p) for s in physical.stages for p in s.partitions)
    # Storage registration is its independent native contract; observe the
    # exact request after local member proof, without manufacturing its ACK.
    seen=[]
    monkeypatch.setattr(type(owner),'_register_storage',lambda self,pending,*args: seen.append(pending.request))
    cut=owner.begin(final=False,work_specs=dict(old_cut.work_specs),work_assignments=dict(old_cut.work_assignments),
        completed_work={},chunk_frontiers={},handoff_completions={},participants=old_cut.participants,
        residency_inputs=inputs)
    assert seen==[cut]
    pending=owner._pending[cut.cut_id]
    assert pending.request is cut and pending.residency['cut_id']==cut.cut_id
    assert pending.inherited==previous.contributions
    assert pending.residency['active_partitions']==['q']


def test_physical_index_reads_exact_original_image_and_work_mapping(monkeypatch):
    from demiflow.execution.contracts.dataflow_codec import encode_wire
    from demiflow.execution.contracts.restore_index import encode_restore_index, restore_index_binding, decode_restore_index, MEDIA
    from test_module_13_input_gap_contracts import FakeStore
    physical,_,cut,previous,inputs,p,q=setup(); store=FakeStore()
    value=CutContribution(cut.cut_id,cut.participants[0],'boot',(),{}, {},(),(),{},False,
        schema='demiflow.dataflow_cut_contribution.v4',work_id=q.work_id,allocation_id='allocation',assignment_epoch=2)
    image=RecoveryImage(identity('commit2'),cut,(*previous.contributions,value),{},(),
        schema='demiflow.dataflow_recovery_image.v5',completed_work=dict(previous.completed_work),
        resume_work_ids=(q.work_id,),material_roots=previous.material_roots,evidence_refs=(),chunk_frontiers={})
    owner,_=bare(physical,store);owner._last_image=image
    def save(value,kind,media):
        raw=encode_wire(value,type_name=kind,bounds=physical.bounds)
        return store.put(iter((raw,)),max_bytes=len(raw),media_type=media)
    image_ref=save(image,'RecoveryImage','application/x-demiflow-recovery-image-v3')
    ref=save(value,'CutContribution','application/x-demiflow-cut-contribution-v4')
    index=owner.project_restore_index(image,image_ref=image_ref,restore_refs={q.work_id:ref})
    assert len(index['members'])==1 and index['members'][0]['work_id']==q.work_id
    raw=encode_restore_index(index,bounds=physical.bounds)
    saved=store.put(iter((raw,)),max_bytes=len(raw),media_type=MEDIA)
    binding=restore_index_binding(index,index_ref=saved,bounds=physical.bounds)
    assert decode_restore_index(raw,binding=binding,bounds=physical.bounds)==index
    wrong=save(replace(value,assignment_epoch=3),'CutContribution','application/x-demiflow-cut-contribution-v4')
    with pytest.raises(DataflowError,match='original work restore'):
        owner.project_restore_index(image,image_ref=image_ref,restore_refs={q.work_id:wrong})
    with pytest.raises(DataflowError,match='latest verified'):
        owner.project_restore_index(image,image_ref=image_ref,restore_refs={})
    with pytest.raises(DataflowError,match='latest verified'):
        owner.project_restore_index(previous,image_ref=image_ref,restore_refs={})
    changed=replace(image_ref,digest='f'*64)
    with pytest.raises(DataflowError,match='CORRUPT_ARTIFACT'):
        owner.project_restore_index(image,image_ref=changed,restore_refs={q.work_id:ref})
    owner._physical=replace(physical,bounds=replace(physical.bounds,max_resident_bytes=1024))
    monkeypatch.setattr(store,'read',lambda *a,**kw: pytest.fail('unadmitted index IO'))
    with pytest.raises(DataflowError,match='BUDGET_EXCEEDED'):
        owner.project_restore_index(image,image_ref=image_ref,restore_refs={q.work_id:ref})


def test_work_metadata_keeps_exact_typed_chunk_frontiers():
    from test_module_13_terminal_prefix import setup as chunk_setup
    owner,cut,_,_=chunk_setup()
    work=next(iter(cut.work_specs.values()))
    inputs=dict(schema=residency.WORK_SCHEMA,epoch=0,phase_done=False,
        finite_seals={},satisfied_splits=(),deliveries={},edge_eoi=(),satisfied_inputs=(),
        active_work_assignments={work.work_id:(work,cut.work_assignments[work.work_id])},
        completed_work_ids=(),chunk_frontiers=cut.chunk_frontiers,confirmed_image=None)
    metadata=residency.durable_metadata(owner._physical,cut=cut,bounds=owner._physical.bounds,**inputs)
    assert metadata['active_partitions']==[work.partition_id]
    residency.validate_work_residency(owner._physical,cut,metadata,confirmed_image=None)
    changed=deepcopy(metadata)
    domain=work.chunk.domain_id
    changed['chunk_frontiers']={}
    with pytest.raises(DataflowError,match='exact original cut maps'):
        residency.validate_work_residency(owner._physical,cut,changed,confirmed_image=None)


def test_initial_zero_frontier_requires_exact_unvisited_residency():
    from demiflow.execution.checkpoint.parked_inputs import unstarted_partitions
    physical, store, cut, previous, inputs, p, q = setup()
    owner, _ = bare(physical, store)
    owner._last_image = previous
    pending = _PendingCut(cut)
    pending.residency = owner._durable_metadata(cut, inputs)
    # p is ACKed and q is active; only the original untouched consumer is initial.
    assert unstarted_partitions(owner, pending) == frozenset({'c'})
    pending.residency['visited_partitions'].remove('p')
    with pytest.raises(DataflowError):
        unstarted_partitions(owner, pending)
    pending.residency = None
    assert unstarted_partitions(owner, pending) == frozenset()
