"""Restore projection consumes original native settled facts, never caller claims."""
from dataclasses import replace
from types import SimpleNamespace as NS
import time

import pytest

from demiflow.execution.contracts.dataflow import ArtifactRef, RecoveryImage
from demiflow.execution.contracts.dataflow_codec import encode_wire, compute_chunk_allocation_scope_id
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from test_module_13_input_gap_contracts import bare, FakeStore
from test_module_13_terminal_prefix import setup
from test_module_13_native_fixture import _bound_worker


def test_projected_index_holds_actual_typed_image_and_work_roots(tmp_path):
    """13's ACK trust boundary + real index bytes, 14 typed traversal and 15 holds."""
    from demiflow.execution.contracts.dataflow import CutContribution, CutRequest
    from demiflow.execution.contracts.dataflow_codec import compute_participant_id
    from demiflow.execution.contracts.restore_index import encode_restore_index, MEDIA
    from demiflow.execution.storage.gc import material_closure_members
    from test_d14_boundary_proof import fixture
    with _bound_worker(tmp_path) as (store, service, lease, work, _, _):
        physical = fixture()[3]
        participant = compute_participant_id(work.stage_id, work.partition_id)
        cut = CutRequest(identity('index-cut'), 1, physical.plan_revision, 1, (participant,), False,
            schema='demiflow.dataflow_cut_request.v4', work_specs={work.work_id:work},
            work_assignments={work.work_id:(lease.allocation_id,lease.boot_id,3)},
            chunk_frontiers={}, handoff_completions={})
        value = CutContribution(cut.cut_id, participant, lease.boot_id, (), {}, {}, (), (), {}, False,
            schema='demiflow.dataflow_cut_contribution.v4', work_id=work.work_id,
            allocation_id=lease.allocation_id, assignment_epoch=3)
        image = RecoveryImage(identity('index-commit'), cut, (value,), {}, (),
            schema='demiflow.dataflow_recovery_image.v5', completed_work={},
            resume_work_ids=(work.work_id,), material_roots=(), evidence_refs=(), chunk_frontiers={})
        owner,_ = bare(physical, store)
        owner._action, owner._last_image = service._action, image
        owner._fence = service._fence
        def save(value, kind, media):
            raw = encode_wire(value, type_name=kind, bounds=physical.bounds)
            return store.put(iter((raw,)), max_bytes=len(raw), media_type=media)
        image_ref = save(image, 'RecoveryImage', 'application/x-demiflow-recovery-image-v3')
        work_ref = save(value, 'CutContribution', 'application/x-demiflow-cut-contribution-v4')
        index = owner.project_restore_index(image, image_ref=image_ref, restore_refs={work.work_id:work_ref})
        raw = encode_restore_index(index, bounds=physical.bounds)
        index_ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=MEDIA)
        assert set(material_closure_members(service._action.context, physical.bounds, (index_ref,))) == {
            index_ref, image_ref, work_ref}
        receipt = store.retain_closure(index_ref, owner='original-index')
        assert receipt.present is True and receipt.charged_bytes == 0
        released = store.release_closure(index_ref, owner='original-index')
        assert released.present is None and released.charged_bytes == 0


def original(journal, context):
    prototype,cut,completions,_ = setup()
    store=FakeStore();owner,_=bare(prototype._physical,store)
    owner._action=NS(action_id='action',context=context)
    value=next(iter(completions.values()))
    raw=encode_wire(value,type_name='WorkCompletion',bounds=owner._physical.bounds)
    ref=store.put(iter((raw,)),max_bytes=len(raw),media_type='application/x-demiflow-work-completion-v1')
    domain=value.chunk.domain_id
    first=replace(cut.chunk_frontiers[domain],head_output_rows=0,completed={},retained_deliveries={value.work_id:ref})
    cut=replace(cut,participants=(),work_specs={},work_assignments={},chunk_frontiers={domain:first},handoff_completions={value.work_id:ref})
    image=RecoveryImage(identity('commit'),cut,(),{},(),schema='demiflow.dataflow_recovery_image.v6',
        completed_work={},resume_work_ids=(),material_roots=(ref,),evidence_refs=(),chunk_frontiers={domain:first})
    owner._last_image=image
    advanced=replace(first,released_position=(0,1),retained_deliveries={})
    return owner,image,first,advanced


def test_original_settlement_page_authenticates_only_contiguous_released_prefix(tmp_path):
    with _bound_worker(tmp_path) as (_,service,_,_,_,_):
        native=service._journal
        # Fixed native rows are fixture input, not evidence of physical GC.
        # The production 15 query independently checks original status, unused
        # bytes and pending producers; no replacement of that query is used.
        context=NS(ref=NS(run_id='run'),attempt=1,fence='fence',journal=native,deadline=time.time()+60)
        owner,image,first,current=original(native,context)
        owner._fence=service._fence;context.fence=service._fence
        # read() authenticates original completion birth; preserve its fence
        # field as old evidence and the current service fence as read authority.
        scope=compute_chunk_allocation_scope_id('run','action',first.domain_id,0,0)
        with native.execution_guard(service._fence) as db:
            db.execute("INSERT INTO runtime_artifact_scopes VALUES (?, 'action', ?, 0,0,'{}',"
                "'physical','capability',1,0,1000,'closed',1,NULL)",(scope,first.domain_id))
        with pytest.raises(DataflowError,match='settled custody'):
            owner._validate_restore_source_frontier(image,first,current,retained=())
        with native.execution_guard(service._fence) as db:
            db.execute("UPDATE runtime_artifact_scopes SET status='settled' WHERE scope_id=?",(scope,))
        before=encode_wire(first,type_name='ChunkFrontier',bounds=owner._physical.bounds)
        owner._validate_restore_source_frontier(image,first,current,retained=())
        owner._validate_restore_source_frontier(image,first,current,retained=())
        assert encode_wire(first,type_name='ChunkFrontier',bounds=owner._physical.bounds)==before
        with native.execution_guard(service._fence) as db:
            db.execute("UPDATE runtime_artifact_scopes SET unused_bytes=1 WHERE scope_id=?",(scope,))
        with pytest.raises(DataflowError,match='settled custody'):
            owner._validate_restore_source_frontier(image,first,current,retained=())
        # Test-owned fixture rows must not become a real run close obligation.
        with native.execution_guard(service._fence) as db:
            db.execute('DELETE FROM runtime_artifact_scopes WHERE scope_id=?',(scope,))


@pytest.mark.parametrize('change',['cursor','head','skip','retained','missing','deadline','budget'])
def test_restore_projection_rejects_changed_ack_or_unproved_release_before_authority(change):
    def no_query(*args,**kwargs):pytest.fail('unproved release reached native settlement read')
    context=NS(ref=NS(run_id='run'),attempt=1,fence='fence',journal=NS(settled_artifact_scopes=no_query),deadline=time.time()+60)
    owner,image,first,current=original(context.journal,context)
    if change=='cursor':current=replace(current,source_cursors=(replace(current.source_cursors[0],next_sequence=3),))
    elif change=='head':current=replace(current,head_output_rows=1)
    elif change=='skip':
        first=replace(first,next_chunk_ordinal=2,retained_deliveries={})
        current=replace(first,released_position=(0,2))
    elif change=='retained':current=replace(current,retained_deliveries=first.retained_deliveries)
    elif change=='missing':image=replace(image,cut=replace(image.cut,handoff_completions={}))
    elif change=='deadline':context.deadline=time.time()-1
    else:owner._physical=replace(owner._physical,bounds=replace(owner._physical.bounds,max_resident_bytes=64))
    with pytest.raises(DataflowError):owner._validate_restore_source_frontier(image,first,current,retained=())


def test_index_accepts_original_source_carrier_after_verified_settlement():
    from demiflow.execution.contracts.dataflow import CutContribution,PartitionWork
    from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id,compute_participant_id
    from demiflow.execution.contracts.chunk_restore import encode_chunk_restore,MEDIA
    from demiflow.execution.contracts.local_boundary import LOCAL_BOUNDARY_MEDIA_V3
    calls=[]
    def settled(fence,action,*,after,limit):
        calls.append((fence,action,after,limit));return (scope,),None
    context=NS(ref=NS(run_id='run'),attempt=1,fence='fence',journal=NS(settled_artifact_scopes=settled),
        deadline=time.time()+60,check_stop=lambda:None)
    owner,image,first,current=original(context.journal,context)
    scope=compute_chunk_allocation_scope_id('run','action',first.domain_id,0,0)
    stage=owner._physical.stages[0];split=first.source_cursors[0].split_id
    work=PartitionWork('demiflow.partition_work.v1',compute_whole_work_id('action',1,stage.stage_id,stage.partitions[0]),
        stage.stage_id,stage.partitions[0],(split,),())
    participant=compute_participant_id(work.stage_id,work.partition_id)
    boundary=owner._store.put(iter((b'authenticated source boundary',)),max_bytes=64,media_type=LOCAL_BOUNDARY_MEDIA_V3)
    cut=replace(image.cut,participants=(participant,),work_specs={work.work_id:work},
        work_assignments={work.work_id:('source-allocation','source-boot',2)})
    contribution=CutContribution(cut.cut_id,participant,'source-boot',first.source_cursors,{}, {},(),(),{},False,
        schema='demiflow.dataflow_cut_contribution.v6',work_id=work.work_id,allocation_id='source-allocation',
        assignment_epoch=2,local_boundary_ref=boundary)
    image=replace(image,cut=cut,contributions=(contribution,),source_vector=first.source_cursors,
        resume_work_ids=(work.work_id,),material_roots=(*image.material_roots,boundary))
    owner._last_image=image
    raw=encode_wire(image,type_name='RecoveryImage',bounds=owner._physical.bounds)
    image_ref=owner._store.put(iter((raw,)),max_bytes=len(raw),media_type='application/x-demiflow-recovery-image-v3')
    raw=encode_chunk_restore(contribution,current,work=work,bounds=owner._physical.bounds)
    ref=owner._store.put(iter((raw,)),max_bytes=len(raw),media_type=MEDIA)
    index=owner.project_restore_index(image,image_ref=image_ref,restore_refs={work.work_id:ref})
    assert index['members'][0]['work_id']==work.work_id and len(calls)==1 and calls[0][-1]==1
    assert owner._last_image is image and image.chunk_frontiers[first.domain_id] is first
    assert image.chunk_frontiers[first.domain_id].released_position==(0,0)
