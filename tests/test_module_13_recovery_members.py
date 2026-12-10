"""Original native ACK carriers, bounded parked selection and actual index roots."""
from dataclasses import replace
import json
import time

import pytest

from demiflow.execution.checkpoint.commit import CommitCoordinator
from demiflow.execution.contracts.dataflow import CutContribution, CutRequest, RecoveryImage
from demiflow.execution.contracts.dataflow_codec import encode_wire, compute_participant_id, compute_whole_work_id
from demiflow.execution.contracts.recovery_contract import identity, SourcePosition
from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_module_13_native_fixture import _bound_worker
from test_module_13_input_gap_contracts import bare


def _exercise_members(tmp_path, *, authority=None, collect=True, inspect_publication=None):
    from demiflow.execution.contracts.restore_index import encode_restore_index, MEDIA
    from demiflow.execution.storage.gc import material_closure_members
    with _bound_worker(tmp_path) as (store, service, lease, work, worker, worker_store):
        run, action = service._action.context, service._action
        # Use the original runtime policy bounds supplied by this real store.
        from test_checkpoint_capture_registration import _coordinator
        owner = (_coordinator(store, service, work, partitions=(work.partition_id, 'partition-2'))
                 if authority is None else authority(store,service,work))
        physical = owner._physical
        owner._action, owner._fence, owner._last_image_origin = action, run.fence, (run.ref.run_id, run.attempt, run.fence)
        native = CommitCoordinator(action)
        def save_image(sequence, active, inherited=(), roots=()):
            participant = compute_participant_id(active.stage_id, active.partition_id)
            cut = CutRequest(identity(['cut', sequence]), sequence, physical.plan_revision, 1, (participant,), False,
                schema='demiflow.dataflow_cut_request.v4', work_specs={active.work_id: active},
                work_assignments={active.work_id: (lease.allocation_id, lease.boot_id, sequence)},
                chunk_frontiers={}, handoff_completions={})
            value = CutContribution(cut.cut_id, participant, lease.boot_id, (), {}, {}, (), (), {}, False,
                schema='demiflow.dataflow_cut_contribution.v4', work_id=active.work_id,
                allocation_id=lease.allocation_id, assignment_epoch=sequence)
            image = RecoveryImage(identity([run.ref.run_id, action.action_id, sequence]), cut,
                (*inherited, value), {}, (), schema='demiflow.dataflow_recovery_image.v5',
                completed_work={}, resume_work_ids=(active.work_id,), material_roots=roots,
                evidence_refs=(), chunk_frontiers={})
            carrier = dict(schema='demiflow.dataflow_cut.v6', run_id=run.ref.run_id,
                action_id=action.action_id, attempt=run.attempt, fence=run.fence, plan_id=physical.plan_id,
                image=json.loads(encode_wire(image, type_name='RecoveryImage', bounds=physical.bounds)), residency=None)
            if authority is None:
                from demiflow.execution.checkpoint.coordinator import _PendingCut
                pending = _PendingCut(cut)
                def finalize(context, prepared):
                    for ref in image.material_roots:
                        owner._retain_pending_root(pending,ref)
                    owner._associate_pending_material(pending,context.commit_id)
                    return {'dataflow-cut-v3':carrier}
                assert native.commit(sequence, outputs={}, position=SourcePosition('original', sequence),
                    states={'dataflow-cut-v3': carrier},finalize_states=finalize)['status'] == 'acked'
                owner._adopt_recovery_generation(image,owner._last_image.commit_id if owner._last_image else None)
                for ref in tuple(pending.owned_refs):
                    store.release_closure(ref,owner=cut.cut_id)
            else:
                authority.ack(image)
            owner._last_image = image
            return image, value
        first, old_value = save_image(1, work)
        old_member, = owner.recovery_members(first, bounds=physical.bounds, deadline=time.monotonic() + 20)
        assert old_member['phase'] == 'resume'
        next_work = replace(work, partition_id='partition-2',
            work_id=compute_whole_work_id(action.action_id, 0, work.stage_id, 'partition-2'))
        from demiflow.execution.checkpoint.recovery_members import inherited_roots
        minimal = inherited_roots(owner,(old_value,),store=store,bounds=physical.bounds,deadline=time.monotonic()+20)
        second, current = save_image(2, next_work, (old_value,), minimal)
        members = owner.recovery_members(second, bounds=physical.bounds, deadline=time.monotonic() + 20)
        by_work = {m['work'].work_id: m for m in members}
        assert by_work[work.work_id]['phase'] == 'parked'
        assert by_work[work.work_id]['origin_commit_id'] == first.commit_id
        assert by_work[work.work_id]['assignment_epoch'] == 1
        assert by_work[next_work.work_id]['phase'] == 'resume'
        if authority is not None:
            authority.verify(owner,second,members)
        if inspect_publication is not None:
            inspect_publication(owner, second, work, old_value)
        refs = {}
        for member in members:
            raw = encode_wire(member['contribution'], type_name='CutContribution', bounds=physical.bounds)
            refs[member['work'].work_id] = store.put(iter((raw,)), max_bytes=len(raw),
                media_type='application/x-demiflow-cut-contribution-v4')
        image_ref = by_work[next_work.work_id]['origin_image_ref']
        index = owner.project_restore_index(second, image_ref=image_ref, restore_refs=refs)
        assert {m['phase'] for m in index['members']} == {'resume', 'parked'}
        raw = encode_restore_index(index, bounds=physical.bounds)
        index_ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=MEDIA)
        roots = set(material_closure_members(run, physical.bounds, (index_ref,)))
        assert {index_ref, image_ref, *minimal, *refs.values()} <= roots
        assert store.retain_closure(index_ref, owner='original-parked-index').present is True
        assert store.release_closure(index_ref, owner='original-parked-index').present is None
        with pytest.raises(DataflowError, match='full original'):
            owner.project_restore_index(second, image_ref=image_ref, restore_refs={next_work.work_id: refs[next_work.work_id]})
        with pytest.raises(DataflowError, match='exact last'):
            owner.recovery_members(first, bounds=physical.bounds, deadline=time.monotonic() + 20)
        if authority is None and collect:
            from demiflow.execution.storage.gc import collect_published_orphans
            from demiflow.execution.storage.objects import RunArtifactStore
            from demiflow.execution.storage.staging import DriverArtifactPort
            from demiflow.execution.storage.state_artifacts import StateArtifacts
            worker_store.close(); worker.close_work(); service.close(deadline_ms=1000)
            original_store = store
            old_images = [old_member['origin_image_ref'],image_ref]
            sizes=[]
            try:
                for sequence in range(3,9):
                    old = current
                    active = work if sequence % 2 else next_work
                    roots = inherited_roots(owner,(old,),store=store,bounds=physical.bounds,deadline=time.monotonic()+20)
                    latest,current=save_image(sequence,active,(old,),roots)
                    assert len(roots)==1 and roots[0].media_type.endswith('recovery-member-origin-v1')
                    sizes.append(roots[0].size_bytes)
                    store.close()
                    gc=collect_published_orphans(action,bounds=physical.bounds,max_objects=min(64,physical.bounds.max_pending_events))
                    assert not gc['blocked'], gc
                    store=RunArtifactStore(root=original_store.root,store_id=original_store.store_id,
                        journal=DriverArtifactPort(action,bounds=physical.bounds),bounds=physical.bounds)
                    owner._store=store
                    assert all(not store.inspect(ref) for ref in old_images)
                    fact=run.journal.execution_commit(latest.commit_id)
                    raw=StateArtifacts(run).read(fact['prepared']['state']['dataflow-cut-v3'])
                    from demiflow.execution.checkpoint.control_workspace import decode_document
                    owner._last_image=None
                    owner._last_image=decode_document(owner,raw['image'],type_name='RecoveryImage',retained=raw)
                    cold_members=owner.recovery_members(owner._last_image,bounds=physical.bounds,deadline=time.monotonic()+20)
                    parked=next(m for m in cold_members if m['phase']=='parked')
                    assert parked['contribution']==old and parked['assignment_epoch']==sequence-1
                    old_images=[m['origin_image_ref'] for m in cold_members if m['phase']=='resume']
                    closure=set(material_closure_members(run,physical.bounds,roots))
                    assert not any(r.media_type.endswith('recovery-image-v3') for r in closure)
                assert max(sizes)-min(sizes)<16
            finally:
                store.close()
        return owner, second, members


def test_current_and_parked_members_use_real_ack_then_actual_typed_index(tmp_path):
    _exercise_members(tmp_path)


def test_native_ack_member_projection_and_v3_index_before_collection(tmp_path):
    """Actual two-generation ACK/index handoff; full GC scenario stays above."""
    owner, image, members = _exercise_members(tmp_path, collect=False)
    assert len(members) == 2 and {member['phase'] for member in members} == {'resume', 'parked'}
    assert owner._last_image is image


def test_recovery_members_and_index_with_exact_ack_contract_double(tmp_path, monkeypatch):
    """15 ACK query is the only authority double; 13/16/14 run their real code."""
    from test_runtime_v3_d import make_graph, make_physical
    calls, facts, action = [], {}, {}
    def authority(store,service,work):
        graph = make_graph(service._action.action_id,kinds=('terminal',))
        physical = make_physical(service._action.action_id,graph,store,
            partitions=(work.partition_id,'partition-2'),plan_revision=0,bounds=service._bounds)
        physical = replace(physical,stages=(replace(physical.stages[0],stage_id=work.stage_id),))
        owner,_ = bare(physical,store)
        owner._action = service._action
        action['id'] = service._action.action_id
        def original_page(fence,action_id,*,after_sequence,bounds,deadline):
            assert fence == service._fence and action_id == service._action.action_id
            assert deadline > time.monotonic() and bounds.max_resident_bytes <= physical.bounds.max_resident_bytes
            calls.append(after_sequence)
            return facts.get(after_sequence+1)
        monkeypatch.setattr(service._action.context.journal,'native_recovery_commit_page',original_page)
        return owner
    def ack(image):
        facts[image.cut.sequence] = dict(status='acked',commit_id=image.commit_id,
            sequence=image.cut.sequence,action_id=action['id'])
    authority.ack = ack
    def verify(owner,image,members):
        bounds = owner._physical.bounds
        facts.clear()  # Original ACK/image may be legally retired after this ACK.
        assert owner.recovery_members(image,bounds=bounds,deadline=time.monotonic()+10)==members
        old = next(m for m in members if m['phase'] == 'parked')['contribution']
        wrong = replace(old,assignment_epoch=old.assignment_epoch+1)
        changed = replace(image,contributions=tuple(wrong if c is old else c for c in image.contributions))
        owner._last_image = changed
        with pytest.raises(DataflowError,match='original ACK identity or member'):
            owner.recovery_members(changed,bounds=bounds,deadline=time.monotonic()+10)
        owner._last_image = image
        with pytest.raises(DataflowError,match='BUDGET_EXCEEDED'):
            owner.recovery_members(image,bounds=replace(bounds,max_resident_bytes=1024),deadline=time.monotonic()+10)
    authority.verify = verify
    owner,image,members = _exercise_members(tmp_path,authority=authority)
    assert calls == []  # Current ACK roots authenticate minimal origins; no old ACK query.
    with pytest.raises(DataflowError,match='DEADLINE_EXCEEDED'):
        owner.recovery_members(image,bounds=owner._physical.bounds,deadline=time.monotonic()-1)
    before = len(calls)
    def cancelled():
        raise RuntimeError('original run cancelled')
    monkeypatch.setattr(owner._action.context,'check_stop',cancelled)
    with pytest.raises(RuntimeError,match='original run cancelled'):
        owner.recovery_members(image,bounds=owner._physical.bounds,deadline=time.monotonic()+10)
    assert len(calls) == before
