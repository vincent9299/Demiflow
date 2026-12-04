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


def _exercise_members(tmp_path, *, authority=None):
    from demiflow.execution.contracts.restore_index import encode_restore_index, MEDIA
    from demiflow.execution.storage.gc import material_closure_members
    with _bound_worker(tmp_path) as (store, service, lease, work, _, _):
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
                assert native.commit(sequence, outputs={}, position=SourcePosition('original', sequence),
                    states={'dataflow-cut-v3': carrier})['status'] == 'acked'
            else:
                authority.ack(image)
            owner._last_image = image
            return image, value
        first, old_value = save_image(1, work)
        old_member, = owner.recovery_members(first, bounds=physical.bounds, deadline=time.monotonic() + 20)
        assert old_member['phase'] == 'resume'
        next_work = replace(work, partition_id='partition-2',
            work_id=compute_whole_work_id(action.action_id, 0, work.stage_id, 'partition-2'))
        second, current = save_image(2, next_work, (old_value,), (old_member['origin_image_ref'],))
        members = owner.recovery_members(second, bounds=physical.bounds, deadline=time.monotonic() + 20)
        by_work = {m['work'].work_id: m for m in members}
        assert by_work[work.work_id]['phase'] == 'parked'
        assert by_work[work.work_id]['origin_commit_id'] == first.commit_id
        assert by_work[work.work_id]['assignment_epoch'] == 1
        assert by_work[next_work.work_id]['phase'] == 'resume'
        if authority is not None:
            authority.verify(owner,second,members)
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
        assert {index_ref, image_ref, old_member['origin_image_ref'], *refs.values()} <= roots
        assert store.retain_closure(index_ref, owner='original-parked-index').present is True
        assert store.release_closure(index_ref, owner='original-parked-index').present is None
        with pytest.raises(DataflowError, match='full original'):
            owner.project_restore_index(second, image_ref=image_ref, restore_refs={next_work.work_id: refs[next_work.work_id]})
        with pytest.raises(DataflowError, match='exact last'):
            owner.recovery_members(first, bounds=physical.bounds, deadline=time.monotonic() + 20)
        return owner, second, members


def test_current_and_parked_members_use_real_ack_then_actual_typed_index(tmp_path):
    _exercise_members(tmp_path)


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
        facts[1]['status'] = 'prepared'
        with pytest.raises(DataflowError,match='exact original ACK'):
            owner.recovery_members(image,bounds=bounds,deadline=time.monotonic()+10)
        facts[1]['status'] = 'acked'
        old = next(m for m in members if m['phase'] == 'parked')['contribution']
        wrong = replace(old,assignment_epoch=old.assignment_epoch+1)
        changed = replace(image,contributions=tuple(wrong if c is old else c for c in image.contributions))
        owner._last_image = changed
        with pytest.raises(DataflowError,match='original work, contribution or epoch'):
            owner.recovery_members(changed,bounds=bounds,deadline=time.monotonic()+10)
        owner._last_image = image
        with pytest.raises(DataflowError,match='BUDGET_EXCEEDED'):
            owner.recovery_members(image,bounds=replace(bounds,max_resident_bytes=1024),deadline=time.monotonic()+10)
    authority.verify = verify
    owner,image,members = _exercise_members(tmp_path,authority=authority)
    assert calls and set(calls) == {0}  # One explicit origin; no history pagination.
    with pytest.raises(DataflowError,match='DEADLINE_EXCEEDED'):
        owner.recovery_members(image,bounds=owner._physical.bounds,deadline=time.monotonic()-1)
    before = len(calls)
    def cancelled():
        raise RuntimeError('original run cancelled')
    monkeypatch.setattr(owner._action.context,'check_stop',cancelled)
    with pytest.raises(RuntimeError,match='original run cancelled'):
        owner.recovery_members(image,bounds=owner._physical.bounds,deadline=time.monotonic()+10)
    assert len(calls) == before
