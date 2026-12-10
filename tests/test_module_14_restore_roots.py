"""Restore index roots use16's closed grammar and15's original ownership."""
from dataclasses import asdict, replace
import json
import time

import pytest

from demiflow.execution.contracts import dataflow as d, dataflow_codec as wire, state_codec
from demiflow.execution.contracts.restore_index import LEGACY_MEDIA as MEDIA, encode_restore_index
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.errors import UnprovenGC
from demiflow.execution.storage import gc
from test_module_14_contract_followthrough import original_store


def put(store, raw, media='application/octet-stream'):
    return store.put(iter((raw,)), max_bytes=max(1, len(raw)), media_type=media)


def materials(store, bounds):
    leaf = put(store, b'original state material')
    business = put(store, b'ordinary business reference lookalike')
    raw = state_codec.dumps({'original': leaf, 'business': asdict(business)}, max_bytes=65536)
    state = put(store, raw, 'application/x-demiflow-kernel-image-v3')
    cut = d.CutRequest(identity('cut'), 1, 1, 0, (), True,
        schema='demiflow.dataflow_cut_request.v4', work_specs={}, work_assignments={},
        chunk_frontiers={}, handoff_completions={})
    image = d.RecoveryImage(identity('commit'), cut, (), {}, (),
        schema='demiflow.dataflow_recovery_image.v5', completed_work={}, resume_work_ids=(),
        material_roots=(), evidence_refs=(), chunk_frontiers={})
    image_ref = put(store, wire.encode_wire(image, type_name='RecoveryImage', bounds=bounds),
                    'application/x-demiflow-recovery-image-v3')
    value = dict(schema='demiflow.participant_restore_index.v1', run_id='run', action_id='action',
        plan_id=business.digest, plan_revision=0, commit_id=image.commit_id, image_ref=asdict(image_ref),
        members=[dict(participant_id='participant', work_id=identity('work'), stage_id='stage', partition_id='p',
            work_digest=business.digest, restore_ref=asdict(state))])
    return value, image_ref, state, leaf, business


def test_index_closure_shares_original_bytes_and_survives_first_owner_exit(tmp_path):
    with original_store(tmp_path) as (journal, store, bounds):
        value, image, state, leaf, business = materials(store, bounds)
        ref = put(store, encode_restore_index(value, bounds=bounds), MEDIA)
        refs = (ref, image, state, leaf)
        assert gc._Trace(journal, bounds, typed_roots=True).walk(roots=(ref,)) == {
            (item.store_id, item.digest) for item in refs}
        charged = journal.storage_usage()
        for owner in ('launch', 'installed'):
            assert journal.retain_artifact_closure('fence', ref, owner=owner,
                operation_id=identity(['index-hold', owner]), bounds=bounds).present
            assert journal.storage_usage() == charged
        assert journal.artifact_owners(business, limit=8)[0] == ()
        for owner in ('launch', 'installed'):
            journal.release_artifact_closure('fence', ref, owner=owner,
                operation_id=identity(['index-release', owner]))
            for item in refs:
                owners = journal.artifact_owners(item, limit=8)[0]
                assert bool(owners) == (owner == 'launch')
                assert (store._objects / item.key).is_file()
            # A logical last release is not physical removal or a refund.
            assert journal.storage_usage() == charged
        store.close()
        result = gc._collect(journal, 'fence', bounds=bounds, deadline=time.monotonic() + 10)
        assert result == dict(removed=5, bytes=charged, blocked=None)
        assert journal.storage_usage() == 0


@pytest.mark.parametrize('change', ['unknown_schema', 'extra_field', 'extra_member_field', 'identity_ref', 'member_limit'])
def test_index_invalid_shape_or_bound_never_registers_closure(tmp_path, change):
    with original_store(tmp_path) as (journal, store, bounds):
        value, image, state, leaf, business = materials(store, bounds)
        if change == 'unknown_schema': value['schema'] += '.unknown'
        elif change == 'extra_field': value['business'] = asdict(business)
        elif change == 'extra_member_field': value['members'][0]['business'] = asdict(business)
        elif change == 'identity_ref': value['plan_id'] = asdict(business)
        else:
            value['members'].append({**value['members'][0], 'work_id': identity('work-two')})
            value['members'].sort(key=lambda item: (item['participant_id'], item['work_id']))
            bounds = replace(bounds, max_pending_events=1)
        ref = put(store, json.dumps(value).encode(), MEDIA)
        with pytest.raises(DataflowError):
            gc._Trace(journal, bounds, typed_roots=True).walk(roots=(ref,))
        assert journal.artifact_owners(leaf, limit=8)[0] == ()


def test_generic_json_cannot_claim_index_semantics_and_corruption_precedes_projection(tmp_path):
    with original_store(tmp_path) as (journal, store, bounds):
        value, *_ = materials(store, bounds)
        raw = encode_restore_index(value, bounds=bounds)
        generic = put(store, raw, 'application/json')
        with pytest.raises(UnprovenGC, match='Unknown generic JSON'):
            gc._Trace(journal, bounds, typed_roots=True).walk(roots=(generic,))
        ref = replace(generic, media_type=MEDIA)
        path = store._objects / ref.key
        path.write_bytes(raw.replace(b'participant', b'particjpant', 1))
        with pytest.raises(Exception, match='CORRUPT_ARTIFACT|checksum|digest'):
            gc._Trace(journal, bounds, typed_roots=True).walk(roots=(ref,))
        with pytest.raises(UnprovenGC) as failure:
            gc._Trace(journal, replace(bounds, max_resident_bytes=64), typed_roots=True).walk(roots=(ref,))
        assert failure.value.code == 'BUDGET_EXCEEDED'


@pytest.mark.parametrize('media', ['application/x-demiflow-cut-contribution-v4', 'application/x-demiflow-cut-contribution-v6'])
def test_malformed_work_carrier_never_becomes_opaque_success(tmp_path, media):
    """The new typed projection still rejects non-wire bytes without truncation."""
    with original_store(tmp_path) as (journal, store, bounds):
        value, *_ = materials(store, bounds)
        state = put(store, b'original work carrier', media)
        value['members'][0]['restore_ref'] = asdict(state)
        ref = put(store, encode_restore_index(value, bounds=bounds), MEDIA)
        with pytest.raises((UnprovenGC, DataflowError, ValueError)):
            gc._Trace(journal, bounds, typed_roots=True).walk(roots=(ref,))
        assert (store._objects / state.key).is_file()


def test_index_copy_workspace_is_admitted_before_provider_allocates(tmp_path, monkeypatch):
    from demiflow.execution.contracts import restore_index
    with original_store(tmp_path) as (journal, store, bounds):
        value, *_ = materials(store, bounds)
        monkeypatch.setattr(restore_index, 'restore_index_roots',
            lambda *a, **kw: pytest.fail('projection copied before admission'))
        with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
            gc._Trace(journal, replace(bounds, max_resident_bytes=32768), typed_roots=True).value(value, carrier=MEDIA)


@pytest.mark.parametrize('chunked', [False, True])
def test_actual_driver_work_carriers_and_old_origin_survive_holds_then_final_gc(tmp_path, chunked):
    """Use03's actual carrier producer and16's v2 schema over15's real ledger."""
    from types import SimpleNamespace as NS
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.contracts.restore_index import MEDIA_V2 as V2_MEDIA
    from demiflow.execution.contracts import local_boundary
    with original_store(tmp_path) as (journal, store, bounds):
        _, old_image_ref, state, leaf, _ = materials(store, bounds)
        if chunked:
            from test_module_16_fixtures import chunk, work as make_work, cut, frontier
            original = chunk(input_ref=leaf, encoded_bytes=leaf.size_bytes)
            work = replace(make_work(original), source_split_ids=())
            request = cut(work, chunk_frontiers={original.domain_id:frontier()})
            boundary_value = dict(schema=local_boundary.LOCAL_BOUNDARY_SCHEMA, cut_id=request.cut_id,
                work_id=work.work_id, plan_revision=0, inputs=[], outputs=[], pending_inputs=[], gaps=[], state_ids=[])
            boundary = put(store, local_boundary.encode_local_boundary(boundary_value, bounds=bounds), local_boundary.LOCAL_BOUNDARY_MEDIA)
            contribution = d.CutContribution(request.cut_id, wire.compute_participant_id(work.stage_id, work.partition_id, work_id=work.work_id),
                'boot', (), {'state':state}, {}, (), (), {}, False, schema='demiflow.dataflow_cut_contribution.v6',
                work_id=work.work_id, allocation_id='allocation', assignment_epoch=1, chunk=original, local_boundary_ref=boundary)
            image = d.RecoveryImage(identity(['real-image', chunked]), request, (contribution,), {}, (),
                schema='demiflow.dataflow_recovery_image.v6', completed_work={},resume_work_ids=(work.work_id,),
                material_roots=(leaf, state, boundary), evidence_refs=(), chunk_frontiers=request.chunk_frontiers)
        else:
            work = d.PartitionWork('demiflow.partition_work.v1', identity('real-work'), 'stage', 'p', (), ())
            participant = wire.compute_participant_id(work.stage_id, work.partition_id)
            request = d.CutRequest(identity('real-cut'), 1, 0, 0, (participant,), False,
                schema='demiflow.dataflow_cut_request.v4',work_specs={work.work_id:work},
                work_assignments={work.work_id:('allocation','boot',1)},chunk_frontiers={},handoff_completions={})
            contribution = d.CutContribution(request.cut_id, participant, 'boot', (), {'state':state}, {}, (), (), {}, False,
                schema='demiflow.dataflow_cut_contribution.v4', work_id=work.work_id,allocation_id='allocation',assignment_epoch=1)
            image = d.RecoveryImage(identity(['real-image', chunked]), request, (contribution,), {}, (),
                schema='demiflow.dataflow_recovery_image.v5', completed_work={}, resume_work_ids=(work.work_id,),
                material_roots=(state,), evidence_refs=(), chunk_frontiers={})
        driver = DataflowExecution.__new__(DataflowExecution)
        driver._operator_checkpoint = None
        driver._control_residency = None
        driver._work_restore_refs = {}
        driver._restore_image, driver._bounds, driver._store = image, bounds, store
        driver._physical = NS(checkpoint_storage_bytes=None)
        work_ref = driver._prepare_work_restore(work, None)
        image_ref = put(store, wire.encode_wire(image,type_name='RecoveryImage',bounds=bounds),'application/x-demiflow-recovery-image-v3')
        member = dict(participant_id=contribution.participant_id, work_id=work.work_id, stage_id=work.stage_id,
            partition_id=work.partition_id, work_digest=identity('original-work-digest'), restore_ref=asdict(work_ref),
            phase='parked', origin_commit_id=identity('old-origin'), origin_image_ref=asdict(old_image_ref), prior_assignment_epoch=1)
        value = dict(schema='demiflow.participant_restore_index.v2',run_id='run',action_id='action',
            plan_id=identity('plan'),plan_revision=0,commit_id=image.commit_id,image_ref=asdict(image_ref),members=[member])
        index = put(store, encode_restore_index(value,bounds=bounds), V2_MEDIA)
        expected = {index,image_ref,old_image_ref,work_ref,state,leaf}
        if chunked:expected.add(boundary)
        trace = gc._Trace(journal,bounds,typed_roots=True)
        assert trace.walk(roots=(index,)) == {(r.store_id,r.digest) for r in expected}
        for owner in ('launch','installed'):
            journal.retain_artifact_closure('fence',index,owner=owner,operation_id=identity([owner,chunked]),bounds=bounds)
        journal.release_artifact_closure('fence',index,owner='launch',operation_id=identity(['release-launch',chunked]))
        assert all(journal.artifact_owners(r,limit=8)[0] for r in expected)
        journal.release_artifact_closure('fence',index,owner='installed',operation_id=identity(['release-installed',chunked]))
        store.close()
        result=gc._collect(journal,'fence',bounds=bounds,deadline=time.monotonic()+10)
        assert result['blocked'] is None
        assert all(not (store._objects/r.key).exists() for r in expected)
