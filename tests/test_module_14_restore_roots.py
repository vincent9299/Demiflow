"""Restore index roots use16's closed grammar and15's original ownership."""
from dataclasses import asdict, replace
import json
import time

import pytest

from demiflow.execution.contracts import dataflow as d, dataflow_codec as wire, state_codec
from demiflow.execution.contracts.restore_index import MEDIA, encode_restore_index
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
def test_unresolved_work_carrier_never_becomes_opaque_success(tmp_path, media):
    """Fail closed until16 provides the original typed work-carrier root grammar."""
    with original_store(tmp_path) as (journal, store, bounds):
        value, *_ = materials(store, bounds)
        state = put(store, b'original work carrier', media)
        value['members'][0]['restore_ref'] = asdict(state)
        ref = put(store, encode_restore_index(value, bounds=bounds), MEDIA)
        with pytest.raises(UnprovenGC, match='Unknown artifact carrier'):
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
