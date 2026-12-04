"""Owner composition tests; real codec/store paths and explicit limits of proof.

Run in the fixed actual-owner assembly. The storage test uses real14/15 but
does not claim13 ACK authentication. The prefix case retains13's original real
12 fixture, inputs, 1MiB budget and assertions; wrappers only measure/check.
"""
from dataclasses import asdict, replace
import json
import tracemalloc

import pytest

from demiflow.execution.contracts import dataflow as d, dataflow_codec as wire
from demiflow.execution.contracts import recovery_member_origin as origin, restore_index as index
from demiflow.execution.contracts.control_json import control_document_decode_bound
from demiflow.execution.contracts.recovery_contract import identity, document


def test_real_five_row_prefix_decode_matches_proof_and_rejects_one_byte_short(tmp_path, monkeypatch, record_property):
    from test_module_13_memory_retirement import test_two_retired_w1_members_and_partial_third_keep_one_original_prefix
    decode = wire.decode_wire
    observations = []

    def checked(raw, *, type_name, bounds, **kwargs):
        value = decode(raw, type_name=type_name, bounds=bounds, **kwargs)
        if type_name != 'DrainedDomainOutput':
            return value
        proof = wire.wire_decode_format_bound(value, type_name=type_name, bounds=bounds)
        assert proof == control_document_decode_bound(raw, bounds=bounds)
        assert bounds.max_resident_bytes == 1 << 20
        assert proof['load_peak_bytes'] <= bounds.max_resident_bytes
        tracemalloc.start(); tracemalloc.reset_peak()
        try:
            second = decode(raw, type_name=type_name, bounds=bounds, resident_bytes=proof['load_peak_bytes'])
            _, actual = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        assert second == value and actual <= proof['load_peak_bytes']
        with pytest.raises(d.DataflowError, match='BUDGET_EXCEEDED'):
            decode(raw, type_name=type_name, bounds=bounds, resident_bytes=proof['load_peak_bytes']-1)
        changed = json.loads(raw)
        member = next(iter(changed['payload']['terminal_prefix']['member_proofs'].values()))
        member['terminal_binding']['boot_id'] = 'changed-birth'
        with pytest.raises(d.DataflowError): decode(document(changed), type_name=type_name, bounds=bounds)
        observations.append(dict(proof, traced_allocation_peak=actual))
        return value

    # 13 now reads the real ACK through StateArtifacts and the document port.
    # Keep that actual cold decode under its reduced, live-owner window; the
    # separate raw-parser probe still uses the original 1MiB fixture grant.
    decode_document = wire.decode_wire_document
    def checked_document(frame, *, type_name, bounds):
        value = decode_document(frame, type_name=type_name, bounds=bounds)
        if type_name == 'DrainedDomainOutput':
            assert bounds.max_resident_bytes <= 1 << 20
            assert checked(document(frame), type_name=type_name,
                           bounds=replace(bounds,max_resident_bytes=1 << 20)) == value
        return value
    monkeypatch.setattr(wire, 'decode_wire_document', checked_document)
    test_two_retired_w1_members_and_partial_third_keep_one_original_prefix(tmp_path, monkeypatch)
    assert observations
    record_property('prefix_decode_proof', json.dumps(observations))


def test_real_origin_index_storage_hold_gc_and_cold_decode(tmp_path):
    from test_module_14_contract_followthrough import original_store
    from test_module_14_restore_roots import materials
    from test_module_14_closure_decisions import put, hold, release, trace, collect, reopen
    with original_store(tmp_path) as (journal, store, bounds):
        _, old_image, state, leaf, business = materials(store, bounds)
        work = d.PartitionWork('demiflow.partition_work.v1', wire.compute_whole_work_id('action', 0, 'stage', 'p'),
            'stage', 'p', (), ())
        participant = wire.compute_participant_id(work.stage_id, work.partition_id)
        c = d.CutContribution(identity('original-cut'), participant, 'boot', (), {'state': state}, {}, (), (), {}, False,
            schema='demiflow.dataflow_cut_contribution.v4', work_id=work.work_id, allocation_id='allocation', assignment_epoch=1)
        value = dict(schema=origin.SCHEMA, run_id='run', action_id='action', plan_id=identity('plan'), plan_revision=0,
            origin_commit_id=identity(['run', 'action', 1]), origin_sequence=1, origin_cut_id=c.cut_id,
            origin_image_digest=old_image.digest, participant_id=participant, work=work, assignment_epoch=1, contribution=c)
        origin_ref = put(store, origin.encode_recovery_member_origin(value, bounds=bounds), origin.MEDIA)
        restore = put(store, wire.encode_wire(c, type_name='CutContribution', bounds=bounds), 'application/x-demiflow-cut-contribution-v4')
        current_doc = json.loads(b''.join(store.read(old_image, max_bytes=old_image.size_bytes)))
        current_doc['payload']['commit_id'] = identity(['run', 'action', 2])
        current = put(store, current_doc, old_image.media_type)
        member = dict(participant_id=participant, work_id=work.work_id, stage_id=work.stage_id, partition_id=work.partition_id,
            work_digest=wire.wire_digest(work, 'PartitionWork', bounds), restore_ref=asdict(restore), phase='parked',
            origin_commit_id=value['origin_commit_id'], origin_image_ref=asdict(origin_ref), prior_assignment_epoch=1)
        doc = dict(schema=index.SCHEMA, run_id='run', action_id='action', plan_id=value['plan_id'], plan_revision=0,
            commit_id=current_doc['payload']['commit_id'], image_ref=asdict(current), members=[member])
        raw = index.encode_restore_index(doc, bounds=bounds)
        root = put(store, raw, index.MEDIA)
        binding = index.restore_index_binding(doc, index_ref=root, bounds=bounds)
        assert hold(journal, old_image, 'old-storage', bounds).present
        assert hold(journal, root, 'current-storage', bounds).present
        charged = journal.storage_usage()
        assert hold(journal, root, 'current-storage', bounds).present and journal.storage_usage() == charged
        release(journal, old_image, 'old-storage')
        reached = trace(journal, root, bounds)
        assert reached == {(r.store_id, r.digest) for r in (root, current, origin_ref, restore, state, leaf)}
        collect(journal, store, bounds)
        assert not (store._objects / old_image.key).exists() and not (store._objects / business.key).exists()
        journal, cold = reopen(journal, store, bounds)
        try:
            assert trace(journal, root, bounds) == reached
            actual = b''.join(cold.read(origin_ref, max_bytes=origin_ref.size_bytes))
            assert origin.decode_recovery_member_origin(actual, bounds=bounds)['contribution'] == c
            actual = b''.join(cold.read(root, max_bytes=root.size_bytes))
            assert index.decode_restore_index(actual, binding=binding, bounds=bounds)['members'][0]['origin_image_ref'] == asdict(origin_ref)
            release(journal, root, 'current-storage')
        finally:
            collect(journal, cold, bounds)
        assert journal.storage_usage() == 0


def test_thirteen_alternating_members_with_real_origin_provider_and_its_storage_fixture(tmp_path):
    # The original13 fixture has an explicit fake store/ACK context; this proves
    # real13/16 projection selection, not actual ACK/GC success.
    from test_module_13_origin_contract import test_alternating_members_have_constant_evidence_and_cold_restore_after_old_image_gc
    test_alternating_members_have_constant_evidence_and_cold_restore_after_old_image_gc(tmp_path, origin)
