"""Typed closure roles and reuse keep the original physical authority."""
from dataclasses import asdict
import json
from pathlib import Path

import pytest

import demiflow
from demiflow.execution.contracts.errors import UnprovenGC
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.storage.gc import _Trace, artifact_object_version, hold_artifact_versions
from demiflow.execution.storage.objects import RunArtifactStore
from test_runtime_v3_artifact_accounting import store_fixture


@pytest.fixture(autouse=True)
def imported_tree():
    assert Path(demiflow.__file__).resolve().is_relative_to(Path(__file__).resolve().parents[1])


def put(store, raw, media='application/octet-stream'):
    return store.put(iter([raw]), max_bytes=max(1, len(raw)), media_type=media)


def test_evidence_authenticates_bytes_without_promoting_audit_references(tmp_path):
    with store_fixture(tmp_path) as (run, store, _):
        child = put(store, b'audit-only')
        evidence = put(store, json.dumps(asdict(child)).encode(), 'application/json')
        trace = _Trace(run.journal, store._bounds, typed_roots=True)
        assert trace.walk(roots=(), evidence_roots=(evidence,)) == {(evidence.store_id, evidence.digest)}
        assert trace.ref_roles[(evidence.store_id, evidence.key, evidence.media_type)] == 'evidence'
        # A later semantic material edge cannot inherit the weaker audit role.
        with pytest.raises(UnprovenGC, match='Unknown generic JSON'):
            trace.walk(roots=(evidence,))
        store.close()


def test_complete_proof_skips_bytes_only_with_same_immutable_object(tmp_path, monkeypatch):
    with store_fixture(tmp_path) as (run, store, _):
        root = put(store, b'original immutable bytes')
        proof = dict(closure_id=identity('closure'), revision=1, root=root, role='material',
                     closure_schema='typed-artifact-closure-v1', member_count=1,
                     members_digest=identity([root.digest]), max_depth=0,
                     object_version=artifact_object_version(run.journal, store._bounds, root))
        trace = _Trace(run.journal, store._bounds, typed_roots=True)
        with monkeypatch.context() as patch:
            patch.setattr(RunArtifactStore, 'read', lambda *a, **kw: pytest.fail('reused complete bytes were read again'))
            assert trace.walk(roots=(root,), reuse_verified=lambda ref, role: proof) == {(root.store_id, root.digest)}
        assert len(trace.reused_closures) == 1
        proof['revision'] = 9
        assert trace.reused_closures[0]['revision'] == 1
        replacement = store._objects / 'replacement'
        replacement.write_bytes(b'original immutable bytes')
        replacement.replace(store._objects / root.key)
        with pytest.raises(UnprovenGC, match='object version has changed'):
            _Trace(run.journal, store._bounds, typed_roots=True).walk(roots=(root,), reuse_verified=lambda *a: proof)
        with pytest.raises(UnprovenGC, match='restricted'):
            _Trace(run.journal, store._bounds).walk(roots=(root,), reuse_verified=lambda *a: proof)
        store.close()


def test_untyped_business_dictionary_is_not_a_material_root(tmp_path):
    with store_fixture(tmp_path) as (run, store, _):
        ref = put(store, b'only a business value')
        trace = _Trace(run.journal, store._bounds, typed_roots=True)
        with pytest.raises(UnprovenGC, match='Unknown typed root'):
            trace.value(asdict(ref))
        assert not trace.refs
        store.close()


def test_verified_versions_hold_actual_object_lock_through_registration(tmp_path):
    import time
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.storage.lease import ObjectFileLease
    with store_fixture(tmp_path) as (run, store, _):
        ref = put(store, b'bytes verified once')
        trace = _Trace(run.journal, store._bounds, typed_roots=True)
        trace.walk(roots=(ref,))
        assert trace.max_depth == 0
        version = trace.object_versions[(ref.store_id, ref.key, ref.media_type)]
        assert version == artifact_object_version(run.journal, store._bounds, ref)
        with hold_artifact_versions(run.journal, store._bounds, ((ref, version),), deadline=time.monotonic() + 5):
            with pytest.raises(DataflowError, match='live physical lease'):
                ObjectFileLease(path=store._objects / ref.key, expected_size=ref.size_bytes, exclusive=True)
        lease = ObjectFileLease(path=store._objects / ref.key, expected_size=ref.size_bytes, exclusive=True)
        lease.close()
        store.close()


def test_original_state_tags_preserve_refs_and_ignore_business_lookalikes(tmp_path):
    from demiflow.execution.contracts import state_codec
    with store_fixture(tmp_path) as (run, store, _):
        actual = put(store, b'actual typed material')
        business = put(store, b'only mentioned by a user value')
        state = {'material': actual, 'business': asdict(business),
                 'text': json.dumps(asdict(business)), 'data_b64': 'not-a-reference'}
        raw = state_codec.dumps(state, max_bytes=store._bounds.max_state_bytes)
        root = put(store, raw, 'application/x-demiflow-kernel-image-v3')
        trace = _Trace(run.journal, store._bounds, typed_roots=True)
        assert trace.walk(roots=(root,)) == {(root.store_id, root.digest), (actual.store_id, actual.digest)}
        assert trace.max_depth == 1
        store.close()


def test_original_aggregate_state_projection_keeps_its_material(tmp_path):
    from demiflow.execution.contracts import state_codec
    from demiflow.execution.contracts.dataflow import AggregateState
    with store_fixture(tmp_path) as (run, store, _):
        actual = put(store, b'original aggregate material')
        raw = state_codec.dumps(AggregateState('count', '1', actual, 7),
                                max_bytes=store._bounds.max_state_bytes)
        root = put(store, raw, 'application/x-demiflow-kernel-image-v3')
        trace = _Trace(run.journal, store._bounds, typed_roots=True)
        assert trace.walk(roots=(root,)) == {(root.store_id, root.digest), (actual.store_id, actual.digest)}
        store.close()
