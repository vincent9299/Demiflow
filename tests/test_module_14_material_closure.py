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


def test_readonly_trace_borrows_same_journal_without_new_connections_or_writer(tmp_path, monkeypatch):
    from contextlib import closing
    from demiflow.execution.journal.run_journal import RunJournal
    from demiflow.execution.storage.objects import readonly_run_store
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    with store_fixture(tmp_path) as (run, store, _):
        root = put(store, b'original immutable bytes')
        original_protocol = run.journal.dataflow_gc_protocol()
        def forbidden(*args, **kwargs):
            pytest.fail('Existing run reader created a separate journal/connection')
        with monkeypatch.context() as patch:
            patch.setattr(RunJournal, '__init__', forbidden)
            patch.setattr(RunJournal, '_open_reader', forbidden)
            with closing(readonly_run_store(run.directory, store_id=root.store_id,
                    bounds=store._bounds, journal=run.journal)) as reader:
                assert reader._readonly and reader._journal is None
                assert b''.join(reader.read(root, max_bytes=root.size_bytes)) == b'original immutable bytes'
                with pytest.raises(DataflowError):
                    reader.put(iter((b'new',)), max_bytes=3, media_type='application/octet-stream')
            trace = _Trace(run.journal, store._bounds, typed_roots=True)
            assert trace.walk(roots=(root,)) == {(root.store_id, root.digest)}
            with pytest.raises(DataflowError, match='same original run journal'):
                readonly_run_store(tmp_path/'another-run', store_id=root.store_id,
                                   bounds=store._bounds, journal=run.journal)
        assert run.journal.dataflow_gc_protocol() == original_protocol
        store.close()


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


def test_legacy_finite_carrier_uses_actual_record_frames_with_targets(tmp_path):
    from dataclasses import replace
    from demiflow.execution.contracts.record_codec import frame_parts
    from demiflow.execution.storage.segments import FINITE_RECORDS_MEDIA
    from test_runtime_v3_x import make_record
    with store_fixture(tmp_path) as (run, store, _):
        material = put(store, b'original finite material')
        business = put(store, b'ordinary finite value')
        row = replace(make_record({'business': asdict(business)}), material_refs=(material,))
        _, parts = frame_parts(row, store._bounds, target='p0')
        try:
            root = store.put(parts, max_bytes=store._bounds.max_control_bytes,
                             media_type=FINITE_RECORDS_MEDIA)
        finally:
            parts.close()
        trace = _Trace(run.journal, store._bounds, typed_roots=True)
        assert trace.walk(roots=(root,)) == {(ref.store_id, ref.digest) for ref in (root, material)}
        store.close()


def test_original_record_frame_leaf_roundtrips_segment_index(tmp_path):
    from dataclasses import replace
    from demiflow.execution.contracts.record_codec import frame_parts, RECORD_FRAMES_MEDIA_TYPE
    from demiflow.execution.storage.segments import SegmentForest, block_totals
    from test_runtime_v3_x import make_record
    with store_fixture(tmp_path) as (run, store, _):
        material = put(store, b'original source material')
        row = replace(make_record({'id': 1}), material_refs=(material,))
        _, parts = frame_parts(row, store._bounds)
        try:
            leaf = store.put(parts, max_bytes=store._bounds.max_control_bytes,
                             media_type=RECORD_FRAMES_MEDIA_TYPE)
        finally:
            parts.close()
        forest = SegmentForest(store, store._bounds)
        forest.append(leaf, rows=1)
        root = forest.seal()
        assert block_totals(store, root, store._bounds) == (1, leaf.size_bytes)
        assert _Trace(run.journal, store._bounds, typed_roots=True).walk(roots=(root,)) == {
            (ref.store_id, ref.digest) for ref in (root, leaf, material)}
        store.close()


def test_journal_state_audit_stays_opaque_until_original_prepared_role(tmp_path):
    from demiflow.execution.contracts import state_codec
    from demiflow.execution.storage.state_artifacts import StateArtifacts
    with store_fixture(tmp_path) as (run, store, _):
        actual = put(store, b'original prepared material')
        business = put(store, b'not a declared state reference')
        state = state_codec.dumps({'actual': actual, 'business': asdict(business)},
                                  max_bytes=store._bounds.max_state_bytes)
        reference = StateArtifacts(run).put('checkpoint', json.loads(state))
        trace = _Trace(run.journal, store._bounds, typed_roots=True)
        trace._journal_root({'role': 'state', 'reference': reference}, recovery=True)
        assert trace.walk(roots=()) == set()
        trace._journal_root({'role': 'prepared_state', 'reference': reference})
        assert trace.walk(roots=()) == {(actual.store_id, actual.digest)}
        with pytest.raises(UnprovenGC, match='disagree on content size'):
            trace._journal_root({'role': 'prepared_state',
                                 'reference': {**reference, 'bytes': reference['bytes'] + 1}})
        store.close()


def test_journal_projection_rejects_business_rows_and_authenticates_audit_bytes(tmp_path):
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    from demiflow.execution.storage.state_artifacts import StateArtifacts
    with store_fixture(tmp_path) as (run, store, _):
        reference = StateArtifacts(run).put('checkpoint', {'untyped': 'audit-only'})
        trace = _Trace(run.journal, store._bounds, typed_roots=True)
        with pytest.raises(UnprovenGC, match='semantic projection'):
            trace._journal_root(json.dumps(reference))
        with pytest.raises(UnprovenGC, match='Unknown journal root role'):
            trace._journal_root({'role': 'state', 'reference': reference})
        path = run.directory / reference['path']
        path.write_bytes(b'x' * reference['bytes'])
        with pytest.raises(RecoveryContractError, match='checksum'):
            trace._journal_root({'role': 'state', 'reference': reference}, recovery=True)
        assert not trace.refs and not trace._native_state_roles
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


def test_terminal_index_closure_uses_original_closed_index_validation(tmp_path):
    from demiflow.execution.contracts.record_codec import encode_frame, _encode_payload
    from demiflow.execution.contracts.dataflow import ArtifactRef, Record
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.storage.segments import SegmentForest, RECORDS_MEDIA, SEGMENTS_MEDIA
    with store_fixture(tmp_path) as (run, store, _):
        forest = SegmentForest(store, store._bounds)
        leaves = []
        for sequence in range(2):
            row = {'n': sequence}
            size = len(_encode_payload(row, max_bytes=store._bounds.max_row_bytes))
            record = Record(identity(['row', sequence]), {}, None, row, size, sequence)
            leaf = put(store, encode_frame(record, store._bounds), RECORDS_MEDIA)
            leaves.append(leaf)
            forest.append(leaf, rows=1)
        internal = ArtifactRef(**forest.roots[0]['ref'])
        root = forest.seal()
        trace = _Trace(run.journal, store._bounds, typed_roots=True)
        assert trace.walk(roots=(root,)) == {(r.store_id, r.digest) for r in (*leaves, internal, root)}
        node = json.loads(b''.join(store.read(root, max_bytes=root.size_bytes)))
        node['rows'] += 1
        corrupt = put(store, json.dumps(node).encode(), SEGMENTS_MEDIA)
        with pytest.raises(DataflowError, match='child totals'):
            _Trace(run.journal, store._bounds, typed_roots=True).walk(roots=(corrupt,))
        store.close()


def test_packed_state_records_version_after_one_complete_original_read(tmp_path, monkeypatch):
    from demiflow.execution.contracts import state_codec
    with store_fixture(tmp_path) as (run, store, _):
        child = put(store, b'packed state dependency')
        raw = state_codec._MAGIC + b'2\n'
        for index in range(2):
            image = state_codec.dumps({'ref': child}, max_bytes=store._bounds.max_state_bytes)
            raw += state_codec._header(str(index), 'p', image)[1] + image + b'\n'
        root = put(store, raw, state_codec.PACK_MEDIA)
        read = RunArtifactStore._read
        calls = []
        def counted(self, ref, **options):
            calls.append(ref)
            yield from read(self, ref, **options)
        monkeypatch.setattr(RunArtifactStore, '_read', counted)
        trace = _Trace(run.journal, store._bounds, typed_roots=True)
        assert trace.walk(roots=(root,)) == {(r.store_id, r.digest) for r in (child, root)}
        assert trace.object_versions[(root.store_id, root.key, root.media_type)] is not None
        assert calls.count(root) == 1
        store.close()


def test_original_finite_saver_descriptor_follows_only_its_verified_record_index(tmp_path):
    from dataclasses import replace
    from types import SimpleNamespace
    from demiflow.execution.contracts.record_codec import encode_frame
    from demiflow.execution.exchange.segments import seal_finite_blocks
    from demiflow.execution.storage.segments import RecordBlocks
    from demiflow.execution.storage.block_capture import capture_record_blocks, restore_record_blocks
    from test_runtime_v3_x import make_record
    with store_fixture(tmp_path) as (run, store, _):
        material = put(store, b'original finite body')
        business = put(store, b'ordinary reference-like field')
        record = replace(make_record({'business': asdict(business)}), material_refs=(material,))
        blocks = RecordBlocks(store, store._bounds, 'p', check_stop=None, partitioned=False)
        try:
            blocks.append(record, encode_frame(record, store._bounds))
            frozen = capture_record_blocks(blocks, bounds=store._bounds)
            try:
                saved = restore_record_blocks(frozen,
                    services=SimpleNamespace(store=store, bounds=store._bounds), frame_call=None,
                    blocks_type=RecordBlocks)
                try:
                    ref, count = seal_finite_blocks(saved)
                    value = dict(ref=asdict(ref), count=count, bytes=frozen.size)
                finally:
                    saved.close()
            finally:
                frozen.close()
        finally:
            blocks.close()
        descriptor = put(store, json.dumps(value).encode(), 'application/json')
        reachable = _Trace(run.journal, store._bounds, typed_roots=True).walk(roots=(descriptor,))
        assert {(r.store_id, r.digest) for r in (descriptor, ref, material)} <= reachable
        assert (business.store_id, business.digest) not in reachable
        for field, bad in [('count', True), ('count', -1), ('count', 2**63),
                           ('bytes', asdict(business)), ('bytes', '0')]:
            changed = dict(value, **{field: bad})
            root = put(store, json.dumps(changed).encode(), 'application/json')
            trace = _Trace(run.journal, store._bounds, typed_roots=True)
            with pytest.raises(UnprovenGC, match='Finite spool descriptor'):
                trace.walk(roots=(root,))
            assert tuple(trace.refs.values()) == (root,)
        root = put(store, json.dumps(dict(value, ref=asdict(business))).encode(), 'application/json')
        with pytest.raises(UnprovenGC, match='record/index root'):
            _Trace(run.journal, store._bounds, typed_roots=True).walk(roots=(root,))
        store.close()


@pytest.mark.parametrize('media', ['application/x-demiflow-record-v1', 'application/x-demiflow-record-v3'])
@pytest.mark.parametrize('encoding', ['document', 'frame'])
def test_original_single_record_media_projects_only_closed_envelope_material(tmp_path, media, encoding):
    from dataclasses import replace
    from demiflow.execution.contracts.record_codec import encode_document, encode_record
    from test_runtime_v3_x import make_record
    with store_fixture(tmp_path) as (run, store, _):
        material = put(store, b'original single record material')
        business = put(store, b'ordinary single record value')
        row = replace(make_record({'business': asdict(business)}), material_refs=(material,))
        encoder = encode_document if encoding == 'document' else encode_record
        root = put(store, encoder(row, store._bounds), media)
        assert _Trace(run.journal, store._bounds, typed_roots=True).walk(roots=(root,)) == {
            (ref.store_id, ref.digest) for ref in (root, material)}
        store.close()


@pytest.mark.parametrize('carrier', ['legacy_sink', 'legacy_frontier', 'untyped_state'])
def test_unknown_old_carrier_cannot_complete_by_guessing_business_material(tmp_path, carrier):
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    with store_fixture(tmp_path) as (run, store, _):
        business = put(store, b'ordinary business reference, never declared material')
        shape = dict(business=asdict(business), text=json.dumps(asdict(business)))
        if carrier == 'legacy_sink':
            value = dict(schema='demiflow.dataflow_sink_publication.v3', metadata=shape)
            media = 'application/x-demiflow-sink-publication-v3'
        elif carrier == 'legacy_frontier':
            value = dict(schema='demiflow.worker-frontier.v3', metrics=shape)
            media = 'application/json'
        else:
            value, media = [shape], 'application/x-demiflow-kernel-image-v3'
        root = put(store, json.dumps(value).encode(), media)
        trace = _Trace(run.journal, store._bounds, typed_roots=True)
        # v3 is now a declared 16-owned format; malformed fields are rejected
        # by that closed validator rather than by 14's unknown-carrier gate.
        rejected = DataflowError if carrier == 'legacy_frontier' else UnprovenGC
        with pytest.raises(rejected) as invalid:
            trace.walk(roots=(root,))
        if carrier == 'legacy_frontier':
            assert invalid.value.code == 'INVALID_CONTRACT'
            assert 'unknown original v3 writer field family' in str(invalid.value)
        assert tuple(trace.refs.values()) == (root,)
        operation = identity(['unproven-old-carrier', carrier])
        message = ('unknown original v3 writer field family' if carrier == 'legacy_frontier'
                   else 'Cannot verify the original typed closure')
        with pytest.raises(DataflowError, match=message) as failure:
            run.journal.retain_artifact_closure(run.fence, root, owner='original-material-owner',
                operation_id=operation, bounds=store._bounds)
        if carrier == 'legacy_frontier':
            assert failure.value.code == 'INVALID_CONTRACT'
        else:
            assert isinstance(failure.value.__cause__, UnprovenGC)
        with run.journal._connection() as db:
            from demiflow.execution.journal.artifact_closures import complete
            assert not complete(db, operation)
        assert (store._objects / business.key).is_file()
        store.close()


@pytest.mark.parametrize('form', ['flat', 'partitioned', 'combined', 'publication'])
def test_original_output_manifest_forms_hold_only_owner_projected_materials(tmp_path, form):
    from dataclasses import replace
    from demiflow.execution.contracts.record_codec import encode_frame
    from demiflow.execution.storage.segments import RECORDS_MEDIA
    from test_runtime_v3_x import make_record
    with store_fixture(tmp_path) as (run, store, _):
        material = put(store, b'original output material')
        business = put(store, b'ordinary scalar output value')
        row = replace(make_record({'business': asdict(business)}), material_refs=(material,))
        leaf = put(store, encode_frame(row, store._bounds), RECORDS_MEDIA)
        scalar = {'business': asdict(business)}
        part = dict(partition_id='p', rows=1, bytes=leaf.size_bytes, data_ref=asdict(leaf))
        media = 'application/x-demiflow-sink-manifest-v3'
        if form in ('flat', 'partitioned'):
            value = dict(schema='demiflow.dataflow_sink_manifest.v3', sink_id='sink',
                partition_id='p', rows=1, bytes=leaf.size_bytes, columns=None, scalar=scalar)
            value.update(data_ref=asdict(leaf)) if form == 'flat' else value.update(partitions=[part])
        else:
            value = dict(schema='demiflow.dataflow_sink_combined.v3', sink_id='sink',
                partitions=[dict(part, scalar=scalar)], total_rows=1, total_bytes=leaf.size_bytes, columns=None)
            if form == 'publication':
                media = 'application/x-demiflow-sink-publication-v3'
                value = dict(schema='demiflow.dataflow_sink_publication.v3', sink_id='sink',
                    commit_id='original-commit', manifest=value)
        root = put(store, json.dumps(value).encode(), media)
        expected = {(ref.store_id, ref.digest) for ref in (root, leaf, material)}
        assert _Trace(run.journal, store._bounds, typed_roots=True).walk(roots=(root,)) == expected
        operation = identity(['old-output-material-hold', form])
        run.journal.retain_artifact_closure(run.fence, root, owner='original-output-owner',
            operation_id=operation, bounds=store._bounds)
        with run.journal._connection() as db:
            from demiflow.execution.journal.artifact_closures import complete
            assert complete(db, operation)
            assert set(db.execute('SELECT store_id,digest FROM runtime_artifact_closure_members '
                                  'WHERE operation_id=?', (operation,))) == expected
        store.close()
