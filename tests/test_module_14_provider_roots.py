"""Actual provider carriers feed storage's typed closure without business roots."""
from dataclasses import asdict, replace
import json

import pytest

from demiflow.execution.contracts.dataflow import ProducerCompletion
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.exchange import dataflow_channels as channels
from demiflow.execution.storage.gc import _Trace
from test_module_14_material_closure import put
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_c import make
from test_runtime_v3_x import make_record
from test_whole_channel_completion import _channel


def test_published_segment_and_seal_follow_only_declared_record_material(tmp_path):
    with store_fixture(tmp_path) as (run, store, _):
        actual = put(store, b'original record material')
        business = put(store, b'ordinary business reference lookalike')
        record = replace(make_record({'business': asdict(business)}), material_refs=(actual,))
        segment = channels.publish_segment((channels.encode_record(record, bounds=store._bounds),),
            spec=_channel('original', 'p', 'c'), store=store, operation_id=identity('typed-segment'))
        seal = channels.seal_scope('original-scope',
            (ProducerCompletion('p', 2, 'succeeded', 0, segment),), store=store)
        trace = _Trace(run.journal, store._bounds, typed_roots=True)
        assert trace.walk(roots=(seal,)) == {(ref.store_id, ref.digest) for ref in (seal, segment, actual)}
        assert trace.max_depth == 2
        store.close()


def test_physical_wire_carrier_uses_original_declared_fields_only(tmp_path):
    from demiflow.execution.contracts import dataflow_codec as wire
    with store_fixture(tmp_path) as (run, store, _):
        actual = put(store, b'original sealed material')
        business = put(store, b'ordinary business wire value')
        source = make('SourceSnapshot', immutable_identity=asdict(business), manifest_ref=actual)
        physical = make('PhysicalDataflow', sources=(source,), constants_ref=actual)
        frame = json.loads(wire.encode_wire(physical, type_name='PhysicalDataflow', bounds=store._bounds))
        trace = _Trace(run.journal, store._bounds, typed_roots=True)
        trace.value(frame)
        assert trace.walk(roots=()) == {(actual.store_id, actual.digest)}
        store.close()


@pytest.mark.parametrize('version', [2, 3])
def test_natural_completion_declares_boundary_without_promoting_evidence(tmp_path, version):
    from demiflow.execution.contracts import dataflow as d, dataflow_codec as wire, local_boundary as local
    from demiflow.execution.exchange.local_capture import persist_completion_boundary
    from test_work_completion_contract import completion, cut_for
    with store_fixture(tmp_path) as (run, store, _):
        old = completion()
        boundary = dict(schema=local.COMPLETED_BOUNDARY_SCHEMA, work_id=old.work_id,
            inputs=[], outputs=[], pending_inputs=[], gaps=[], state_ids=[],
            prefix=dict(inputs=[], outputs=[], output_positions=[]))
        original_work = cut_for(old).work_specs[old.work_id]
        boundary_ref = persist_completion_boundary(work=original_work, store=store, bounds=store._bounds,
            **{name: boundary[name] for name in ('inputs', 'outputs', 'pending_inputs', 'gaps', 'prefix', 'state_ids')})
        value = replace(old, schema=f'demiflow.work_completion.v{version}', boundary_ref=boundary_ref,
                        **({'source_window_usage': ()} if version == 3 else {}))
        raw = wire.encode_wire(value, type_name='WorkCompletion', bounds=store._bounds)
        frame = json.loads(raw)
        assert frame['schema'] == f'demiflow.runtime_wire.v{8 if version == 2 else 9}'
        trace = _Trace(run.journal, store._bounds, typed_roots=True)
        trace.value(frame)
        assert tuple(trace.refs.values()) == (boundary_ref,)
        completion_ref = put(store, raw, d.WORK_COMPLETION_MEDIA)
        assert _Trace(run.journal, store._bounds, typed_roots=True).walk(roots=(completion_ref,)) == {
            (ref.store_id, ref.digest) for ref in (completion_ref, boundary_ref)}
        operation = identity(['natural-completion-boundary-hold', version])
        run.journal.retain_artifact_closure(run.fence, completion_ref, owner='original-completion',
            operation_id=operation, bounds=store._bounds)
        with run.journal._connection() as db:
            from demiflow.execution.journal.artifact_closures import complete
            assert complete(db, operation)
            assert db.execute('SELECT 1 FROM runtime_artifact_closure_members '
                              'WHERE operation_id=? AND store_id=? AND digest=?',
                              (operation, boundary_ref.store_id, boundary_ref.digest)).fetchone()
        cut = cut_for(value)
        local_value = dict(schema=local.LOCAL_BOUNDARY_SCHEMA_V4, cut_id=cut.cut_id,
            work_id=value.work_id, plan_revision=cut.plan_revision, inputs=[], outputs=[],
            pending_inputs=[], gaps=[], state_ids=[], prefix=boundary['prefix'],
            completed_digest=wire.wire_digest(value, 'WorkCompletion', store._bounds))
        local_ref = put(store, local.encode_local_boundary(local_value, bounds=store._bounds),
                        local.LOCAL_BOUNDARY_MEDIA_V4)
        contribution = d.CutContribution(cut.cut_id, value.participant_id, value.boot_id,
            (), {}, {}, (), (), {}, True, schema=d.CUT_CONTRIBUTION_SCHEMA_V7,
            work_id=value.work_id, allocation_id=value.allocation_id,
            assignment_epoch=value.assignment_epoch, completion_ref=completion_ref,
            local_boundary_ref=local_ref)
        image = d.RecoveryImage(identity('original-native-image'), cut, (contribution,), {}, (),
            schema=d.RECOVERY_IMAGE_SCHEMA_V7, completed_work={value.work_id: completion_ref},
            material_roots=(local_ref,), evidence_refs=(completion_ref,))
        image_ref = put(store, wire.encode_wire(image, type_name='RecoveryImage', bounds=store._bounds),
                        'application/json')
        trace = _Trace(run.journal, store._bounds, typed_roots=True)
        assert trace.walk(roots=(image_ref,)) == {
            (ref.store_id, ref.digest) for ref in (image_ref, local_ref, completion_ref)}
        assert trace.ref_roles[(completion_ref.store_id, completion_ref.key, completion_ref.media_type)] == 'evidence'
        store.close()


def test_local_v4_boundary_keeps_only_original_typed_source_material(tmp_path):
    from demiflow.execution.contracts import local_boundary as local
    from test_local_boundary_contract import input_, source, WORK, CUT
    with store_fixture(tmp_path) as (run, store, _):
        lease = put(store, b'original source lease')
        business = put(store, b'opaque offset')
        item = input_(source(), covered=dict(kind='source', through=1, complete=[]))
        item['cursor']['lease_ref'] = asdict(lease)
        item['cursor']['offset'] = asdict(business)
        value = dict(schema=local.LOCAL_BOUNDARY_SCHEMA_V4, cut_id=CUT, work_id=WORK,
            plan_revision=1, inputs=[item], outputs=[], pending_inputs=[], gaps=[], state_ids=['kernel'],
            prefix=dict(inputs=[], outputs=[], output_positions=[]), completed_digest='c' * 64)
        ref = put(store, local.encode_local_boundary(value, bounds=store._bounds), local.LOCAL_BOUNDARY_MEDIA_V4)
        assert _Trace(run.journal, store._bounds, typed_roots=True).walk(roots=(ref,)) == {
            (member.store_id, member.digest) for member in (ref, lease)}
        store.close()


def test_original_literal_source_producer_has_only_its_declared_data_root(tmp_path):
    from demiflow import data
    from demiflow.execution.sources.literal_source import LiteralSourceReference, items_fingerprint, stage_literal
    with store_fixture(tmp_path) as (run, store, _):
        business = put(store, b'ordinary source row reference lookalike')
        source = data.from_items([{'nested': asdict(business)}])._source
        digest, _ = items_fingerprint(source.handle)
        ref = stage_literal(source, LiteralSourceReference(source.handle.row_count, digest, kind='materialized'),
                            source_id=identity(['literal-source', digest]), store=store, bounds=store._bounds)
        trace = _Trace(run.journal, store._bounds, typed_roots=True)
        members = trace.walk(roots=(ref,))
        assert (ref.store_id, ref.digest) in members
        assert (business.store_id, business.digest) not in members
        assert len(members) == 3  # Original manifest, terminal index and record leaf.


def test_original_file_manifest_paths_never_declare_material_roots(tmp_path):
    import pytest
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    with store_fixture(tmp_path) as (run, store, _):
        business = put(store, b'not a source artifact root')
        value = {'files': [dict(path=json.dumps(asdict(business)), size=1,
                                sha256='a' * 64, mtime_ns=1, inode=1)]}
        ref = put(store, json.dumps(value).encode(), 'application/vnd.demiflow.source-manifest.v3')
        trace = _Trace(run.journal, store._bounds, typed_roots=True)
        assert trace.walk(roots=(ref,)) == {(ref.store_id, ref.digest)}
        for invalid in (dict(value, payload=asdict(business)),
                        ['demiflow.kernel-state.v3', ['ref', asdict(business)]]):
            trace = _Trace(run.journal, store._bounds, typed_roots=True)
            with pytest.raises(DataflowError, match='unknown shape'):
                trace.value(invalid, carrier=ref.media_type, store_id=store.store_id)
            assert not trace.refs


def test_worker_frontier_v7_keeps_original_material_with_stopped_source_usage(tmp_path):
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.contracts.record_codec import encode_frame, RECORD_FRAMES_MEDIA_TYPE
    from demiflow.execution.contracts.execution_shares import SourceWindowGrant, SourceWindowUsage, encode_source_window_usage
    from demiflow.execution.contracts.recovery_contract import document
    from test_worker_frontier_materials import frontier
    from demiflow.execution.contracts.dataflow import TransferBlock
    from demiflow.execution.contracts.transport import transfer_document
    with store_fixture(tmp_path) as (run, store, _):
        material = put(store, b'original frontier material')
        business = put(store, b'ordinary frontier row value')
        record = replace(make_record({'business': asdict(business)}), material_refs=(material,))
        frames = put(store, encode_frame(record, store._bounds), RECORD_FRAMES_MEDIA_TYPE)
        usage = (SourceWindowUsage(SourceWindowGrant('3', 2, 128), 1, 64),)
        value = dict(frontier(), schema='demiflow.worker-frontier.v7', metrics={'node': {'rows_output': 1}},
                     source_window_usage=encode_source_window_usage(usage, bounds=store._bounds))
        value['durable_deliveries']['d' * 64] = dict(delivery_id='d' * 64,
            producer_partition='producer', target_partition='consumer', edge_id='e' * 64, route_epoch=1,
            block=transfer_document(TransferBlock('demiflow.transfer_block.v1', 'b' * 64, 1,
                frames.size_bytes, frames, None), bounds=store._bounds),
            first_route_sequence=2, last_route_sequence=2)
        root = put(store, document(value), 'application/json')
        assert _Trace(run.journal, store._bounds, typed_roots=True).walk(roots=(root,)) == {
            (r.store_id, r.digest) for r in (root, frames, material)}
        for changed in (dict(value, source_window_usage=None), dict(value, metrics={'node': asdict(business)})):
            invalid = put(store, document(changed), 'application/json')
            with pytest.raises(DataflowError):
                _Trace(run.journal, store._bounds, typed_roots=True).walk(roots=(invalid,))
        store.close()


def test_chunk_completion_v3_keeps_original_chunk_roots_without_inventing_whole_boundary(tmp_path):
    from demiflow.execution.contracts import dataflow as d, dataflow_codec as wire
    from demiflow.execution.contracts.execution_shares import SourceWindowGrant, SourceWindowUsage
    from test_chunk_contract import chunk, done
    with store_fixture(tmp_path) as (run, store, _):
        material = put(store, b'original chunk input')
        value = done(chunk(input_ref=material), schema=d.WORK_COMPLETION_SCHEMA_V3,
            source_window_usage=(SourceWindowUsage(SourceWindowGrant('1', 2, 128), 2, 64),))
        assert value.boundary_ref is None
        raw = wire.encode_wire(value, type_name='WorkCompletion', bounds=store._bounds)
        assert json.loads(raw)['schema'] == 'demiflow.runtime_wire.v9'
        root = put(store, raw, d.WORK_COMPLETION_MEDIA)
        assert _Trace(run.journal, store._bounds, typed_roots=True).walk(roots=(root,)) == {
            (r.store_id, r.digest) for r in (root, material)}
        generic = put(store, raw, 'application/json')
        assert _Trace(run.journal, store._bounds, typed_roots=True).walk(roots=(generic,)) == {
            (r.store_id, r.digest) for r in (generic, material)}
        store.close()
