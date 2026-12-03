"""Recovery verifies the same complete finite and buffered material it will install."""
from copy import deepcopy
from dataclasses import replace
import json

import pytest

from demiflow.execution.contracts.dataflow import CutRequest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.exchange import dataflow_channels as channels
from demiflow.execution.exchange.segments import finite_buffer, seal_finite_blocks
from demiflow.execution.storage.segments import RecordBlocks, block_totals
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_x import make_record
from test_whole_channel_completion import _channel, _services, _put, _read


@pytest.mark.parametrize('mutation', ['producer', 'count', 'sequence', 'extra', 'size'])
def test_restored_buffer_rejects_a_rehashed_but_false_manifest(tmp_path, mutation):
    with store_fixture(tmp_path) as (_, store, _):
        spec = _channel('buffered', 'p', 'c')
        state = channels.open_channels((spec,), services=_services(store))
        state.restore_channel(spec.channel_id, dict(state.snapshot_document(spec.channel_id), sequence_next=1))
        record = make_record({'original': 1}, sequence=0)
        state.enqueue(spec.channel_id, 0, channels.encode_record(record, bounds=store._bounds))
        cut = CutRequest(identity('original-cut'), 1, 1, spec.route_epoch, ('participant',), False)
        refs = channels.snapshot_channels(state, cut=cut, store=store)
        restored = channels.restore_channels((spec,), refs, services=_services(store))
        assert restored.buffer_items(spec.channel_id) == state.buffer_items(spec.channel_id)
        saved = json.loads(_read(store, refs[spec.channel_id]))
        segment = channels._ref_from_doc(saved['buffer_segment'])
        manifest = json.loads(_read(store, segment))
        if mutation == 'producer':
            manifest['producer_partitions'] = ['foreign']
        elif mutation == 'count':
            manifest['count'] += 1
        elif mutation == 'sequence':
            manifest['sequence_end'] += 1
        elif mutation == 'extra':
            manifest['unverified_authority'] = True
        else:
            saved['buffer_bytes'] += 1
            saved['resident_bytes'] += 1
        # Both artifacts are valid, content-addressed store objects. Merely
        # checking their digests cannot establish the declared range/member facts.
        from dataclasses import asdict
        saved['buffer_segment'] = asdict(_put(store, manifest, segment.media_type))
        corrupt = _put(store, saved, refs[spec.channel_id].media_type)
        with pytest.raises(DataflowError):
            channels.restore_channels((spec,), {spec.channel_id: corrupt}, services=_services(store))


def test_multiple_channel_documents_share_the_original_metadata_limit(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        specs = (_channel('first', 'p', 'c'), _channel('second', 'p', 'c'))
        state = channels.open_channels(specs, services=_services(store))
        cut = CutRequest(identity('original-cut'), 1, 1, specs[0].route_epoch, ('participant',), False)
        refs = channels.snapshot_channels(state, cut=cut, store=store)
        services = _services(store)
        services.bounds = replace(store._bounds, max_control_bytes=max(ref.size_bytes for ref in refs.values()) + 1)
        with pytest.raises(DataflowError):
            channels.restore_channels(specs, refs, services=services)


def test_finite_spool_is_the_original_single_unpartitioned_forest(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        spec = _channel('finite', 'p', 'c', mode='finite_sealed')
        buffers = {}
        kwargs = dict(store=store, bounds=store._bounds, assignment=None, check_stop=lambda: None,
                      partition='p', frame_call=None, coalesce_allowed=None)
        stream = finite_buffer(buffers, spec, **kwargs)
        assert finite_buffer(buffers, spec, **kwargs) is stream
        root, rows = seal_finite_blocks(stream)
        assert rows == 0 and block_totals(store, root, store._bounds) == (None, 0)
        stream.close()
        for invalid in (replace(spec, mode='durable_incremental'), replace(spec, producer_partitions=('other',))):
            with pytest.raises(DataflowError):
                finite_buffer(buffers, invalid, **kwargs)


def test_multiple_finite_partitions_cannot_be_silently_truncated(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        stream = RecordBlocks(store, store._bounds, 'p', check_stop=lambda: None, partitioned=True)
        # Use the real forest builders: this is a foreign partitioned carrier,
        # which must be rejected before any one root is selected as the scope.
        from demiflow.execution.contracts.dataflow import BlockPartition
        stream._block(BlockPartition(identity('partition-owner'), 0, 2))
        stream._block(BlockPartition(identity('partition-owner'), 1, 2))
        try:
            with pytest.raises(DataflowError, match='exactly one'):
                seal_finite_blocks(stream)
        finally:
            stream.close()


def test_chunk_completion_binds_only_original_domain_channel_and_reliable_root(tmp_path):
    from demiflow.execution.contracts.dataflow import PartitionWork, SourceCursor, WorkChunk, WorkCompletion
    from demiflow.execution.contracts.dataflow_codec import compute_chunk_work_id, compute_participant_id, compute_physical_digest
    from demiflow.execution.contracts.record_codec import encode_frame, RECORD_FRAMES_MEDIA_TYPE
    from demiflow.execution.storage.segments import SegmentForest
    from test_chunk_contract import policy
    from test_chunk_cut_contract import cut
    from test_runtime_v3_c import make
    from test_whole_channel_completion import _physical, _stage

    with store_fixture(tmp_path) as (_, store, _):
        spec = _channel('chunk-output', 'p', 'c')
        physical = _physical(store, (), spec)
        source = _stage('source')
        split = make('SourceSplit', split_id='b' * 64, source_id=source.occurrences[0])
        cp = policy(occurrences=tuple(occ for stage in (*physical.stages, source) for occ in stage.occurrences),
                    handoff_mode='durable_incremental', max_chunk_spill_bytes=1 << 20)
        spec = replace(spec, chunk_domain_id=cp.domain_id, storage_bytes=0)
        physical = replace(physical, schema='demiflow.physical_dataflow.v7', stages=(*physical.stages, source),
            exchanges=(spec,), splits=(split,), chunk_policies={cp.domain_id: cp}, checkpoint_storage_bytes=1 << 20)
        physical = replace(physical, plan_id=compute_physical_digest(physical))
        record = make_record({'value': 1})
        raw = encode_frame(record, store._bounds)
        blocks = RecordBlocks(store, store._bounds, 'p', check_stop=lambda: None, partitioned=False)
        blocks.append(record, raw)
        root, _ = seal_finite_blocks(blocks)
        blocks.close()
        start = SourceCursor(split.split_id, {'next': 0}, 0, False, None, ())
        chunk = WorkChunk('demiflow.work_chunk.v1', cp.domain_id, 0, 0, root, start,
            replace(start, offset={'next': 1}, next_sequence=1), 1, len(raw), False)
        work_id = compute_chunk_work_id('action', 1, 'stage-p', 'p', cp.domain_id, 0, 0)
        work = PartitionWork('demiflow.partition_work.v1', work_id, 'stage-p', 'p', (), (root,), chunk)
        output = dict(kind='chunk_output', root_ref=root, rows=1, encoded_bytes=len(raw),
                      domain_id=cp.domain_id, split_ordinal=0, chunk_ordinal=0)
        completion = WorkCompletion('demiflow.work_completion.v1', 'run', 'action', 1, 'fence',
            physical.plan_id, 1, work.stage_id, work.partition_id, work_id,
            compute_participant_id(work.stage_id, work.partition_id, work_id=work_id),
            'allocation', 'boot', 1, (), {}, {spec.channel_id: output}, (), (), {}, 'chunk_exhausted', chunk)
        request = cut(work, plan_revision=1, route_epoch=spec.route_epoch)
        kwargs = dict(cut=request, physical=physical, store=store, bounds=store._bounds)
        assert channels.bind_completion_channels(completion, **kwargs) == {}
        for changed in (replace(completion, channels={}),
                        replace(completion, channels={spec.channel_id: dict(output, rows=2)}),
                        replace(completion, assignment_epoch=2)):
            with pytest.raises(DataflowError):
                channels.bind_completion_channels(changed, **kwargs)
