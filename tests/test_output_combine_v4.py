"""Real retained trees preserve exact whole prefixes and ordered chunk deltas."""
from dataclasses import asdict, replace
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow import ArtifactRef, PartitionWork
from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import encode_frame, decode_document
from demiflow.execution.contracts.recovery_contract import document
from demiflow.execution.outputs.manifests import build_work_manifest, MANIFEST_MEDIA, PUBLICATION_MEDIA, PUBLICATION_SCHEMA
from demiflow.execution.outputs.combine import combine_prepared_sinks
from demiflow.execution.outputs.terminal_blocks import TerminalBlocks
from demiflow.execution.outputs.replay import PublishedRecordReader
from demiflow.execution.storage.segment_prefix import verify_segment_prefix
from demiflow.execution.storage.segments import SegmentForest, RECORDS_MEDIA, SEGMENTS_MEDIA
from demiflow.execution.storage.reading import read_sink_json
from test_chunk_contract import chunk, work
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_record_materials import record


def whole(pid='partition-1'):
    return PartitionWork('demiflow.partition_work.v1', compute_whole_work_id('action-1', 0, 'stage-1', pid),
                         'stage-1', pid, (), ())


def blocks(store, bounds, pid='partition-1'):
    return TerminalBlocks(SimpleNamespace(store=store, bounds=bounds, check_stop=lambda: None), pid, partitioned=False)


def add(writer, values, bounds):
    for value in values:
        item = replace(record({'id': value}, bounds), sequence=value)
        writer.append(item, encode_frame(item, bounds))


def prepared(writer, w, store, bounds):
    value = build_work_manifest(action_id='action-1', sink_id='sink', work=w,
        partitions=writer.manifest_partitions(), columns=['id'], schema_ref=None,
        non_mapping_values=False, bounds=bounds)
    raw = document(value, bounds.max_control_bytes)
    return store.put(iter((raw,)), max_bytes=len(raw), media_type=MANIFEST_MEDIA)


def publication(value, store, bounds):
    raw = document(dict(schema=PUBLICATION_SCHEMA, sink_id='sink', commit_id='commit-1', manifest=value), bounds.max_control_bytes)
    return store.put(iter((raw,)), max_bytes=len(raw), media_type=PUBLICATION_MEDIA)


def rows(value, store, bounds):
    reader = PublishedRecordReader(dict(manifest=value), store=store, bounds=bounds)
    result = []
    try:
        while True:
            try:
                raw, rid, seq, _ = reader.pop()
            except StopIteration:
                break
            result.append(decode_document(raw, record_id=rid, sequence=seq, bounds=bounds).inline['id'])
    finally:
        reader.close()
    return result


def combine(refs, works, store, bounds, previous=None):
    return combine_prepared_sinks(tuple(refs), sink_id='sink', store=store, bounds=bounds,
                                 expected_work={w.work_id: w for w in works}, confirmed_prefix=previous)


def delta(value, store, bounds):
    return read_sink_json(store, ArtifactRef(**value['delta_ref']), max_bytes=bounds.max_control_bytes, media_type=MANIFEST_MEDIA)


def test_whole_snapshots_use_actual_immutable_prefix_and_only_new_delta(tmp_path):
    with store_fixture(tmp_path) as (_, store, port):
        bounds = port._bounds
        writer = blocks(store, bounds)
        try:
            add(writer, [0, 1, 2], bounds)
            first = combine([prepared(writer, whole(), store, bounds)], [whole()], store, bounds)
            previous = publication(first, store, bounds)
            add(writer, [3, 4], bounds)
            ref = prepared(writer, whole(), store, bounds)
            second = combine([ref, ref], [whole()], store, bounds, previous)
            assert rows(second, store, bounds) == [0, 1, 2, 3, 4]
            assert rows(delta(second, store, bounds), store, bounds) == [3, 4]
            unchanged = combine([ref], [whole()], store, bounds, publication(second, store, bounds))
            assert rows(delta(unchanged, store, bounds), store, bounds) == []
            assert unchanged['partitions'][0]['data_ref'] == second['partitions'][0]['data_ref']
        finally:
            writer.close()


def test_chunk_same_logical_partition_is_ordered_by_authenticated_work_not_completion(tmp_path):
    with store_fixture(tmp_path) as (_, store, port):
        bounds = port._bounds
        refs, works = [], [work(chunk(index)) for index in range(4)]
        for index, w in enumerate(works):
            writer = blocks(store, bounds)
            try:
                add(writer, [] if index == 1 else [index], bounds)
                refs.append(prepared(writer, w, store, bounds))
            finally:
                writer.close()
        first = combine([refs[1], refs[0]], works[:2], store, bounds)
        assert first['total_rows'] == 1 and len(first['partitions']) == 1
        second = combine([refs[3], refs[2]], works[2:], store, bounds, publication(first, store, bounds))
        assert rows(second, store, bounds) == [0, 2, 3]
        assert rows(delta(second, store, bounds), store, bounds) == [2, 3]
        assert second['partitions'][0]['frontier']['chunk']['chunk_ordinal'] == 3
        assert ArtifactRef(**second['partitions'][0]['data_ref']).media_type == SEGMENTS_MEDIA
        with pytest.raises(DataflowError, match='overlapping'):
            combine([refs[1]], [works[1]], store, bounds, publication(first, store, bounds))
        with pytest.raises(DataflowError, match='predecessor'):
            combine([refs[3]], [works[3]], store, bounds, publication(first, store, bounds))


def test_whole_order_is_supplied_ordinal_and_missing_empty_or_conflicting_work_rejects(tmp_path):
    with store_fixture(tmp_path) as (_, store, port):
        bounds = port._bounds
        works = [whole('z-first'), whole('a-second')]
        refs = []
        for index, w in enumerate(works):
            writer = blocks(store, bounds, w.partition_id)
            try:
                add(writer, [index], bounds)
                refs.append(prepared(writer, w, store, bounds))
            finally:
                writer.close()
        value = combine(list(reversed(refs)), works, store, bounds)
        assert rows(value, store, bounds) == [0, 1]
        with pytest.raises(DataflowError, match='exactly cover'):
            combine(refs[:1], works, store, bounds)
        writer = blocks(store, bounds, works[0].partition_id)
        try:
            conflicting = prepared(writer, works[0], store, bounds)
            with pytest.raises(DataflowError, match='conflicting'):
                combine([refs[0], conflicting], works[:1], store, bounds)
        finally:
            writer.close()


def test_partial_boundary_is_sliced_without_repeating_old_records(tmp_path):
    with store_fixture(tmp_path) as (_, store, port):
        bounds = port._bounds
        refs = []
        for values in ([0, 1], [0, 1, 2, 3]):
            writer = blocks(store, bounds)
            try:
                add(writer, values, bounds)
                refs.append(prepared(writer, whole(), store, bounds))
            finally:
                writer.close()
        first = combine(refs[:1], [whole()], store, bounds)
        second = combine(refs[1:], [whole()], store, bounds, publication(first, store, bounds))
        assert rows(delta(second, store, bounds), store, bounds) == [2, 3]
        wrong = blocks(store, bounds)
        try:
            add(wrong, [9, 1, 2, 3], bounds)
            with pytest.raises(DataflowError, match='confirmed records'):
                combine([prepared(wrong, whole(), store, bounds)], [whole()], store, bounds,
                        publication(first, store, bounds))
        finally:
            wrong.close()


def test_prefix_compares_subtree_digests_without_scanning_historical_leaves(tmp_path, monkeypatch):
    with store_fixture(tmp_path) as (_, store, port):
        bounds = port._bounds
        forest = SegmentForest(store, bounds)
        for index in range(64):
            raw = str(index).encode()
            forest.append(store.put(iter((raw,)), max_bytes=len(raw), media_type=RECORDS_MEDIA), rows=1)
        previous, previous_bytes = forest.seal(), forest.bytes
        forest.append(store.put(iter((b'new',)), max_bytes=3, media_type=RECORDS_MEDIA), rows=1)
        current = forest.seal()
        read = store.read
        observed = []
        def checked(ref, **kwargs):
            assert ref.media_type == SEGMENTS_MEDIA, 'Old data bodies must never be reread for prefix proof'
            observed.append(ref)
            return read(ref, **kwargs)
        monkeypatch.setattr(store, 'read', checked)
        verify_segment_prefix(store, previous, current, bounds, previous_rows=64,
            previous_bytes=previous_bytes, current_rows=65, current_bytes=forest.bytes,
            compare_boundary=lambda *args: pytest.fail('Identical subtrees need no row decoding'))
        assert len(observed) < 12


@pytest.mark.parametrize('extension', [[], [2]])
def test_reblocked_prefix_requires_every_original_record_and_identity(tmp_path, extension):
    with store_fixture(tmp_path) as (_, store, port):
        bounds = port._bounds
        old, current, wrong = (blocks(store, bounds) for _ in range(3))
        try:
            for value in (0, 1):
                add(old, [value], bounds)
                old.flush()
            previous = publication(combine([prepared(old, whole(), store, bounds)],
                                           [whole()], store, bounds), store, bounds)
            add(current, [0, 1] + extension, bounds)
            result = combine([prepared(current, whole(), store, bounds)], [whole()], store, bounds, previous)
            assert rows(result, store, bounds) == [0, 1] + extension
            assert rows(delta(result, store, bounds), store, bounds) == extension
            # Same output values with a changed original sequence are also
            # forbidden; reblocking proves complete records, not row counts.
            add(wrong, [0], bounds)
            changed = replace(record({'id': 1}, bounds), sequence=99)
            wrong.append(changed, encode_frame(changed, bounds))
            add(wrong, extension, bounds)
            with pytest.raises(DataflowError, match='confirmed records'):
                combine([prepared(wrong, whole(), store, bounds)], [whole()], store, bounds, previous)
        finally:
            old.close()
            current.close()
            wrong.close()


@pytest.mark.parametrize('native', [False, True])
def test_arrow_delta_preserves_native_batches_and_per_work_record_lineage(tmp_path, native):
    import pyarrow as pa
    from demiflow.execution.storage.record_schema import RecordSchemas
    from demiflow.execution.outputs.arrow_rows import pack_result
    from demiflow.execution.outputs.sinks import publication_blocks
    with store_fixture(tmp_path) as (_, store, port):
        bounds = port._bounds
        refs = []
        schema = pa.schema([('id', pa.int64())])
        schema_ref = RecordSchemas(store=store, bounds=bounds).put(schema)
        works = [whole(), whole()] if native else [work(chunk(0)), work(chunk(1))]
        for index, w in enumerate(works):
            writer = blocks(store, bounds)
            values = [0, 1] if index == 0 else ([0, 1, 2, 3] if native else [2, 3])
            batch = pa.RecordBatch.from_arrays([pa.array(values)], schema=schema)
            if not native:
                positions = pa.RecordBatch.from_arrays([pa.array([0, 0]), pa.array(values), pa.array(values)],
                    names=['fragment_id', 'row_offset', 'row_id'])
                batch = pack_result(batch, positions, source_id='source', split_id='split', version=1,
                                    occurrence='node', sequence=0, bounds=bounds)
            try:
                writer.append_arrow_batch(batch)
                value = build_work_manifest(action_id='action-1', sink_id='sink', work=w,
                    partitions=writer.manifest_partitions(), columns=['id'], schema_ref=schema_ref,
                    non_mapping_values=False, bounds=bounds)
                raw = document(value, bounds.max_control_bytes)
                refs.append(store.put(iter((raw,)), max_bytes=len(raw), media_type=MANIFEST_MEDIA))
            finally:
                writer.close()
        first = combine(refs[:1], works[:1], store, bounds)
        second = combine(refs[1:], works[1:], store, bounds, publication(first, store, bounds))
        changed = delta(second, store, bounds)
        if native:
            batches = publication_blocks(changed, store=store, bounds=bounds, batch_rows=2,
                publication_workspace=False, publication_metadata=False, fixed_scan_batches=True)
            assert [item for batch in batches for item in batch['id'].to_pylist()] == [2, 3]
        else:
            assert rows(second, store, bounds) == [0, 1, 2, 3]
            assert rows(changed, store, bounds) == [2, 3]
