"""Independent deltas use original RecordBlocks and preserve duplicate Records."""
import json
import time

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.operator_checkpoint import decode_operator_segment, operator_segment_id
from demiflow.execution.storage.gc import journal_material_closure_members
from demiflow.execution.storage.operator_records import OperatorRecordWriter, OperatorRecords, inspect_operator_records
from test_checkpoint_plan_storage import prepared
from test_runtime_v3_d import make_record


def read_segment(store, ref, bounds):
    return decode_operator_segment(json.loads(b''.join(store.read(ref,
        max_bytes=bounds.max_control_bytes))), bounds=bounds)


def test_new_delta_preserves_originals_without_retaining_previous_segment(tmp_path):
    with prepared(tmp_path, data.range(3)) as (execution, _):
        store, bounds = execution._store, execution._bounds
        original = make_record(71, {'answer': 'original-agent-answer'}, bounds)
        references = []
        for positions in [(0, 2), (3,)]:
            writer = OperatorRecordWriter(store, bounds=bounds, partition_id='p', check_stop=lambda: None)
            try:
                for position in positions:
                    writer.append(position, original)
                ref = writer.seal(unit_id='a'*64, output_port='out')
                assert writer.seal(unit_id='a'*64, output_port='out') == ref
                segment = read_segment(store, ref, bounds)
                assert segment['positions'] == positions
                assert ref.digest == operator_segment_id(segment, bounds=bounds)
                records = OperatorRecords(store, ArtifactRef(**segment['records_ref']), bounds=bounds)
                assert list(records) == [original] * len(positions)
                assert records.retained_bytes == 0
                assert inspect_operator_records(store, ArtifactRef(**segment['records_ref']),
                    bounds=bounds, expected_rows=len(positions)) == len(positions)
                with pytest.raises(DataflowError, match='count'):
                    inspect_operator_records(store, ArtifactRef(**segment['records_ref']),
                        bounds=bounds, expected_rows=len(positions) + 1)
                references.append(ref)
            finally:
                writer.close()
        closures = [set(journal_material_closure_members(execution._action.context.journal,
            bounds, [ref], deadline=time.monotonic()+20)) for ref in references]
        assert references[0] not in closures[1]
        assert not closures[0].intersection(closures[1])


def test_output_writer_failure_keeps_physical_close_retryable(tmp_path, monkeypatch):
    with prepared(tmp_path, data.range(2)) as (execution, _):
        writer = OperatorRecordWriter(execution._store, bounds=execution._bounds,
                                      partition_id='p', check_stop=lambda: None)
        writer.append(9, make_record(0, {'x': 1}, execution._bounds))
        with pytest.raises(DataflowError, match='strictly advance'):
            writer.append(9, make_record(1, {'x': 2}, execution._bounds))
        close = writer.blocks.close
        with monkeypatch.context() as patch:
            patch.setattr(writer.blocks, 'close', lambda: (_ for _ in ()).throw(OSError('scratch close failed')))
            with pytest.raises(OSError, match='scratch close failed'):
                writer.close()
            assert not writer.closed and writer.blocks.has_open_tail
        writer.close()
        assert writer.closed and not writer.blocks.has_open_tail


@pytest.mark.parametrize('sparse', [False, True])
def test_inline_segment_eliminates_metadata_publication_and_keeps_sparse_fallback(tmp_path, monkeypatch, sparse):
    from demiflow.execution.contracts.operator_checkpoint import operator_segment_positions, SEGMENT_MEDIA_TYPES
    with prepared(tmp_path, data.range(2)) as (execution, _):
        store, bounds = execution._store, execution._bounds
        publish, written = store._publish_staged, []
        def observe(operation, staging, reference, **kwargs):
            written.append(reference)
            return publish(operation, staging, reference, **kwargs)
        monkeypatch.setattr(store, '_publish_staged', observe)
        writer = OperatorRecordWriter(store, bounds=bounds, partition_id='p', check_stop=lambda: None)
        records = [make_record(41, {'original': index}, bounds) for index in range(2)]
        try:
            for position, record in zip((10, 15) if sparse else (10, 11), records):
                writer.append(position, record)
            segment = writer.seal_inline(unit_id='a'*64, output_port='out')
            assert len(written) == 1 and written[0].media_type not in SEGMENT_MEDIA_TYPES
            if sparse:
                assert segment is None
                segment = read_segment(store, writer.seal(unit_id='a'*64, output_port='out'), bounds)
                assert len(written) == 2 and tuple(operator_segment_positions(segment)) == (10, 15)
            else:
                assert tuple(operator_segment_positions(segment)) == (10, 11)
                assert writer.seal_inline(unit_id='a'*64, output_port='out') == segment
                assert len(written) == 1
            assert list(OperatorRecords(store, ArtifactRef(**segment['records_ref']), bounds=bounds,
                expected_rows=2)) == records
        finally:
            writer.close()


def test_single_block_keeps_exact_positions_without_a_separate_index_publication(tmp_path, monkeypatch):
    from demiflow.execution.contracts.operator_checkpoint import DIRECT_SEGMENT_MEDIA
    from demiflow.execution.storage.segments import SEGMENTS_MEDIA
    with prepared(tmp_path, data.range(2)) as (execution, _):
        store, bounds = execution._store, execution._bounds
        original, writes = store._publish_staged, []
        def observed(operation, staging, ref, **kwargs):
            writes.append(ref.media_type)
            return original(operation, staging, ref, **kwargs)
        monkeypatch.setattr(store, '_publish_staged', observed)
        writer = OperatorRecordWriter(store, bounds=bounds, partition_id='p', check_stop=lambda: None)
        try:
            for position in (10, 15):
                writer.append(position, make_record(41, {'answer': str(position)}, bounds))
            reference = writer.seal(unit_id='a'*64, output_port='out')
            segment = read_segment(store, reference, bounds)
            assert reference.media_type == DIRECT_SEGMENT_MEDIA
            assert segment['positions'] == (10, 15)
            assert SEGMENTS_MEDIA not in writes
            assert len(writes) == 2
        finally:
            writer.close()


@pytest.mark.parametrize('expected', [1, 3])
def test_direct_block_checks_the_whole_original_count_before_exposing_replay(tmp_path, expected):
    with prepared(tmp_path, data.range(2)) as (execution, _):
        store, bounds = execution._store, execution._bounds
        writer = OperatorRecordWriter(store, bounds=bounds, partition_id='p', check_stop=lambda: None)
        try:
            for position in range(2):
                writer.append(position, make_record(41, {'answer': str(position)}, bounds))
            segment = read_segment(store, writer.seal(unit_id='a'*64, output_port='out'), bounds)
            records = OperatorRecords(store, ArtifactRef(**segment['records_ref']), bounds=bounds,
                                      expected_rows=expected)
            with pytest.raises(DataflowError, match='exceeds|shorter'):
                next(records)
            assert records.retained_bytes == 0
        finally:
            writer.close()


@pytest.mark.parametrize('expected', [1, 3])
def test_inline_replay_checks_actual_count_even_with_a_matching_descriptor_identity(tmp_path, expected):
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.execution.contracts.operator_checkpoint import INLINE_DESCRIPTOR_SCHEMA
    from demiflow.execution.exchange.operator_replay import OperatorReplay
    with prepared(tmp_path, data.range(2)) as (execution, _):
        store, bounds = execution._store, execution._bounds
        writer = OperatorRecordWriter(store, bounds=bounds, partition_id='p', check_stop=lambda: None)
        try:
            for position in range(2):
                writer.append(position, make_record(41, {'answer': str(position)}, bounds))
            segment = thaw_json(writer.seal_inline(unit_id='a'*64, output_port='out'))
            segment['position_range'][1] = expected
            descriptor = dict(schema=INLINE_DESCRIPTOR_SCHEMA, position_range=segment['position_range'],
                segment_id=operator_segment_id(segment, bounds=bounds), material=segment['records_ref'],
                selection=[[0, expected]], coverage=[[0, expected]], route_start=0)
            stream = dict(producer_unit_id='a'*64, edge_id='edge', output_port='out',
                target_partition='p', route_epoch=0)
            replay = OperatorReplay(descriptor, stream=stream, represented=[], store=store, bounds=bounds)
            with pytest.raises(DataflowError, match='exceeds|shorter'):
                next(replay)
            assert replay.retained_bytes == 0
        finally:
            writer.close()
