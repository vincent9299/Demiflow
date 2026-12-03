"""The original finite-drain API restores only the projected current work."""
import copy

import pytest

from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.chunk_snapshot import capture_input, persist_input
from test_chunk_input import drain_all
from test_chunk_snapshot_material import actual_peer_input, setup_input
from test_chunk_snapshot_material import advance_to_first_record, handle_for
from test_runtime_v3_artifact_accounting import store_fixture


@pytest.mark.parametrize('count', [0, 1, 4])
def test_durable_cursor_roundtrip_keeps_empty_single_and_partial_inputs(tmp_path, count):
    from demiflow.execution.contracts.dataflow import clone_record
    from demiflow.execution.contracts.dataflow_codec import RECORDS_MEDIA
    from demiflow.execution.contracts.record_codec import encode_frame
    from demiflow.execution.storage.segments import SegmentForest
    from test_runtime_v3_record_materials import record
    with store_fixture(tmp_path) as (_, store, _):
        forest = SegmentForest(store=store, bounds=store._bounds)
        for index in range(count):
            row = clone_record(record({'id': index}, store._bounds), sequence=7+index)
            raw = encode_frame(row, store._bounds)
            leaf = store.put(iter((raw,)), max_bytes=len(raw), media_type=RECORDS_MEDIA)
            forest.append(leaf, rows=1)
        ref = forest.seal()
        first = setup_input((ref,), store=store, bounds=store._bounds, mode='durable_incremental')
        first._finite_input.adopt_chunk(first.services.work)
        if count:
            advance_to_first_record(first)
        saved = first._finite_input.snapshot()
        before = [row.inline['id'] for row in first.records]
        first._finite_input.close()
        second = setup_input((ref,), store=store, bounds=store._bounds, mode='durable_incremental')
        try:
            second._finite_input.restore(saved)
            assert second._finite_input.snapshot() == saved
            with pytest.raises(DataflowError, match='live input owner'):
                second._finite_input.restore(saved)
            drain_all(second._finite_input)
            assert before + [row.inline['id'] for row in second.records] == list(range(count))
            assert not first._finished_inputs and not second._finished_inputs
        finally:
            second._finite_input.close()


@pytest.mark.parametrize('format', ['records', 'buffer_views', 'record_frames'])
def test_live_cursor_is_not_recovery_authority_and_saved_cursor_keeps_real_prefix(tmp_path, format):
    with store_fixture(tmp_path) as (_, store, _), actual_peer_input(format) as values:
        runner, producer, receiver, block, route = values
        drain = runner._finite_input
        drain.adopt_chunk(runner.services.work)
        cursor = drain.snapshot()
        assert cursor['schema'] == 'demiflow.chunk-input-cursor.v1'
        assert cursor['work_id'] == runner.services.work.work_id
        assert cursor['member_index'] == cursor['frame_position'] == 0
        assert drain._chunk._borrowed is None  # A snapshot description does not read the body.
        other = setup_input(runner.services.work.input_refs, bounds=runner.bounds, peer=receiver)
        with pytest.raises(DataflowError, match='reliable current-work roots'):
            other._finite_input.restore(cursor)
        assert other._finite_input._chunk is None
        key = (runner.services.work.work_id, 3, route['edge_id'], producer.endpoint.identity)
        runner.e._transport_inputs[key] = (route, producer.endpoint, True)
        advance_to_first_record(runner)
        held = capture_input(drain._chunk, capture_roots=[])
        try:
            saved = persist_input(held, handle=handle_for(runner, store))['input_cursor']
            refs = tuple(ArtifactRef(**ref) for ref in saved['input_refs'])
            restored = setup_input(refs, store=store, bounds=runner.bounds)
            restored._finite_input.restore(saved)
            try:
                assert restored._finite_input.snapshot() == saved
                assert restored._finite_input._chunk._stream is None
                drain_all(restored._finite_input)
                assert [row.inline['id'] for row in restored.records] == [1, 2]
                assert [row.sequence for row in restored.records] == [11, 12]
                assert not restored._finished_inputs
            finally:
                restored._finite_input.close()
                restored.records.clear()
            for name, value in (('work_id', 'a'*64), ('input_refs', []),
                    ('member_index', True), ('member_index', 2**63),
                    ('frame_position', -1), ('frame_position', True), ('frame_position', 2**63)):
                bad = copy.deepcopy(saved)
                bad[name] = value
                candidate = setup_input(refs, store=store, bounds=runner.bounds)
                with pytest.raises(DataflowError):
                    candidate._finite_input.restore(bad)
                assert candidate._finite_input._chunk is None
                assert not candidate._finite_input._states
        finally:
            held.close()
            drain.close()
            runner.records.clear()
