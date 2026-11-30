from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.outputs.terminal_blocks import TerminalBlocks
from demiflow.execution.storage.block_capture import capture_record_blocks, restore_record_blocks
from demiflow.execution.storage.segments import RecordBlocks, block_chunks
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_c import bounds, make


def test_capture_is_read_write_free_and_saved_forest_ignores_later_business_mutation(tmp_path, monkeypatch):
    with store_fixture(tmp_path) as (_, store, _):
        limits = bounds(max_state_bytes=1024 * 1024)
        services = SimpleNamespace(store=store, bounds=limits)
        live = TerminalBlocks(services, 'p', partitioned=False)
        live.retain_columns(['n'])
        live.append(make('Record'), b'{"n":1}\n')
        live.flush()
        with monkeypatch.context() as patch:
            def no_io(*args, **kwargs):
                pytest.fail('capture performed material I/O')
            patch.setattr(store, 'put', no_io)
            patch.setattr(store, 'read', no_io)
            capture = capture_record_blocks(live, bounds=limits)
            saved = restore_record_blocks(capture, services=services, frame_call=None, blocks_type=TerminalBlocks)
        live.columns.append('later')
        live.append(make('Record'), b'{"n":2}\n')
        live.flush()
        live.close()
        assert capture.rows == saved.rows == 1 and saved.columns == ['n']
        assert live.rows == 2
        manifest = saved.manifest_partitions()
        assert manifest[0]['rows'] == 1
        assert b''.join(block_chunks(store, ArtifactRef(**manifest[0]['data_ref']), limits)) == b'{"n":1}\n'
        assert capture.forests[0].sealed is None  # Saver never mutates capture.
        saved.close()


def test_unsealed_tail_is_pending_and_never_forced_to_flush(tmp_path, monkeypatch):
    with store_fixture(tmp_path) as (_, store, _):
        limits = bounds(max_state_bytes=1024 * 1024)
        live = RecordBlocks(store, limits, 'p', check_stop=None)
        live.append(make('Record'), b'row\n')
        with monkeypatch.context() as patch:
            patch.setattr(live, 'flush', lambda: pytest.fail('capture forced a synchronous flush'))
            with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
                capture_record_blocks(live, bounds=limits)
        assert live.rows == 1 and live._tail_rows == 1
        live.close()


def test_declared_empty_blocks_and_original_memory_budget_survive_capture(tmp_path):
    from demiflow.execution.contracts.dataflow import TERMINAL_WORKSPACE
    with store_fixture(tmp_path) as (_, store, _):
        limits = bounds(max_state_bytes=1024 * 1024)
        services = SimpleNamespace(store=store, bounds=limits)
        budget = {'schema': TERMINAL_WORKSPACE, 'resident_bytes': 64 * 1024}
        live = TerminalBlocks(services, 'p', declaration=('a' * 64, 3), budget=budget)
        budget['resident_bytes'] *= 2
        capture = capture_record_blocks(live, bounds=limits)
        restored = restore_record_blocks(capture, services=services, frame_call=None, blocks_type=TerminalBlocks)
        assert restored._workspace_limit == 64 * 1024 and len(restored.blocks) == 3
        assert [part['rows'] for part in restored.manifest_partitions()] == [0, 0, 0]
        assert live.rows == 0 and all(f._sealed is None for _, f in live.blocks.values())
        restored.close()
        live.close()
