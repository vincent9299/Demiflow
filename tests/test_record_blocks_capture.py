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
        live.retain_columns([*live.columns, 'later'])
        live.append(make('Record'), b'{"n":2}\n')
        live.flush()
        live.close()
        assert capture.rows == saved.rows == 1 and saved.columns == ('n',)
        assert live.rows == 2
        manifest = saved.manifest_partitions()
        assert manifest[0]['rows'] == 1
        assert b''.join(block_chunks(store, ArtifactRef(**manifest[0]['data_ref']), limits)) == b'{"n":1}\n'
        assert capture.forests[0].sealed is None  # Saver never mutates capture.
        saved.close()


def test_complete_unsealed_tail_is_fixed_without_io_and_survives_real_business_close(tmp_path, monkeypatch):
    with store_fixture(tmp_path) as (_, store, _):
        limits = bounds(max_state_bytes=1024 * 1024)
        live = RecordBlocks(store, limits, 'p', check_stop=None)
        live.append(make('Record'), b'row\n')
        file = live._tail._file
        fd = file.fd
        with monkeypatch.context() as patch:
            no_io = lambda *args, **kwargs: pytest.fail('capture performed I/O')
            patch.setattr(live, 'flush', no_io)
            patch.setattr(file, 'read_at', no_io)
            patch.setattr(file, 'write_at', no_io)
            patch.setattr(store, 'put', no_io)
            capture = capture_record_blocks(live, bounds=limits)
        assert live.rows == 1 and live._tail_rows == 1
        live.append(make('Record'), b'later\n')
        assert live._tail.tell() == 10
        services = SimpleNamespace(store=store, bounds=limits)
        saved = restore_record_blocks(capture, services=services, frame_call=None, blocks_type=RecordBlocks)
        # Prefix reading uses pread, never the business cursor, and protects
        # the original staged FD even after business stops using its stream.
        assert saved._tail.read() == b'row\n'
        assert live._tail.tell() == 10
        live.close()
        assert file.fd == fd
        saved._tail.seek(0)
        key = saved.prepare_blocks()[0]
        _, ref, rows, size = saved.seal_block(key)
        assert rows == 1 and size == 4
        assert b''.join(block_chunks(store, ref, limits)) == b'row\n'
        saved.close()
        assert file.fd == fd  # Saving is not the candidate release receipt.
        capture.close()
        assert file.fd is None


def test_mid_append_capture_is_pending_and_prefix_cannot_be_overwritten(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        limits = bounds(max_state_bytes=1024 * 1024)
        live = RecordBlocks(store, limits, 'p', check_stop=None)
        live.append(make('Record'), b'row\n')
        live._pending_resident = 1
        with pytest.raises(DataflowError, match='append boundary'):
            capture_record_blocks(live, bounds=limits)
        live._pending_resident = 0
        capture = capture_record_blocks(live, bounds=limits)
        live._tail.seek(0)
        with pytest.raises(DataflowError, match='immutable captured prefix'):
            live._tail.write(b'bad\n')
        capture.close()
        live.close()


def test_normal_record_append_rotates_at_the_same_passive_tail_bound(tmp_path):
    from dataclasses import replace
    from demiflow.execution.storage.block_capture import record_tail_storage_bound
    from demiflow.execution.contracts.record_codec import encode_frame, row_bytes
    with store_fixture(tmp_path) as (_, store, _):
        limits = bounds(max_row_bytes=4096, max_control_bytes=4096, max_batch_bytes=4096,
                        max_resident_bytes=65536, max_state_bytes=65536, max_spill_bytes=512*1024)
        live = RecordBlocks(store, limits, 'p', check_stop=None)
        expected = []
        for i in range(16):
            value = {'n': i, 'padding': 'x'*3000}
            record = replace(make('Record'), inline=value,
                encoded_bytes=row_bytes(value, max_bytes=limits.max_row_bytes), sequence=i)
            raw = encode_frame(record, limits)
            expected.append(raw)
            live.append(record, raw)
            assert live._tail_bytes <= record_tail_storage_bound(bounds=limits)
        assert sum(forest.rows for _, forest in live.blocks.values()) > 0
        capture = capture_record_blocks(live, bounds=limits)
        saved = restore_record_blocks(capture, services=SimpleNamespace(store=store, bounds=limits),
                                      frame_call=None, blocks_type=RecordBlocks)
        live.close()
        key = saved.prepare_blocks()[0]
        _, ref, rows, _ = saved.seal_block(key)
        assert rows == 16 and b''.join(block_chunks(store, ref, limits)) == b''.join(expected)
        saved.close()
        capture.close()


def test_last_prefix_close_keeps_fd_until_the_actual_pread_returns(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    with store_fixture(tmp_path) as (_, store, _):
        limits = bounds(max_state_bytes=1024 * 1024)
        live = RecordBlocks(store, limits, 'p', check_stop=None)
        live.append(make('Record'), b'row\n')
        capture = capture_record_blocks(live, bounds=limits)
        file = live._tail._file
        entered, leave = Event(), Event()
        read_at = file.read_at
        def blocked(*args):
            entered.set()
            assert leave.wait(2)
            return read_at(*args)
        monkeypatch.setattr(file, 'read_at', blocked)
        with ThreadPoolExecutor(max_workers=1) as pool:
            read = pool.submit(capture.tail.prefix.read)
            try:
                assert entered.wait(1)
                live.close()
                capture.close()
                assert file.fd is not None
            finally:
                leave.set()
            assert read.result(timeout=2) == b'row\n'
        assert file.fd is None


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
