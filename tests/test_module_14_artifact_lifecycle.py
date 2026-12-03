"""Real artifact ownership survives partial writes and failed cleanup."""
from copy import deepcopy
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

import demiflow
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.storage.reading import read_plan_artifact, read_sealed_chunks
from demiflow.execution.storage.segments import RecordBlocks, SegmentForest, RECORDS_MEDIA, block_chunks
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_c import bounds, make


@pytest.fixture(autouse=True)
def imported_tree():
    assert Path(demiflow.__file__).resolve().is_relative_to(Path(__file__).resolve().parents[1])


def test_failed_index_carry_preserves_readable_forest(tmp_path, monkeypatch):
    with store_fixture(tmp_path) as (_, store, _):
        forest = SegmentForest(store, bounds())
        for raw in (b'a\n', b'b\n', b'c\n'):
            forest.append(store.put(iter([raw]), max_bytes=len(raw), media_type=RECORDS_MEDIA), rows=1)
        old_root = forest.seal()
        before = deepcopy(forest.roots), forest.rows, forest.bytes, forest._sealed
        leaf = store.put(iter([b'd\n']), max_bytes=2, media_type=RECORDS_MEDIA)
        original = forest._put
        calls = 0
        def fail_second(children):
            nonlocal calls
            calls += 1
            if calls == 2:
                raise OSError('index write failed')
            return original(children)
        with monkeypatch.context() as patch:
            patch.setattr(forest, '_put', fail_second)
            with pytest.raises(OSError, match='index write'):
                forest.append(leaf, rows=1)
        assert (forest.roots, forest.rows, forest.bytes, forest._sealed) == before
        assert b''.join(block_chunks(store, old_root, bounds())) == b'a\nb\nc\n'
        forest.append(leaf, rows=1)
        assert b''.join(block_chunks(store, forest.seal(), bounds())) == b'a\nb\nc\nd\n'
        store.close()


def test_cache_close_failure_still_releases_writer(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        lease = store._writer_lease
        def fail():
            raise RuntimeError('cache close failed')
        store._arrow_payload_cache = SimpleNamespace(close=fail)
        with pytest.raises(RuntimeError, match='cache close'):
            store.close()
        assert store._writer_closed and store._writer_lease is None
        assert not store._writer_slot and store.open_file_slots == 0
        assert lease.fd is None
        with pytest.raises(DataflowError):
            store.put(iter([b'x']), max_bytes=1, media_type=RECORDS_MEDIA)


def test_unknown_tail_settlement_cannot_duplicate_leaf_or_open_next_tail(tmp_path, monkeypatch):
    from test_runtime_v3_artifact_accounting import consumed
    from demiflow.execution.storage.staging import recover_staging
    with store_fixture(tmp_path) as (_, store, port):
        blocks = RecordBlocks(store, bounds(), 'p', check_stop=None, reconcile_tail=True)
        blocks.append(make('Record'), b'row\n')
        original = port.artifact
        def unknown(command):
            if command.kind == 'release_staging':
                raise RuntimeError('settlement response unknown')
            return original(command)
        monkeypatch.setattr(port, 'artifact', unknown)
        with pytest.raises(RuntimeError, match='settlement'):
            blocks.flush()
        assert blocks._tail_appended
        with pytest.raises(DataflowError, match='staging recovery'):
            blocks.flush()
        with pytest.raises(DataflowError, match='staging recovery'):
            blocks.append(make('Record'), b'next\n')
        forest = blocks.blocks[blocks._tail_key][1]
        assert (forest.rows, forest.bytes) == (1, 4)
        before = consumed(port._action.context)
        # Control is still unavailable: cancellation must perform no RPC.
        blocks.close()
        assert consumed(port._action.context) == before
        monkeypatch.setattr(port, 'artifact', original)
        recover_staging(port._action, bounds=store._bounds)
        assert consumed(port._action.context) < before
        assert b''.join(block_chunks(store, forest.seal(), bounds())) == b'row\n'
        store.close()


def test_partial_frame_is_never_published_or_reused(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        blocks = RecordBlocks(store, bounds(), 'p', check_stop=None)
        def broken():
            yield b'part'
            raise RuntimeError('encoder failed')
        with pytest.raises(RuntimeError, match='encoder'):
            blocks.append_parts(make('Record'), broken(), size=9)
        with pytest.raises(DataflowError, match='partial append'):
            blocks.flush()
        with pytest.raises(DataflowError, match='partial append'):
            blocks.append(make('Record'), b'next\n')
        assert blocks.rows == blocks.bytes == 0
        blocks.close()
        store.close()


@pytest.mark.parametrize('captured', [False, True])
def test_tail_close_unknown_reply_keeps_original_recovery_owner(tmp_path, monkeypatch, captured):
    from test_runtime_v3_artifact_accounting import consumed
    from demiflow.execution.storage.block_capture import capture_record_blocks
    from demiflow.execution.storage.staging import recover_staging
    with store_fixture(tmp_path) as (run, store, port):
        blocks = RecordBlocks(store, port._bounds, 'p', check_stop=None, reconcile_tail=True)
        blocks.append(make('Record'), b'row\n')
        stream, file = blocks._tail, blocks._tail._file
        saved = capture_record_blocks(blocks, bounds=port._bounds) if captured else None
        if saved is not None:
            blocks.close()
            assert file.fd is not None and saved.tail.prefix.read() == b'row\n'
        before = consumed(run)
        original = port.artifact
        calls = []
        def unknown(command):
            if command.kind == 'release_staging':
                calls.append(command)
                raise RuntimeError('original settlement response unknown')
            return original(command)
        monkeypatch.setattr(port, 'artifact', unknown)
        owner = saved if saved is not None else blocks
        with pytest.raises(RuntimeError, match='settlement response unknown'):
            owner.close()
        assert file.fd is None and file.lease is None
        assert not file.path.exists() and file.owner.is_file()
        assert consumed(run) == before and before > 0
        if saved is None:
            assert blocks._tail is stream
        owner.close()
        assert len(calls) == 1 and consumed(run) == before
        monkeypatch.setattr(port, 'artifact', original)
        recover_staging(port._action, bounds=port._bounds)
        assert consumed(run) == 0 and not file.owner.exists()
        store.close()


def test_sealed_reader_cancel_releases_actual_store_leases(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        ref = store.put(iter([b'x' * 100000]), max_bytes=100000, media_type=RECORDS_MEDIA)
        before = store.open_file_slots
        chunks = read_sealed_chunks(store, ref, media_type=RECORDS_MEDIA)
        next(chunks)
        assert store.open_file_slots > before
        chunks.close()
        assert store.open_file_slots == before
        store.close()


def test_historical_read_uses_same_deadline_between_chunks(tmp_path, monkeypatch):
    raw = json.dumps({'data': 'x' * 150000}).encode()
    (tmp_path / 'carrier.json').write_bytes(raw)
    ref = dict(path='carrier.json', bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())
    ticks = 0
    def now():
        nonlocal ticks
        ticks += 1
        return ticks
    monkeypatch.setattr('demiflow.execution.storage.reading.time.monotonic', now)
    with pytest.raises(DataflowError, match='Historical read deadline'):
        read_plan_artifact(tmp_path, ref, max_bytes=len(raw), deadline=6)
    assert ticks == 6
    assert read_plan_artifact(tmp_path, ref, max_bytes=len(raw)) == {'data': 'x' * 150000}
    problem = RuntimeError('read handle cancelled')
    def cancelled():
        raise problem
    with pytest.raises(RuntimeError) as raised:
        read_plan_artifact(tmp_path, ref, max_bytes=len(raw), deadline=0, check_read=cancelled)
    assert raised.value is problem


def test_history_reader_honors_original_caller_budget_above_plan_limit(tmp_path):
    import hashlib
    import json
    from demiflow.execution.storage.reading import read_history_carrier
    value = {'state': 'x' * (4 * 1024**2)}
    raw = json.dumps(value).encode()
    (tmp_path / 'state.json').write_bytes(raw)
    ref = dict(path='state.json', bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())
    assert read_history_carrier(tmp_path, ref, max_bytes=len(raw)) == value
    with pytest.raises(DataflowError) as raised:
        read_history_carrier(tmp_path, ref, max_bytes=len(raw) - 1)
    assert raised.value.code == 'BUDGET_EXCEEDED'


def test_readonly_store_bounds_original_binding_before_json_decode(tmp_path, monkeypatch):
    from demiflow.execution.storage.objects import readonly_run_store
    from demiflow.execution.contracts.recovery_contract import identity
    with store_fixture(tmp_path) as (run, store, _):
        key = identity(['artifact-reclamation-binding-v1', store.store_id])
        run.journal.bind_source(run.fence, key, {'oversize': 'x' * 70000})
        monkeypatch.setattr('demiflow.execution.contracts.record_codec.decode_metadata',
                            lambda *a, **kw: pytest.fail('SQL value was decoded before admission'))
        before = store.open_file_slots
        with pytest.raises(DataflowError, match='binding exceeds original control budget'):
            readonly_run_store(run.directory, store_id=store.store_id, bounds=store._bounds)
        assert store.open_file_slots == before
        store.close()


def test_metadata_cache_observes_borrowed_mutation_and_freezes_columns(tmp_path, monkeypatch):
    with store_fixture(tmp_path) as (_, store, _):
        blocks = RecordBlocks(store, bounds(), 'p', check_stop=None)
        columns = ['n']
        blocks.retain_columns(columns)
        columns.append('outside')
        assert blocks.columns == ('n',)
        first = blocks.retained_bytes
        original = blocks._retained_metadata
        measured = []
        def measure(*args, **kwargs):
            measured.append(1)
            return original(*args, **kwargs)
        monkeypatch.setattr(blocks, '_retained_metadata', measure)
        assert blocks.retained_bytes == first and not measured
        owner = []
        with blocks.hold_metadata(owner):
            before = blocks.retained_bytes
            owner.append('x' * 1000)
            assert blocks.retained_bytes > before
        assert blocks.retained_bytes == first
        blocks._block(None)
        assert blocks.retained_bytes > first
        blocks.close()
        store.close()


def test_invalid_restore_keeps_original_readable_prefix(tmp_path):
    from dataclasses import asdict
    with store_fixture(tmp_path) as (_, store, _):
        blocks = RecordBlocks(store, bounds(), 'p', check_stop=None)
        blocks.append(make('Record'), b'original\n')
        key = blocks.prepare_blocks()[0]
        _, ref, rows, size = blocks.seal_block(key)
        original = blocks.blocks
        with pytest.raises(DataflowError, match='totals disagree'):
            blocks.restore(dict(rows=2, bytes=size, partitions=[dict(data_ref=asdict(ref), rows=rows, bytes=size)]))
        assert blocks.blocks is original and (blocks.rows, blocks.bytes) == (rows, size)
        assert b''.join(block_chunks(store, blocks.seal_block(key)[1], bounds())) == b'original\n'
        blocks.close()
        store.close()


def test_mapped_arrow_preserves_materials_through_real_round_trip(tmp_path):
    import pyarrow as pa
    from demiflow.execution.contracts.dataflow import Record
    from demiflow.execution.storage.streams import store_mapped_arrow, materialize_row
    with store_fixture(tmp_path) as (_, store, _):
        batch = pa.record_batch([pa.array([7, 8])], names=['n'])
        raw = batch.schema.serialize().to_pybytes()
        schema = store.put(iter([raw]), max_bytes=len(raw), media_type='application/vnd.demiflow.arrow-schema.v1')
        material = store.put(iter([b'original material']), max_bytes=17, media_type='application/octet-stream')
        sources = [Record(str(index + 1) * 64, {'offset': index}, None, {'n': 0}, 41, index,
                          material_refs=(material,)) for index in range(2)]
        records = store_mapped_arrow(batch, [(s.record_id, s) for s in sources], schema,
                                     store=store, bounds=store._bounds, retained_bytes=0)
        assert records is not None
        assert [r.material_refs for r in records] == [(material,), (material,)]
        assert [materialize_row(r, store=store, bounds=store._bounds) for r in records] == [{'n': 7}, {'n': 8}]
        store.close()


def test_native_hydration_admits_backing_and_copy_before_thaw(monkeypatch):
    from dataclasses import replace
    import numpy as np
    from demiflow.execution.contracts.dataflow import Record, describe_buffer_block, restore_buffer_block
    from demiflow.execution.storage import streams
    limits = bounds()
    original = Record('a' * 64, {}, None, {'a': np.arange(128)}, 2048, 0)
    block = describe_buffer_block((original,), bounds=limits)
    native, = restore_buffer_block(block.layout, block.buffers, owner=object(), bounds=limits)
    with monkeypatch.context() as patch:
        patch.setattr(streams, 'thaw_record_value', lambda *a: pytest.fail('copy preceded admission'))
        with pytest.raises(DataflowError, match='resident budget'):
            streams.materialize_row(native, store=None, bounds=replace(limits, max_resident_bytes=1024))
    row = streams.materialize_row(native, store=None, bounds=limits)
    assert row['a'].flags.writeable
    row['a'][0] = -7
    assert native.inline['a'][0] == 0
