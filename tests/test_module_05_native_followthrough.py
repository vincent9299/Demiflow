"""Source entry, source-owned Arrow layout and fixed-position regression tests.

The narrow local services fixture supplies explicit host proof. This exercises
05, not08 probe/09 launch integration or whole-candidate acceptance.
"""
from test_runtime_v3_s import source_policy
from dataclasses import replace
from types import SimpleNamespace as NS

import pytest
import pyarrow as pa
import pyarrow.csv as pacsv

from demiflow.data.sources import FileSource, RangeSource, LanceSource
from demiflow.execution.contracts.dataflow import LoadedProgram, BufferRowRef, Record, SourceCursor, thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.contracts.record_codec import retained_record_bytes, retained_records_bytes
from demiflow.execution.sources import snapshots as source
from demiflow.execution.sources.source_readers import capture_source_state, persist_source_state
from demiflow.execution.sources.chunk_metadata import (
    source_chunk_metadata_bounds, source_native_layout_bound, validate_source_chunk_metadata)
from test_runtime_v3_s import FakeStore, make_bounds, make_assignment

DOMAIN = 'source-host-proof'

# M09-M05-SOURCE-OPEN-OWNERSHIP-T1: this file's writer keeps every source
# opening owner handed to register_opening and cleans it through that owner.
_SOURCE_OPENINGS = []


def register_opening(opening):
    _SOURCE_OPENINGS.append(opening)


@pytest.fixture(autouse=True)
def _close_source_openings():
    start = len(_SOURCE_OPENINGS)
    yield
    owners = _SOURCE_OPENINGS[start:]
    del _SOURCE_OPENINGS[start:]
    for owner in reversed(owners):
        owner.close()


def fixture(plan, *, bounds=None):
    bounds = bounds or make_bounds(max_nodes=65536, max_pending_events=8192)
    store = FakeStore()
    snapshot = source.snapshot_source(plan, action=NS(action_id='act'), store=store, bounds=bounds, policy=source_policy())
    split, = source.plan_source_splits(snapshot, plan, target_partitions=1, bounds=bounds,
                                      required_domain=DOMAIN)
    services = NS(store=store, bounds=bounds, assignment=make_assignment('act', bounds),
        check_stop=lambda: None, clock_ms=lambda: 0, constants={}, work=None, assignment_epoch=None,
        programs={snapshot.source_id: LoadedProgram('source', plan, identity(['program', snapshot.source_id]))},
        host_source_domains=(DOMAIN,), host_store_domains=(store.store_id,), output_buffer=None)
    return snapshot, split, services


def collect(reader):
    result = []
    while True:
        poll = reader.next_record()
        if poll.status == 'eoi':
            return result
        assert poll.status == 'record'
        result.append(poll.record)


def test_domain_required_and_checked_before_any_source_store_access():
    plan = RangeSource(2)
    snapshot, split, services = fixture(plan)
    with pytest.raises(TypeError):
        source.plan_source_splits(snapshot, plan, target_partitions=1, bounds=services.bounds)
    class NoAccess:
        def __getattr__(self, name):
            raise AssertionError('source/store/program access precedes domain proof: ' + name)
    for domains in ((), ('another-host-domain',), None):
        services.host_source_domains = domains
        services.store = NoAccess()
        with pytest.raises(DataflowError) as caught:
            source.open_source_reader(snapshot, split, cursor=None, services=services, register_opening=register_opening)
        assert caught.value.code == 'FENCED'


def test_csv_native_rows_keep_parent_across_layouts_and_close(tmp_path):
    path = tmp_path / 'rows.csv'
    path.write_text('x,s\n' + ''.join(f'{i},v{i}\n' for i in range(4000)))
    plan = FileSource('csv', (str(path),), {'read_options': pacsv.ReadOptions(block_size=65536)})
    snapshot, split, services = fixture(plan)
    reader = source.open_source_reader(snapshot, split, cursor=None, services=services, register_opening=register_opening)
    try:
        records = collect(reader)
        assert len(records) == 4000
        assert all(type(row.inline) is BufferRowRef and row.payload_ref is None for row in records)
        proof = source_native_layout_bound(snapshot, split, bounds=services.bounds)
        assert proof is not None
        from demiflow.execution.contracts.buffer_layout import layout_bytes
        for block in {id(row.inline.block): row.inline.block for row in records}.values():
            assert len(layout_bytes(block.layout)) <= proof.encoded_bytes
            assert block._layout_resident_bytes <= proof.metadata_bytes
            assert block.resident_bytes <= proof.backing_bytes
        assert len({id(row.inline.block) for row in records}) > 1
        assert [row.source_position['record_index'] for row in records] == list(range(4000))
        first, last = records[0], records[-1]
        # Native parents are shared across layouts, not repeated per slice.
        full = first.inline.block.resident_bytes
        assert full >= 4000 * 8
        assert last.inline.block.resident_bytes == full
        together = retained_records_bytes((first, last), services.bounds)
        separate = retained_record_bytes(first, services.bounds) + retained_record_bytes(last, services.bounds)
        assert together < separate - full + 256
        assert services.store.puts == 2  # fixed manifest plus schema; no Arrow body artifact
    finally:
        reader.close()
    assert dict(first.inline) == {'x': 0, 's': 'v0'}
    assert dict(last.inline) == {'x': 3999, 's': 'v3999'}


def test_csv_native_projection_and_pending_restore(tmp_path):
    path = tmp_path / 'rows.csv'
    path.write_text('x,path,s\n1,old,"two\nlines"\n2,old,\n3,old,z\n')
    options = dict(read_options=pacsv.ReadOptions(block_size=4096), include_paths=True,
        convert_options=pacsv.ConvertOptions(strings_can_be_null=True))
    snapshot, split, services = fixture(FileSource('csv', (str(path),), options))
    reader = source.open_source_reader(snapshot, split, cursor=None, services=services, register_opening=register_opening)
    first = reader.next_record().record
    assert type(first.inline) is BufferRowRef
    assert dict(first.inline) == {'x': 1, 'path': str(path), 's': 'two\nlines'}
    before = services.store.puts
    capture = capture_source_state(reader, bounds=services.bounds)
    assert services.store.puts == before
    cursor, building, ready = persist_source_state(capture, store=services.store, bounds=services.bounds)
    assert building is None and ready == ()
    reader.close()
    restored = source.open_source_reader(snapshot, split, cursor=cursor, services=services, register_opening=register_opening)
    try:
        records = collect(restored)
    finally:
        restored.close()
    assert [dict(row.inline) for row in records] == [dict(first.inline),
        {'x': 2, 'path': str(path), 's': None}, {'x': 3, 'path': str(path), 's': 'z'}]
    assert [row.sequence for row in records] == [0, 1, 2]
    assert records[0].record_id == first.record_id


def test_lance_native_rows_and_closed_chunk_metadata(tmp_path):
    lance = pytest.importorskip('lance')
    from demiflow.lance.model import LanceScanSpec
    path = tmp_path / 'table.lance'
    lance.write_dataset(pa.table({'x': list(range(20)), 's': ['x'] * 20}), str(path))
    plan = LanceSource(LanceScanSpec(uri=str(path), batch_size=8))
    snapshot, split, services = fixture(plan)
    proof = source_chunk_metadata_bounds(snapshot, split, bounds=services.bounds)
    assert proof is not None
    reader = source.open_source_reader(snapshot, split, cursor=None, services=services, register_opening=register_opening)
    try:
        records = collect(reader)
        cursor = SourceCursor(split.split_id, reader._offset, reader._next_sequence, reader._eoi, None, ())
        for record in records:
            validate_source_chunk_metadata(snapshot, split, cursor, record, bounds=services.bounds)
    finally:
        reader.close()
    assert [dict(row.inline)['x'] for row in records] == list(range(20))
    assert all(type(row.inline) is BufferRowRef for row in records)
    assert services.store.puts == 1  # only schema
    changed = replace(records[0], source_position={**records[0].source_position, 'fragment_id': 999})
    with pytest.raises(DataflowError):
        validate_source_chunk_metadata(snapshot, split, cursor, changed, bounds=services.bounds)
    old = replace(snapshot, immutable_identity={k: v for k, v in thaw_json(snapshot.immutable_identity).items()
                                               if k != 'position_schema'})
    assert source_chunk_metadata_bounds(old, split, bounds=services.bounds) is None


def test_lance_key_native_row_id_bound_is_u64_not_control_int(tmp_path):
    lance = pytest.importorskip('lance')
    from demiflow.lance.model import LanceScanSpec
    from demiflow.execution.sources.lance_key_source import LanceKeySource
    path = tmp_path / 'keys.lance'
    lance.write_dataset(pa.table({'x': [1, 2]}), str(path))
    plan = LanceKeySource(LanceScanSpec(uri=str(path), columns=('x',), batch_size=2))
    snapshot, split, services = fixture(plan)
    reader = source.open_source_reader(snapshot, split, cursor=None, services=services, register_opening=register_opening)
    try:
        records = collect(reader)
        cursor = SourceCursor(split.split_id, reader._offset, reader._next_sequence, reader._eoi, None, ())
    finally:
        reader.close()
    assert snapshot.immutable_identity['position_schema'] == 'lance-key-u64-v1'
    record = replace(records[0], source_position={**records[0].source_position, 'row_id': 2**64 - 1})
    validate_source_chunk_metadata(snapshot, split, cursor, record, bounds=services.bounds)
    for row_id in (True, -1, 2**64):
        changed = replace(record, source_position={**record.source_position, 'row_id': row_id})
        with pytest.raises(DataflowError):
            validate_source_chunk_metadata(snapshot, split, cursor, changed, bounds=services.bounds)


def test_native_layout_bound_and_unsupported_type_do_not_publish_half_rows():
    from demiflow.execution.sources.source_readers import _BaseReader
    from demiflow.execution.sources.arrow_payload import native_source_rows
    snapshot, split, services = fixture(RangeSource(1), bounds=make_bounds(max_nodes=10))
    reader = _BaseReader(snapshot, services=services)
    with pytest.raises(DataflowError) as caught:
        list(native_source_rows(pa.record_batch({'x': [1]}), reader=reader))
    assert caught.value.code == 'BUDGET_EXCEEDED'
    assert reader._native_source_hold == 0
    dictionary = pa.array(['a', 'b']).dictionary_encode()
    assert native_source_rows(pa.record_batch([dictionary], names=['x']), reader=reader) is None


def test_native_source_admits_entire_parent_before_publishing_a_slice():
    from demiflow.execution.sources.source_readers import _BaseReader
    from demiflow.execution.sources.arrow_payload import native_source_rows
    bounds = make_bounds(max_batch_bytes=4096)
    snapshot, split, services = fixture(RangeSource(1), bounds=bounds)
    reader = _BaseReader(snapshot, services=services)
    parent = pa.record_batch({'x': list(range(1024))})
    piece = parent.slice(0, 1)
    assert piece.nbytes == 8 and piece.get_total_buffer_size() == 8192
    with pytest.raises(DataflowError, match='Native source backing'):
        next(native_source_rows(piece, reader=reader))
    assert reader._native_source_hold == 0
    assert reader._native_source_block is None


def test_native_source_format_fact_does_not_open_or_prove_other_grammars(tmp_path, monkeypatch):
    path = tmp_path / 'source.csv'
    path.write_text('x\n1\n')
    snapshot, split, services = fixture(FileSource('csv', (str(path),), {}))
    monkeypatch.setattr(source, 'open_source_reader', lambda *a, **k: pytest.fail('passive proof opened a reader'))
    path.unlink()
    assert source_native_layout_bound(snapshot, split, bounds=services.bounds) is not None
    for format_ in ('json', 'text', 'images', 'unknown'):
        altered = replace(snapshot, immutable_identity={**thaw_json(snapshot.immutable_identity), 'format': format_})
        assert source_native_layout_bound(altered, split, bounds=services.bounds) is None
    assert source_native_layout_bound(replace(snapshot, finite=False), split, bounds=services.bounds) is None


@pytest.mark.parametrize('shape', ['key_source', 'full_source', 'sealed_projection'])
def test_pinned_scan_uses_same_exact_payload_bytes_as_ordinary_source(tmp_path, shape):
    lance = pytest.importorskip('lance')
    from demiflow.lance.model import LanceScanSpec
    from demiflow.execution.sources.lance_key_source import LanceKeySource
    path = tmp_path / 'pinned.lance'
    lance.write_dataset(pa.table({'k': pa.array([None, -1, 2**63 - 1, 1, 200], type=pa.int64()),
                                 'payload': [4, 500, 6, 70000, 8]}), str(path))
    plan = (LanceKeySource(LanceScanSpec(uri=str(path), columns=('k',), batch_size=2))
            if shape == 'key_source' else LanceSource(LanceScanSpec(uri=str(path), batch_size=2)))
    snapshot, split, services = fixture(plan)
    if shape == 'sealed_projection':
        services.constants = {'constants': {snapshot.source_id: {'read_columns': ['k']}}}
    ordinary = source.open_source_reader(snapshot, split, cursor=None, services=services, register_opening=register_opening)
    try:
        records = collect(ordinary)
    finally:
        ordinary.close()
    reader = source.open_source_reader(snapshot, split, cursor=None, services=services, register_opening=register_opening)
    scan = reader.pinned_keys('k', positions=shape != 'sealed_projection')
    assert scan is not None
    offset = 0
    try:
        while offset < len(records):
            expected = sum(row.encoded_bytes for row in records[offset:offset + 2])
            item = scan.next_probe(2, expected)
            assert item is not None
            projected, count, encoded = item
            assert encoded == sum(row.encoded_bytes for row in records[offset:offset + count])
            assert encoded <= expected and count > 0
            assert projected[2].schema.names == (['k'] if shape == 'sealed_projection' else ['k', '_rowid'])
            assert reader.buffered_bytes >= projected[2].get_total_buffer_size()
            if shape == 'full_source':
                matched, = scan.matched_records(*projected, pa.array([0], type=pa.int64()))
                assert matched.record_id == records[offset].record_id
                assert matched.encoded_bytes == records[offset].encoded_bytes
                assert dict(matched.inline) == dict(records[offset].inline)
                assert reader.hydration_bytes == 0  # hydration ended with its generator
            # The probe output for this slice actually transferred.
            reader.acknowledge_native_rows(count)
            offset += count
        assert scan.next_probe(1, services.bounds.max_row_bytes) is None
        assert reader._next_sequence == len(records)
    finally:
        scan.close()
        reader.close()
    assert reader._native_source_hold == 0


def test_pinned_scan_byte_refusal_preserves_cursor_and_replay_is_not_recharged(tmp_path):
    lance = pytest.importorskip('lance')
    from demiflow.lance.model import LanceScanSpec
    path = tmp_path / 'pinned.lance'
    lance.write_dataset(pa.table({'k': [1, 200, 30000, 4]}), str(path))
    snapshot, split, services = fixture(LanceSource(LanceScanSpec(uri=str(path), batch_size=2)))
    reader = source.open_source_reader(snapshot, split, cursor=None, services=services, register_opening=register_opening)
    scan = reader.pinned_keys('k', positions=True)
    try:
        with pytest.raises(DataflowError, match='exceeds its credit'):
            scan.advance(1, 1)
        assert reader._next_sequence == 0 and reader._row_offset == 0
        _, count, encoded = scan.advance(2, services.bounds.max_row_bytes)
        assert count == 2 and encoded > 16  # logical row codec, not two int64 slots
        # Both probe rows reached their output; only then is the cut pending-free.
        reader.acknowledge_native_rows(count)
        captured = capture_source_state(reader, bounds=services.bounds)
        assert captured.pending_records == ()
        cursor = captured.cursor
    finally:
        scan.close()
        reader.close()
    restored = source.open_source_reader(snapshot, split, cursor=cursor, services=services, register_opening=register_opening)
    scan = restored.pinned_keys('k', positions=True)
    try:
        _, count, encoded = scan.advance(2, services.bounds.max_row_bytes)
        assert (count, encoded) == (0, 0) and restored._next_sequence == 2
        _, count, encoded = scan.advance(2, services.bounds.max_row_bytes)
        assert count == 2 and encoded > 16 and restored._next_sequence == 4
    finally:
        scan.close()
        restored.close()


def test_pinned_scan_admits_original_grant_before_actual_scanner(tmp_path, monkeypatch):
    lance = pytest.importorskip('lance')
    from demiflow.lance.model import LanceScanSpec
    path = tmp_path / 'pinned.lance'
    lance.write_dataset(pa.table({'k': [1, 2]}), str(path))
    snapshot, split, services = fixture(LanceSource(LanceScanSpec(uri=str(path), batch_size=2)))
    reader = source.open_source_reader(snapshot, split, cursor=None, services=services, register_opening=register_opening)
    scan = reader.pinned_keys('k', positions=True)
    def refuse(*args, **kwargs):
        raise DataflowError('BUDGET_EXCEEDED', 'original scan grant exhausted')
    reader._shared_frame_call = refuse
    monkeypatch.setattr(lance.LanceDataset, 'scanner',
                        lambda *a, **k: pytest.fail('scanner preceded original grant admission'))
    try:
        with pytest.raises(DataflowError, match='original scan grant exhausted'):
            scan.advance(1, services.bounds.max_row_bytes)
        assert reader._next_sequence == 0 and scan._pending is None
    finally:
        scan.close()
        reader.close()


def test_native_memory_chunks_preserve_rows_and_capture(tmp_path):
    from demiflow.execution.contracts.dataflow import ChunkPolicy, TransportEndpoint
    from demiflow.execution.exchange.dataflow_transport import PeerBuffers
    path = tmp_path / 'chunks.csv'
    path.write_text('x,s\n' + ''.join(f'{i},v{i}\n' for i in range(6)))
    bounds = make_bounds(max_row_bytes=1024, max_batch_bytes=65536, max_nodes=65536)
    snapshot, split, services = fixture(FileSource('csv', (str(path),),
        {'read_options': pacsv.ReadOptions(block_size=1024)}), bounds=bounds)
    cb, rb = source_chunk_metadata_bounds(snapshot, split, bounds=bounds)
    policy = ChunkPolicy('demiflow.chunk-policy.v1', 'b' * 64, (snapshot.source_id,), (split.split_id,),
        2, bounds.max_resident_bytes, 4, 'memory_incremental', bounds.max_resident_bytes, 0, bounds.max_control_bytes, cb, rb)
    peer = PeerBuffers(bounds=bounds, serve=False, endpoint=TransportEndpoint(
        'source', None, 'source-boot', 'local', 'test-source-process', None,
        ('local_ref',), ('records',)))
    def put(records, **kwargs):
        return peer.put(records, carriers=('local_ref',), deadline_ms=1000, **kwargs)
    reader = source.open_source_reader(snapshot, split, cursor=None, services=services,
                                      chunk_policy=policy, put_peer=put, register_opening=register_opening)
    try:
        status, first, _ = reader.next_chunk(max_records=2, deadline_ms=10)
        assert status == 'chunk' and first.row_count == 2
        assert all(type(row.inline) is BufferRowRef for row in peer._buffers[first.input_ref.peer['key']].body)
        assert reader.next_chunk(max_records=1, deadline_ms=10)[0] == 'pending'
        before = services.store.puts
        captured = capture_source_state(reader, bounds=bounds)
        assert services.store.puts == before  # native partial + ready fixed without IO
        for cap in (None, True, 0, -1, bounds.max_spill_bytes + 1):
            with pytest.raises(DataflowError, match='original candidate budget'):
                persist_source_state(captured, store=services.store, bounds=bounds,
                                     maximum_material_bytes=cap)
            assert services.store.puts == before
        with pytest.raises(DataflowError, match='original candidate budget'):
            reader.snapshot()
        with pytest.raises(DataflowError, match='original capture budget'):
            persist_source_state(captured, store=services.store, bounds=bounds,
                                 maximum_material_bytes=1)
        assert services.store.puts == before  # cap applies before first actual write
        cursor, building, ready = persist_source_state(captured, store=services.store, bounds=bounds,
            maximum_material_bytes=bounds.max_spill_bytes)  # component cap, not09 candidate/P acceptance
        assert building.row_count == 1 and len(ready) == 1 and cursor.next_sequence == 3
        assert reader.reader._next_sequence == 3  # saving does not move live input
        from demiflow.execution.sources.chunk_capture import restore_chunk_records, verify_chunk_source_material
        def restore(policy):
            return restore_chunk_records(building, store=services.store, bounds=bounds,
                resident_bytes=policy.max_chunk_resident_bytes, retained_bytes=0,
                policy=policy, snapshot=snapshot, split=split)
        restored, = restore(policy)
        assert restored.record_id == captured.chunk_state.building.records[0].record_id
        assert dict(restored.inline) == {'x': 2, 's': 'v2'}
        with pytest.raises(DataflowError, match='logical bytes'):
            restore(replace(policy, max_input_bytes=1))
        verify_chunk_source_material(building, policy=policy, snapshot=snapshot, split=split,
            store=services.store, bounds=bounds, resident_bytes=policy.max_chunk_resident_bytes)
        with pytest.raises(DataflowError, match='logical bytes'):
            verify_chunk_source_material(building, policy=replace(policy, max_input_bytes=1),
                snapshot=snapshot, split=split, store=services.store, bounds=bounds,
                resident_bytes=policy.max_chunk_resident_bytes)
        with pytest.raises(DataflowError):
            verify_chunk_source_material(building, policy=policy, snapshot=snapshot, split=split,
                store=services.store, bounds=bounds, resident_bytes=policy.max_chunk_resident_bytes,
                retained_bytes=policy.max_chunk_resident_bytes)
        from demiflow.execution.sources.chunk_metadata import validate_source_chunk_record
        changed = replace(restored, source_position={'file_index': 0, 'record_index': 99},
                          record_id=identity([snapshot.source_id, split.split_id,
                                              {'file_index': 0, 'record_index': 99}]))
        with pytest.raises(DataflowError, match='original ordered range'):
            validate_source_chunk_record(snapshot, split, building, changed, bounds=bounds)
        with pytest.raises(DataflowError, match='original range or identity'):
            validate_source_chunk_record(snapshot, split, building,
                replace(restored, record_id='e' * 64), bounds=bounds)
        assert reader.retained_bytes > 0
        reader.accept_chunk(first)
        assert first.input_ref.peer['key'] in peer._buffers
        peer.release(first.input_ref.peer['key'])
        reader.advance_consumed(domain_id=policy.domain_id, split_ordinal=0, through_chunk_ordinal=0)
    finally:
        reader.close()
        peer.close(cancelled=True)


def test_materialized_declared_count_cannot_silently_truncate_input():
    from demiflow.data.sources import MaterializedSource
    from demiflow.execution.sources.materialized_input import build_input_handle
    handle = build_input_handle([{'x': 1}, {'x': 2}], format='items')
    try:
        for count in (1, 3, True):
            with pytest.raises(DataflowError, match='differs from its original handle'):
                fixture(MaterializedSource(handle, count))
        snapshot, split, services = fixture(MaterializedSource(handle, 2))
        assert snapshot.immutable_identity['row_count'] == 2
    finally:
        handle.release()


def test_csv_native_batch_changes_preserve_source_positions(tmp_path):
    path = tmp_path / 'many-batches.csv'
    path.write_text('x,s\n' + ''.join(f'{i},value{i}\n' for i in range(250)))
    snapshot, split, services = fixture(FileSource('csv', (str(path),),
        {'read_options': pacsv.ReadOptions(block_size=256)}))
    reader = source.open_source_reader(snapshot, split, cursor=None, services=services, register_opening=register_opening)
    try:
        records = collect(reader)
    finally:
        reader.close()
    assert len({id(row.inline.block.owner) for row in records}) > 2
    assert [dict(row.inline) for row in records] == [{'x': i, 's': f'value{i}'} for i in range(250)]
    assert [row.source_position['record_index'] for row in records] == list(range(250))
    assert [row.sequence for row in records] == list(range(250))
    assert all(row.record_id == identity([snapshot.source_id, split.split_id, thaw_json(row.source_position)])
               for row in records)


def test_parquet_native_source_preserves_projection_and_owner_after_close(tmp_path):
    import pyarrow.parquet as pq
    path = tmp_path / 'rows.parquet'
    table = pa.table({'x': [1, 2, 3], 's': ['a', None, 'c'], 'skip': [10, 20, 30]})
    pq.write_table(table, path, row_group_size=2)
    snapshot, split, services = fixture(FileSource('parquet', (str(path),), {'columns': ['x', 's']}))
    reader = source.open_source_reader(snapshot, split, cursor=None, services=services, register_opening=register_opening)
    try:
        first = reader.next_record().record
        assert type(first.inline) is BufferRowRef
        assert reader.buffered_bytes > first.inline.block.resident_bytes
        records = [first, *collect(reader)]
    finally:
        reader.close()
    assert reader.buffered_bytes == 0
    assert all(type(row.inline) is BufferRowRef for row in records)
    assert [dict(row.inline) for row in records] == table.select(['x', 's']).to_pylist()
    assert [row.sequence for row in records] == [0, 1, 2]
    assert [row.source_position['record_index'] for row in records] == [0, 1, 2]
    assert all(row.record_id == identity([snapshot.source_id, split.split_id, thaw_json(row.source_position)])
               for row in records)
