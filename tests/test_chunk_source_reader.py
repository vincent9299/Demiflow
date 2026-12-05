"""Actual source/peer and original staging owners; not chunk activation proof."""
from contextlib import contextmanager
from dataclasses import replace
from types import SimpleNamespace

import pytest

from demiflow.data.sources import RangeSource
from demiflow.execution.contracts.dataflow import SourceSnapshot, SourceSplit, ChunkPolicy, TransportEndpoint
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.sources.snapshots import open_source_reader
from demiflow.execution.sources.chunk_metadata import source_chunk_metadata_bounds
from demiflow.execution.exchange.dataflow_transport import PeerBuffers
from test_runtime_v3_x import make_bounds
from test_runtime_v3_artifact_accounting import store_fixture, consumed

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


@contextmanager
def memory_source(count, *, rows=2, window=2):
    bounds = make_bounds(max_row_bytes=128)
    source = 'a' * 64
    snapshot = SourceSnapshot(source, 'range', {'count': count}, True, 'seek', None)
    locator = dict(start=0, end=count)
    split = SourceSplit(identity([source, locator]), source, locator, {'next': 0}, None, 'local')
    cb, rb = source_chunk_metadata_bounds(snapshot, split, bounds=bounds)
    policy = ChunkPolicy('demiflow.chunk-policy.v1', 'b' * 64, (source,), (split.split_id,),
        rows, bounds.max_resident_bytes, window, 'memory_incremental',
        bounds.max_resident_bytes, 0, bounds.max_control_bytes, cb, rb)
    peer = PeerBuffers(bounds=bounds, serve=False, endpoint=TransportEndpoint(
        'source', None, 'source-boot', 'local', 'test-source-process', None,
        ('local_ref',), ('records',)))
    services = SimpleNamespace(store=SimpleNamespace(store_id='local-store'), bounds=bounds, assignment=None, work=None,
        assignment_epoch=1, check_stop=lambda: None, clock_ms=lambda: 0,
        programs={source: SimpleNamespace(value=RangeSource(count))}, host_source_domains=('local',),
        host_store_domains=('local-store',))
    def put(data, **kwargs):
        return peer.put(data, carriers=('local_ref',), deadline_ms=1000, **kwargs)
    reader = open_source_reader(snapshot, split, cursor=None, services=services,
                                chunk_policy=policy, put_peer=put, register_opening=register_opening)
    try:
        yield reader, peer
    finally:
        reader.close()
        peer.close(cancelled=True)


@pytest.mark.parametrize('count,expected', [(0, [0]), (1, [1]), (2, [2]), (5, [2, 2, 1])])
def test_original_range_chunks_keep_source_members_and_real_eof(count, expected):
    with memory_source(count) as (reader, peer):
        chunks, ids = [], []
        while True:
            status, chunk, _ = reader.next_chunk(max_records=1, deadline_ms=10)
            if status == 'pending':
                continue
            if status == 'eoi':
                break
            chunks.append(chunk)
            key = chunk.input_ref.peer['key']
            original = peer._buffers[key].body
            ids.extend(row.inline['id'] for row in original)
            assert [row.sequence for row in original] == list(range(
                chunk.start_cursor.next_sequence, chunk.end_cursor.next_sequence))
            reader.accept_chunk(chunk)
            assert key in peer._buffers  # Description acceptance is not body release.
            peer.release(key)
            reader.advance_consumed(domain_id=reader.policy.domain_id, split_ordinal=0,
                                    through_chunk_ordinal=chunk.chunk_ordinal)
        assert ids == list(range(count))
        assert [chunk.row_count for chunk in chunks] == expected
        assert [chunk.chunk_ordinal for chunk in chunks] == list(range(len(chunks)))
        assert [chunk.last_in_split for chunk in chunks] == [False] * (len(chunks)-1) + [True]


def test_full_window_and_accepted_only_never_pull_the_next_source_record():
    with memory_source(7) as (reader, peer):
        first = reader.next_chunk(max_records=20, deadline_ms=10)[1]
        second = reader.next_chunk(max_records=20, deadline_ms=10)[1]
        assert reader.reader._next_sequence == 4
        reader.accept_chunk(first)
        reader.accept_chunk(second)
        for _ in range(3):
            assert reader.next_chunk(max_records=20, deadline_ms=10) == ('pending', None, 1)
        assert reader.reader._next_sequence == 4 and len(peer._buffers) == 2
        peer.release(first.input_ref.peer['key'])
        reader.advance_consumed(domain_id=reader.policy.domain_id, split_ordinal=0, through_chunk_ordinal=0)
        third = reader.next_chunk(max_records=20, deadline_ms=10)[1]
        assert third.start_cursor.next_sequence == 4 and third.chunk_ordinal == 2


def test_yield_and_explicit_memory_flush_do_not_pull_extra_members():
    with memory_source(5, rows=4) as (reader, peer):
        assert reader.next_chunk(max_records=1, deadline_ms=10) == ('pending', None, 1)
        assert reader.reader._next_sequence == 1
        first = reader.next_chunk(max_records=20, deadline_ms=10, flush=True)[1]
        assert first.row_count == 1 and reader.reader._next_sequence == 1
        assert reader.next_chunk(max_records=20, deadline_ms=10, flush=True) == ('pending', None, 1)
        with pytest.raises(DataflowError, match='accepted original'):
            reader.advance_consumed(domain_id=reader.policy.domain_id, split_ordinal=0, through_chunk_ordinal=0)
        with pytest.raises(DataflowError, match='original ready'):
            reader.accept_chunk(replace(first, chunk_ordinal=3))


@pytest.mark.parametrize('reconcile', [False, True])
def test_scratch_settlement_waits_for_last_actual_prefix(reconcile, tmp_path):
    from demiflow.execution.storage.scratch import ScratchStream
    with store_fixture(tmp_path) as (run, store, port):
        stream = ScratchStream(store, max_bytes=4096, max_io_bytes=64)
        stream.write(b'original material')
        prefix = stream.retain_prefix(len(b'original material'))
        before = consumed(run)
        stream.close(reconcile=reconcile)
        assert before > 0 and consumed(run) == before
        assert prefix.read() == b'original material'
        prefix.close()
        assert consumed(run) == (0 if reconcile else before)
        assert not list((store.root/store.store_id/'staging').glob('*.pending'))


@pytest.mark.parametrize('reconcile', [False, True])
def test_unflushed_blocks_keep_captured_prefix_until_actual_settlement(reconcile, tmp_path):
    from demiflow.execution.storage.segments import RecordBlocks
    from demiflow.execution.storage.block_capture import capture_record_blocks
    from demiflow.execution.contracts.record_codec import encode_frame
    from test_runtime_v3_record_materials import record
    with store_fixture(tmp_path) as (run, store, port):
        blocks = RecordBlocks(store, port._bounds, 'partition', check_stop=None,
                              partitioned=False, reconcile_tail=reconcile)
        row = record({'id': 1}, port._bounds)
        raw = encode_frame(row, port._bounds)
        blocks.append(row, raw)
        capture = capture_record_blocks(blocks, bounds=port._bounds)
        before = consumed(run)
        blocks.close()
        assert consumed(run) == before and before > 0
        assert capture.tail.prefix.read() == raw
        capture.close()
        assert consumed(run) == (0 if reconcile else before)
        assert not list((store.root / store.store_id / 'staging').glob('.pending-*-data'))


@pytest.mark.parametrize('schema_on_open', [False, True])
def test_durable_source_first_write_uses_original_scope_and_complete_ready(tmp_path, monkeypatch, schema_on_open):
    from test_chunk_scope_accounting import original_source, amounts
    from test_chunk_scope_custody import command
    from demiflow.execution.storage.staging import apply_artifact_command
    from demiflow.execution.contracts.dataflow import PartitionWork
    if schema_on_open:
        import pyarrow as pa
        from demiflow.execution.sources.source_readers import RangeReader
        setup = RangeReader._setup
        def initialize(reader, split):
            setup(reader, split)
            assert reader._services.store._allocation_scope_id is not None
            reader._schema_ref = reader._schemas.put(pa.schema([pa.field('id', pa.int64())]))
        monkeypatch.setattr(RangeReader, '_setup', initialize)
    with original_source(tmp_path, monkeypatch) as (ex, binding, scope, proposal, cp):
        class BoundWork:
            def artifact(self, value):
                return apply_artifact_command(ex._action, value, bounds=ex._bounds, binding=binding)
        store = ex.services.store.with_journal(BoundWork())
        snapshot, split = ex._physical.sources[0], ex._physical.splits[0]
        stage = next(item for item in ex._physical.stages if snapshot.source_id in item.occurrences)
        work = PartitionWork('demiflow.partition_work.v1', binding[2], stage.stage_id, stage.partitions[0],
                             (split.split_id,), ())
        assignment = SimpleNamespace(run_id=ex._action.context.ref.run_id, action_id=ex._action.action_id,
            stages=(stage,), lease=SimpleNamespace(allocation_id=binding[0], boot_id=binding[1]))
        services = SimpleNamespace(store=store, journal=BoundWork(), bounds=ex._bounds, assignment=assignment, work=work,
            assignment_epoch=1, clock_ms=lambda: 0, check_stop=lambda: None,
            programs={snapshot.source_id: SimpleNamespace(value=RangeSource(8))},
            host_source_domains=next(host.source_domains for host in ex.services.hosts if host.host_id == 'local'),
            host_store_domains=next(host.store_domains for host in ex.services.hosts if host.host_id == 'local'))
        reader = open_source_reader(snapshot, split, cursor=None, services=services, chunk_policy=cp, register_opening=register_opening)
        try:
            assert reader.reader._services.store.allocation_scope_id == scope
            if schema_on_open:
                assert amounts(ex, scope)[1][2] == 'building'
            else:
                assert amounts(ex, scope)[1] is None  # Constructing a view grants nothing.
            from demiflow.execution.sources.source_readers import capture_source_state
            assert reader.next_chunk(max_records=1, deadline_ms=10) == ('pending', None, 1)
            before_capture = consumed(ex._action.context)
            with pytest.raises(DataflowError, match='natural seal'):
                capture_source_state(reader, bounds=ex._bounds)
            assert consumed(ex._action.context) == before_capture and reader.reader._next_sequence == 1
            from demiflow.execution.contracts.dataflow_codec import compute_chunk_allocation_scope_id
            chunks = []
            while len(chunks) < cp.max_pending_chunks:
                ex._action.context.check_stop()
                status, chunk, _ = reader.next_chunk(max_records=100, deadline_ms=10)
                if status == 'pending':
                    continue  # A bounded poll may yield before the natural seal.
                assert status == 'chunk'
                chunks.append(chunk)
                scope = compute_chunk_allocation_scope_id(assignment.run_id, assignment.action_id,
                                                          cp.domain_id, 0, chunk.chunk_ordinal)
                ref = reader.ready_reference(chunk)
                assert amounts(ex, scope)[1][2] == 'sealed'
                assert not ex._action.context.journal.pending_dataflow_staging(ex._action.context.fence)
                before = consumed(ex._action.context)
                _, receipt = command(ex, None, scope, 'retain_closure', ref, 'source-test-receiver')
                from demiflow.execution.worker.source_chunks import receive_source_chunk
                from test_chunk_control import accepted
                if len(chunks) == 1:
                    runner = SimpleNamespace(_work_binding=(work, 1), bounds=ex._bounds, services=services,
                        _source_readers={split.split_id: reader},
                        e=SimpleNamespace(_readers={split.split_id: reader}),
                        _frame_call=lambda fn, *a, **kw: fn(*a, **kw))
                notice = accepted(work.work_id, ref, receipt=receipt.operation_id)
                with pytest.raises(DataflowError, match='takeover'):
                    receive_source_chunk(runner, dict(notice, transfer_operation_id='f'*64))
                assert reader.ready_reference(chunk) == ref
                receive_source_chunk(runner, notice)
                receive_source_chunk(runner, notice)
                assert consumed(ex._action.context) == before and reader.consumed_through == -1
                if chunk.last_in_split:
                    break
            assert sum(chunk.row_count for chunk in chunks) == cp.max_rows * cp.max_pending_chunks < 8
            assert chunks[0].row_count == cp.max_rows
            # Real custody acceptance is not a consumer/Checkpoint ACK. This
            # provider-only fixture must stop at W, with unread input intact.
            assert reader.consumed_through == -1
            assert reader.next_chunk(max_records=1, deadline_ms=10) == ('pending', None, 1)
        finally:
            reader.close()
            store.close()


def test_nonempty_memory_capture_saves_actual_frames_and_restores_without_old_peer(tmp_path):
    from copy import copy
    from test_worker_checkpoint_capture import Files
    from demiflow.execution.sources.source_readers import capture_source_state, persist_source_state
    from demiflow.execution.sources.chunk_capture import restore_chunk_records
    from demiflow.execution.contracts.dataflow_codec import encode_wire
    from demiflow.execution.contracts.dataflow import ArtifactRef, WORK_CHUNK_MEDIA
    store = Files(tmp_path)
    store.store_id = 'capture-tests'  # 14 forest state checks refs against its store identity
    with memory_source(7) as (reader, peer):
        first = reader.next_chunk(max_records=20, deadline_ms=10)[1]
        assert reader.next_chunk(max_records=1, deadline_ms=10) == ('pending', None, 1)
        captured = capture_source_state(reader, bounds=reader.services.bounds)
        assert store.writes == 0 and captured.cursor.next_sequence == 3
        reader.next_chunk(max_records=20, deadline_ms=10)
        assert reader.reader._next_sequence == 4  # The saved boundary must stay at 3.
        reader.close()
        peer.close(cancelled=True)  # No live old-attempt transport survives.
        cursor, building, ready = persist_source_state(captured, store=store, bounds=reader.services.bounds,
            maximum_material_bytes=reader.services.bounds.max_spill_bytes)  # Component cap; not an actual13 P grant.
        assert cursor.next_sequence == 3 and building.row_count == 1 and len(ready) == 1
        assert type(ready[0].input_ref) is ArtifactRef and type(building.input_ref) is ArtifactRef
        assert ready[0].encoded_bytes > first.encoded_bytes  # Actual frame representation.
        assert max(ready[0].encoded_bytes, building.encoded_bytes) <= reader.services.bounds.max_spill_bytes
        rows = restore_chunk_records(ready[0], store=store, bounds=reader.services.bounds,
            resident_bytes=reader.policy.max_chunk_resident_bytes, retained_bytes=0,
            policy=reader.policy, snapshot=reader.reader._snapshot, split=reader.split)
        assert [row.inline['id'] for row in rows] == [0, 1]
        assert sum(row.encoded_bytes for row in rows) == first.encoded_bytes <= reader.policy.max_input_bytes
        raw = encode_wire(ready[0], type_name='WorkChunk', bounds=reader.services.bounds)
        ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=WORK_CHUNK_MEDIA)
        services = copy(reader.services)
        services.store = store
        services.host_store_domains = (store.store_id,)  # restoring host's actual store domain
        new_peer = PeerBuffers(bounds=services.bounds, serve=False, endpoint=TransportEndpoint(
            'new-source', None, 'new-source-boot', 'local', 'new-source-process', None,
            ('local_ref',), ('records',)))
        def put(data, **kwargs):
            return new_peer.put(data, carriers=('local_ref',), deadline_ms=1000, **kwargs)
        restored = open_source_reader(reader.reader._snapshot, reader.split, cursor=cursor,
            services=services, chunk_policy=reader.policy, put_peer=put, next_chunk_ordinal=1,
            building=building, ready_refs=(ref,), register_opening=register_opening)
        try:
            status, saved, _ = restored.next_chunk(max_records=20, deadline_ms=10)
            assert status == 'chunk' and saved == ready[0]
            restored.accept_chunk(ref)
            status, continued, _ = restored.next_chunk(max_records=20, deadline_ms=10)
            assert continued.chunk_ordinal == 1 and continued.start_cursor.next_sequence == 2
            assert [row.inline['id'] for row in new_peer._buffers[continued.input_ref.peer['key']].body] == [2, 3]
        finally:
            restored.close()
            new_peer.close(cancelled=True)


def test_full_window_or_unproved_frame_is_rejected_before_source_open(monkeypatch):
    from demiflow.execution.sources.source_readers import RangeReader
    with memory_source(7) as (reader, _):
        opened = []
        original = RangeReader.open
        def observe(self, *args):
            opened.append(True)
            return original(self, *args)
        monkeypatch.setattr(RangeReader, 'open', observe)
        for changes, message in [
                ({'next_chunk_ordinal': reader.policy.max_pending_chunks}, 'free building'),
                ({'chunk_policy': replace(reader.policy, max_input_bytes=1)}, 'complete source frame')]:
            options = dict(chunk_policy=reader.policy, put_peer=reader._put_peer)
            options.update(changes)
            with pytest.raises(DataflowError, match=message):
                open_source_reader(reader.reader._snapshot, reader.split, cursor=None,
                                   services=reader.services, **options, register_opening=register_opening)
        assert opened == []


def test_memory_soft_flush_keeps_original_partial_without_another_pull():
    with memory_source(5, rows=4) as (reader, _):
        assert reader.next_chunk(max_records=1, deadline_ms=100) == ('pending', None, 1)
        reader.services.clock_ms = lambda: 11
        status, chunk, _ = reader.next_chunk(max_records=20, deadline_ms=100)
        assert status == 'chunk' and chunk.row_count == 1 and reader.reader._next_sequence == 1
