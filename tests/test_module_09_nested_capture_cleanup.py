"""The original capture parent retains partial real borrows until cleanup exits."""
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow import PartitionWork
from demiflow.execution.contracts.dataflow_codec import compute_chunk_work_id
from demiflow.execution.worker import snapshot, chunk_snapshot
from demiflow.execution.worker.source_chunks import advance_source_chunk
from test_chunk_cut_contract import cut
from test_chunk_source_reader import memory_source
from test_chunk_source_runtime import original_runner
from test_chunk_snapshot_material import actual_peer_input


def test_partial_source_acquisition_keeps_failed_borrow_and_closes_independent_hold(monkeypatch):
    with memory_source(3, rows=1, window=3) as (reader, peer):
        runner = original_runner(reader, peer)
        source = PartitionWork('demiflow.partition_work.v1', 'e' * 64, 'source-stage', 'source',
                               (reader.split.split_id,), (), None)
        runner._work_binding = source, 1
        runner.services = NS(work=source)
        executor = runner.e
        executor.assignment = NS(lease=NS(allocation_id='source', boot_id='source-boot',
            stage_id=source.stage_id, partition_ids=(source.partition_id,)),
            stages=(NS(stage_id=source.stage_id, partitions=(source.partition_id,)),))
        executor._physical = NS(chunk_policies={reader.policy.domain_id: reader.policy})
        chunks = []
        for _ in range(3):
            advance_source_chunk(runner, reader.split.source_id, reader.split.split_id,
                                 reader, max_records=1, deadline_ms=100)
            chunk = next(iter(reader._ready.values()))[0]
            chunks.append(chunk)
            reader.accept_chunk(chunk)
        children = tuple(PartitionWork('demiflow.partition_work.v1', compute_chunk_work_id('action', 0,
            'map-stage', 'map', chunk.domain_id, 0, chunk.chunk_ordinal),
            'map-stage', 'map', (), (chunk.input_ref,), chunk) for chunk in chunks)
        assignments = {source.work_id: ('source', 'source-boot', 1)}
        assignments.update({child.work_id: ('map', 'map-boot', i+2) for i, child in enumerate(children)})
        request = cut(source, *children, work_assignments=assignments)
        original = executor._transport.capture_published
        holds, closes = [], []
        primary = ValueError('third original material cannot be captured')
        def acquire(block, *, owner):
            if len(holds) == 2:
                raise primary
            hold = original(block, owner=owner)
            index, close = len(holds), hold.close
            def release():
                closes.append(index)
                if index == 0 and closes.count(0) == 1:
                    raise RuntimeError('first actual borrow still owned')
                close()
            monkeypatch.setattr(hold, 'close', release)
            holds.append(hold)
            return hold
        monkeypatch.setattr(executor._transport, 'capture_published', acquire)
        def capture(owner, command, *, deadline, captures):
            return chunk_snapshot.capture_source_retained(executor, work=source, epoch=1,
                cut=request, capture_roots=captures)
        monkeypatch.setattr(snapshot, '_capture_snapshot', capture)
        with pytest.raises(ValueError) as failure:
            snapshot.capture_snapshot(runner, object(), deadline=1)
        assert failure.value is primary
        assert 'cleanup remains pending' in primary.__notes__[0]
        assert closes == [0, 1]
        retained, = runner._capture_cleanup_roots
        assert retained.holds[:2] == holds and retained.holds[2] is None
        peer.drain_releases()
        assert [peer._buffers[c.input_ref.peer['key']].sending for c in chunks] == [1, 0, 0]
        assert reader.consumed_through == -1 and reader.reader._next_sequence == 3
        snapshot.close_capture_cleanup_roots(runner)
        assert closes == [0, 1, 0] and not runner._capture_cleanup_roots
        peer.drain_releases()
        assert all(peer._buffers[c.input_ref.peer['key']].sending == 0 for c in chunks)
        for chunk in chunks:
            peer.release(chunk.input_ref.peer['key'])


def test_original_input_parent_owns_borrow_before_helper_returns(monkeypatch):
    with actual_peer_input() as (runner, producer, receiver, block, route):
        work, epoch = runner._work_binding
        runner.e._transport_inputs[(work.work_id, epoch, route['edge_id'], producer.endpoint.identity)] = (
            route, producer.endpoint, True)
        drain = runner._finite_input
        drain.adopt_chunk(work)
        drain.step(max_records=1, deadline_ms=100)
        original = drain._chunk._borrowed.retain
        parent, calls = [], []
        def retain():
            capture, = parent
            assert capture.work is work and capture.holds == [None]
            hold = original()
            close = hold.close
            def release():
                calls.append(True)
                if len(calls) == 1:
                    raise RuntimeError('original input release pending')
                close()
            monkeypatch.setattr(hold, 'close', release)
            return hold
        monkeypatch.setattr(drain._chunk._borrowed, 'retain', retain)
        capture = chunk_snapshot.capture_input(drain._chunk, capture_roots=parent)
        assert parent == [capture] and type(capture.holds) is tuple
        runner._capture_cleanup_roots = parent
        drain.close()
        with pytest.raises(RuntimeError, match='release pending'):
            snapshot.close_capture_cleanup_roots(runner)
        receiver.drain_releases()
        assert receiver._borrows and runner._capture_cleanup_roots == [capture]
        snapshot.close_capture_cleanup_roots(runner)
        receiver.drain_releases()
        assert not receiver._borrows and calls == [True, True]
        assert drain.chunk_snapshot() == dict(member=0, position=0)
        producer.release(block.peer['key'])


def test_output_parent_retains_real_scratch_prefix_until_failed_close_retries(tmp_path, monkeypatch):
    from demiflow.execution.storage import block_capture
    from demiflow.execution.storage.segments import RecordBlocks
    from demiflow.execution.contracts.record_codec import encode_frame
    from test_module_09_record_fixture import record
    from test_runtime_v3_artifact_accounting import store_fixture, consumed
    with store_fixture(tmp_path) as (run, store, port):
        blocks = RecordBlocks(store, port._bounds, 'partition', check_stop=None, partitioned=False)
        row = record({'id': 1}, port._bounds)
        encoded = encode_frame(row, port._bounds)
        blocks.append(row, encoded)
        runner = NS(bounds=port._bounds, e=NS())
        output = NS(_closed=False, _sealed=None, _blocks=blocks, _held=0,
                    rows=blocks.rows, bytes=blocks.bytes, records=(),
                    max_frame_bytes=port._bounds.max_batch_bytes, runner=runner)
        original = block_capture.capture_record_blocks
        roots, closed = [], []
        def capture_blocks(value, **kwargs):
            capture, = roots
            assert capture.blocks is None
            frozen = original(value, **kwargs)
            close = frozen.tail.prefix.close
            def release():
                closed.append(True)
                if len(closed) == 1:
                    raise RuntimeError('original scratch prefix release pending')
                close()
            monkeypatch.setattr(frozen.tail.prefix, 'close', release)
            return frozen
        monkeypatch.setattr(block_capture, 'capture_record_blocks', capture_blocks)
        capture = chunk_snapshot.capture_output(output, capture_roots=roots)
        assert roots == [capture]
        before = consumed(run)
        blocks.close()
        assert before > 0 and consumed(run) == before
        runner._capture_cleanup_roots = roots
        with pytest.raises(RuntimeError, match='scratch prefix release pending'):
            snapshot.close_capture_cleanup_roots(runner)
        assert capture.blocks.tail.prefix.read() == encoded and consumed(run) == before
        snapshot.close_capture_cleanup_roots(runner)
        assert not runner._capture_cleanup_roots
        assert capture.blocks.tail.prefix.closed
        assert capture.blocks.tail.prefix._owner.file.fd is None
        # RecordBlocks closes physical ownership; its original driver still
        # owns staging settlement. A Worker cleanup does not invent a refund.
        assert consumed(run) == before
        assert closed == [True, True]
