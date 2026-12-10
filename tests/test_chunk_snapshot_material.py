"""Original reader holds survive active progress until actual capture saving exits."""
from dataclasses import replace
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.chunk_snapshot import capture_input, persist_input, save_records
from contextlib import contextmanager
from test_chunk_input import actual_peer_input as _actual_peer_input, drain_all, setup_input as _setup_input
from test_module_09_input_quantum import bind_original_handoff


def _bind_original_consumer(runner):
    bind_original_handoff(runner)
    def push(*args):
        runner._push(*args)
        yield from ()  # This fixture's original terminal collects without fanout.
    runner._push_steps = push
    return runner


@contextmanager
def actual_peer_input(*args, **kwargs):
    with _actual_peer_input(*args, **kwargs) as values:
        _bind_original_consumer(values[0])
        yield values


def setup_input(*args, **kwargs):
    return _bind_original_consumer(_setup_input(*args, **kwargs))
from test_runtime_v3_artifact_accounting import store_fixture


def handle_for(runner, store):
    def frame_call(function, *args, retained=0, _frame_retained=0, **kwargs):
        return function(*args, resident_bytes=runner.bounds.max_resident_bytes,
                        retained=retained + max(0, _frame_retained) + (1024 if handle.save_roots else 0), **kwargs)
    handle = NS(work=runner.services.work, save_roots=[], workspace=None,
        services=NS(store=store, bounds=runner.bounds, assignment=None, check_stop=lambda: None),
        physical=NS(policy=NS(store_id=store.store_id), exchanges=(), sources=(), splits=()), graph=NS(nodes=()),
        frame_call=frame_call, check_deadline=lambda: None)
    return handle


def advance_to_first_record(runner):
    # Physical verification consumes the original bounded steps before any
    # business row. Preserve this test's actual partial processed boundary.
    drain = runner._finite_input
    for _ in range(drain._chunk.members[0]['rows'] + 2):
        drain.step(max_records=1, deadline_ms=100)
        if runner.records:
            break
    assert len(runner.records) == 1
    assert drain.chunk_snapshot() == dict(member=0, position=1)


@pytest.mark.parametrize('format', ['records', 'buffer_views', 'record_frames'])
def test_actual_borrow_capture_saves_full_original_input_after_business_reader_advances(tmp_path, format):
    with store_fixture(tmp_path) as (_, store, _), actual_peer_input(format) as values:
        runner, producer, receiver, block, route = values
        drain = runner._finite_input
        drain.adopt_chunk(runner.services.work)
        key = (runner.services.work.work_id, 3, route['edge_id'], producer.endpoint.identity)
        runner.e._transport_inputs[key] = (route, producer.endpoint, True)
        advance_to_first_record(runner)
        frozen = capture_input(drain._chunk, capture_roots=[])
        assert (frozen.member, frozen.read_position, frozen.processed_position) == (0, 1, 1)
        try:
            drain_all(drain)
            runner.records.clear()
            receiver.drain_releases()
            assert receiver._borrows and producer._buffers[block.peer['key']].sending == 1
            assert not runner.e.events[-1].payload['released']
            saved = persist_input(frozen, handle=handle_for(runner, store))
            assert saved['input_cursor']['frame_position'] == saved['processed_input']['frame_position'] == 1
            root, = (ArtifactRef(**ref) for ref in saved['input_cursor']['input_refs'])
            restored = setup_input((root,), store=store, bounds=runner.bounds)
            restored._finite_input.adopt_chunk(restored.services.work, restored_member=0, restored_position=1)
            try:
                drain_all(restored._finite_input)
                assert [row.inline['id'] for row in restored.records] == [1, 2]
                assert [row.sequence for row in restored.records] == [11, 12]
            finally:
                restored._finite_input.close()
                restored.records.clear()
            assert receiver._borrows  # Successful writing does not release the capture holder.
        finally:
            frozen.close()
        receiver.drain_releases()
        assert not receiver._borrows
        assert runner.e.events[-1].payload['released']
        producer.release(block.peer['key'])


def test_capture_cannot_read_unopened_peer_or_capture_another_work():
    with actual_peer_input() as (runner, producer, receiver, block, route):
        drain = runner._finite_input
        drain.adopt_chunk(runner.services.work)
        with pytest.raises(DataflowError, match='actual original borrow'):
            capture_input(drain._chunk, capture_roots=[])
        assert not receiver._borrows and not runner.e.events
        runner._work_binding = (replace(runner.services.work, work_id='f' * 64), 3)
        with pytest.raises(DataflowError, match='work owner'):
            capture_input(drain._chunk, capture_roots=[])
        assert not receiver._borrows


def test_saver_rejects_physical_frame_growth_without_changing_declared_chunk_limit(tmp_path):
    with store_fixture(tmp_path) as (_, store, _), actual_peer_input() as (runner, producer, receiver, block, route):
        drain = runner._finite_input
        drain.adopt_chunk(runner.services.work)
        key = (runner.services.work.work_id, 3, route['edge_id'], producer.endpoint.identity)
        runner.e._transport_inputs[key] = (route, producer.endpoint, True)
        advance_to_first_record(runner)
        row, = runner.records
        with pytest.raises(DataflowError, match='reliable frame bound'):
            save_records((row,), rows=1, logical_bytes=row.encoded_bytes,
                         handle=handle_for(runner, store), maximum_frame_bytes=0)
        assert drain.chunk_snapshot() == dict(member=0, position=1)
        del row


def test_source_already_accepted_material_is_saved_by_its_actual_publisher(tmp_path):
    from demiflow.execution.contracts.dataflow import PartitionWork
    from demiflow.execution.contracts.dataflow_codec import compute_chunk_work_id
    from demiflow.execution.worker.chunk_snapshot import capture_source_retained, persist_source_retained
    from demiflow.execution.worker.source_chunks import advance_source_chunk
    from test_chunk_source_reader import memory_source
    from test_chunk_source_runtime import original_runner
    from test_chunk_cut_contract import cut
    with store_fixture(tmp_path) as (_, store, _), memory_source(1) as (reader, peer):
        runner = original_runner(reader, peer)
        source = PartitionWork('demiflow.partition_work.v1', 'e' * 64, 'source-stage', 'source',
                               (reader.split.split_id,), (), None)
        runner._work_binding = source, 1
        runner.services = NS(work=source)
        e = runner.e
        e.assignment = NS(lease=NS(allocation_id='source', boot_id='source-boot',
                                   stage_id='original-birth-stage', partition_ids=('birth-partition',)),
                          stages=(NS(stage_id=source.stage_id, partitions=(source.partition_id,)),))
        e._physical = NS(chunk_policies={reader.policy.domain_id: reader.policy},
                         checkpoint_storage_bytes=reader.services.bounds.max_spill_bytes)
        advance_source_chunk(runner, reader.split.source_id, reader.split.split_id,
                             reader, max_records=1, deadline_ms=10)
        chunk = reader._ready[0][0]
        reader.accept_chunk(chunk)
        assert not reader._ready and reader.consumed_through == -1
        child = PartitionWork('demiflow.partition_work.v1', compute_chunk_work_id('action', 0,
            'map-stage', 'map', chunk.domain_id, 0, 0), 'map-stage', 'map', (), (chunk.input_ref,), chunk)
        request = cut(source, child, work_assignments={source.work_id: ('source', 'source-boot', 1),
                                                       child.work_id: ('other', 'other-boot', 2)})
        frozen = capture_source_retained(e, work=source, epoch=1, cut=request, capture_roots=[])
        try:
            assert frozen.chunks == (chunk,) and peer._buffers[chunk.input_ref.peer['key']].sending == 1
            handle = handle_for(runner, store)
            handle.physical = e._physical
            saved, = persist_source_retained(frozen, handle=handle)
            assert type(saved.input_ref) is ArtifactRef and saved.input_ref != chunk.input_ref
            assert (saved.domain_id, saved.split_ordinal, saved.chunk_ordinal,
                    saved.start_cursor, saved.end_cursor, saved.row_count) == (
                    chunk.domain_id, chunk.split_ordinal, chunk.chunk_ordinal,
                    chunk.start_cursor, chunk.end_cursor, chunk.row_count)
            assert saved.encoded_bytes > chunk.encoded_bytes  # Real frame bytes, not logical payload.
            assert reader.consumed_through == -1 and not reader._ready
            assert peer._buffers[chunk.input_ref.peer['key']].sending == 1
            with pytest.raises(DataflowError, match='physical owner'):
                capture_source_retained(e, work=source, epoch=2, cut=request, capture_roots=[])
            restored = setup_input((saved.input_ref,), store=store, bounds=runner.bounds)
            restored._finite_input.adopt_chunk(restored.services.work)
            try:
                drain_all(restored._finite_input)
                assert [row.inline['id'] for row in restored.records] == [0]
            finally:
                restored._finite_input.close()
                restored.records.clear()
        finally:
            frozen.close()
        peer.drain_releases()
        assert reader.consumed_through == -1
        assert peer._buffers[chunk.input_ref.peer['key']].sending == 0
        peer.release(chunk.input_ref.peer['key'])


def test_partial_output_snapshot_keeps_only_the_fixed_original_prefix(tmp_path):
    from demiflow.execution.worker.chunk_snapshot import capture_output, persist_output
    from demiflow.execution.contracts.dataflow import clone_record
    from test_module_09_record_fixture import record
    with store_fixture(tmp_path) as (_, store, _):
        from test_runtime_v3_x import make_bounds
        bounds = make_bounds()
        rows = tuple(clone_record(record({'id': i}, bounds), sequence=i) for i in range(3))
        runner = NS(bounds=bounds, services=NS(work=NS(partition_id='p')), e=NS())
        output = NS(_closed=False, _sealed=None, _blocks=None, _held=1024,
                    rows=2, bytes=sum(r.encoded_bytes for r in rows[:2]), records=rows[:2],
                    max_frame_bytes=bounds.max_batch_bytes, runner=runner)
        capture = capture_output(output, capture_roots=[])
        output.records = rows
        output.rows = 3
        saved = persist_output(capture, handle=handle_for(runner, store))
        assert saved['rows'] == 2 and output.rows == 3
        restored = setup_input((ArtifactRef(**saved['root_ref']),), store=store, bounds=bounds)
        restored._finite_input.adopt_chunk(restored.services.work)
        try:
            drain_all(restored._finite_input)
            assert [row.inline['id'] for row in restored.records] == [0, 1]
        finally:
            restored._finite_input.close()
        capture.close()


def test_original_saver_writes_v3_body_and_authenticates_the_same_fixed_progress(tmp_path):
    import time
    from demiflow.execution.worker.snapshot import SnapshotHandle, persist_snapshot
    from demiflow.execution.worker.chunk_snapshot import captured_progress
    from demiflow.execution.contracts.local_boundary import local_boundary_digest
    from demiflow.execution.contracts.checkpoint_control import CheckpointCaptureCommand
    from demiflow.execution.exchange.local_capture import read_saved_boundary
    from demiflow.execution.exchange.dataflow_state import ChannelSetState
    from test_chunk_cut_contract import cut
    with store_fixture(tmp_path) as (_, store, _), actual_peer_input() as values:
        runner, producer, receiver, block, route = values
        drain, work = runner._finite_input, runner.services.work
        drain.adopt_chunk(work)
        key = (work.work_id, 3, route['edge_id'], producer.endpoint.identity)
        runner.e._transport_inputs[key] = (route, producer.endpoint, True)
        advance_to_first_record(runner)
        frozen = capture_input(drain._chunk, capture_roots=[])
        request = cut(work, work_assignments={work.work_id: ('allocation', 'boot', 3)})
        command = CheckpointCaptureCommand(request, 'c' * 64, 'business', work.work_id, 3, 5000, None)
        progress = captured_progress(work, input_capture=frozen, output_capture=None,
                                     source_captures=(), retained_capture=None, bounds=runner.bounds)
        prefix = dict(inputs=[], outputs=[], output_positions=[])
        digest = local_boundary_digest(cut_id=request.cut_id, work_id=work.work_id, plan_revision=0,
            inputs=[], outputs=[], pending_inputs=[], state_digests={}, bounds=runner.bounds,
            prefix=prefix, chunk_progress=progress)
        services = NS(store=store, bounds=runner.bounds, check_stop=lambda: None,
                      assignment=NS(stages=(), lease=NS(allocation_id='allocation', boot_id='boot')))
        physical = NS(plan_revision=0, policy=NS(store_id=store.store_id),
                      exchanges=(), sources=(), splits=(), stages=runner.e._physical.stages)
        handle = SnapshotHandle(command, work, services, time.monotonic()+5, digest, (), (), {}, (),
            ChannelSetState((), bounds=runner.bounds),
            b'{"closed_inputs": [], "emitted_eoi": [], "durable_deliveries": {}, "consumed_deliveries": {}, "transport_tails": {}}',
            None, None, None, False, (), (),
            frozen.retained_bytes, prefix=prefix, physical=physical, graph=NS(nodes=(), edges=()),
            chunk_input=frozen, chunk_progress=progress)
        try:
            drain_all(drain)
            runner.records.clear()
            value = persist_snapshot(handle)
            assert value.schema == 'demiflow.dataflow_cut_contribution.v6'
            assert value.local_boundary_ref.media_type == 'application/x-demiflow-local-boundary-v3'
            boundary, checked = read_saved_boundary(value, work=work, graph=handle.graph,
                physical=physical, store=store, bounds=runner.bounds)
            assert checked == digest
            assert boundary['chunk_state']['processed_input']['frame_position'] == 1
            assert receiver._borrows  # Saving and its contribution do not end original physical holds.
            changed = replace(work, input_refs=(replace(block, block_id='f' * 64),))
            with pytest.raises(DataflowError, match='input membership'):
                read_saved_boundary(value, work=changed, graph=handle.graph,
                    physical=physical, store=store, bounds=runner.bounds)
        finally:
            handle.close_roots()
        receiver.drain_releases()
        assert not receiver._borrows
        producer.release(block.peer['key'])
