"""Real original artifact/peer readers; production chunk startup remains closed."""
from contextlib import contextmanager
from dataclasses import replace
from types import SimpleNamespace
import threading

import numpy as np
import pytest

from demiflow.execution.contracts.dataflow import (
    PartitionWork, TransferBlock, TransportEndpoint, describe_buffer_block, clone_record,
)
from demiflow.execution.contracts.dataflow_codec import compute_chunk_work_id, RECORDS_MEDIA
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import encode_frame
from demiflow.execution.contracts.transport import endpoint_document, decode_transport_binding
from demiflow.execution.exchange.dataflow_transport import PeerBuffers
from demiflow.execution.storage.segments import SegmentForest
from demiflow.execution.worker.finite_input import FiniteInputDrain
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
from demiflow.execution.worker.transport import WorkerTransport
from test_chunk_contract import chunk, policy
from test_chunk_physical_candidate import stage, edge
from test_module_09_record_fixture import record
from test_runtime_v3_x import make_bounds
from test_runtime_v3_artifact_accounting import store_fixture


class Holder:
    pass


def setup_input(refs, *, store=None, bounds=None, mode='memory_incremental', peer=None):
    bounds = bounds or make_bounds(max_row_bytes=4096, max_resident_bytes=4*1024**2)
    first, second = stage('source-stage', 'd'*64), stage('stage-1', 'e'*64)
    lineage = chunk()  # The actual upstream output may have 0, 1 or 4 rows.
    cp = policy(occurrences=('d'*64, 'e'*64), handoff_mode=mode, max_rows=2,
        max_input_bytes=bounds.max_resident_bytes, max_chunk_resident_bytes=bounds.max_resident_bytes,
        max_chunk_spill_bytes=0 if mode == 'memory_incremental' else bounds.max_spill_bytes,
        max_chunk_metadata_bytes=bounds.max_control_bytes)
    spec = edge(first, second, chunk_domain_id=cp.domain_id, mode=mode)
    work = PartitionWork('demiflow.partition_work.v1', compute_chunk_work_id('action-1', 0,
        second.stage_id, second.partitions[0], cp.domain_id, 0, 0), second.stage_id,
        second.partitions[0], (), tuple(refs), lineage)
    services = SimpleNamespace(work=work, assignment_epoch=3, bounds=bounds,
        store=store, assignment=SimpleNamespace(stages=(second,)), check_stop=lambda: None)
    executor = Holder()
    executor._physical = SimpleNamespace(chunk_policies={cp.domain_id: cp}, stages=(first, second))
    executor._node_specs = {'e'*64: SimpleNamespace(kind='transform')}
    logical = SimpleNamespace(edge_id=spec.edge_id, producer='d'*64, consumer='e'*64, input_port='in')
    executor._graph = SimpleNamespace(edges=(logical,))
    executor._input_specs = (spec,)
    executor._transport_inputs = {}
    executor._instance_services = SimpleNamespace(bounds=bounds)
    executor._identity = lambda: dict(run_id='run', attempt=1, fence='fence', allocation_id='reader',
        boot_id='reader-boot', plan_revision=0, scope_id='scope', controller_epoch=1)
    executor.events = []
    executor._mailbox = SimpleNamespace(send=executor.events.append)
    runner = SimpleNamespace(e=executor, services=services, _work_binding=(work, 3),
        bounds=bounds, partition=work.partition_id, _exchange={spec.edge_id: spec},
        _cut=None, _paused=False, _checkpoint_window=None, _finished_inputs=set(),
        input_ready=lambda *args: True, _peer=peer)
    runner.records = []
    runner._push = lambda occurrence, port, value: runner.records.append(value)
    def frame_call(fn, *args, **kwargs):
        retained = kwargs.pop('_frame_retained', 0)
        kwargs.pop('_frame_check_stop', None)
        kwargs.pop('_frame_reader_growth', None)
        return fn(*args, resident_bytes=bounds.max_resident_bytes, retained=retained, **kwargs)
    runner._frame_call = frame_call
    runner._transfer_records = WorkerGraphRunner._transfer_records.__get__(runner)
    from test_module_09_input_quantum import bind_original_handoff
    bind_original_handoff(runner)
    def push_steps(occurrence, port, record):
        runner._push(occurrence, port, record)
        yield from ()
    runner._push_steps = push_steps
    runner._finite_input = FiniteInputDrain(runner)
    if peer is not None:
        executor._transport = WorkerTransport(executor, peer)
    return runner


def drain_all(drain):
    for _ in range(32):
        drain.step(max_records=1, deadline_ms=100)
        if drain.chunk_eof:
            return
    pytest.fail('original bounded chunk input did not reach its actual EOF')


@pytest.mark.parametrize('count', [0, 1, 4])
def test_durable_actual_upstream_rows_and_partial_restore_do_not_use_source_count(tmp_path, count):
    with store_fixture(tmp_path) as (_, store, port):
        bounds = make_bounds(max_row_bytes=4096, max_resident_bytes=4*1024**2)
        forest = SegmentForest(store, bounds)
        for i in range(count):
            row = clone_record(record({'id': i}, bounds), sequence=7+i)
            raw = encode_frame(row, bounds)
            leaf = store.put(iter([raw]), max_bytes=len(raw), media_type=RECORDS_MEDIA)
            forest.append(leaf, rows=1)
        root = forest.seal()
        runner = setup_input((root,), store=store, bounds=bounds, mode='durable_incremental')
        work = runner.services.work
        drain = runner._finite_input
        drain.adopt_chunk(work)
        drain.adopt_chunk(work)
        assert drain._chunk.members[0]['rows'] == count and work.chunk.row_count == 2
        if count:
            for _ in range(count+3):
                drain.step(max_records=1, deadline_ms=100)
                if runner.records:
                    break
            assert drain.chunk_snapshot() == dict(member=0, position=1)
        cursor = drain.chunk_snapshot()
        before = [r.inline['id'] for r in runner.records]
        drain.close()
        # Restore uses the same actual roots and partial member cursor. It does
        # not re-run the original source or the already processed callback.
        restored = setup_input((root,), store=store, bounds=bounds, mode='durable_incremental')
        rd = restored._finite_input
        rd.adopt_chunk(restored.services.work, restored_member=cursor['member'], restored_position=cursor['position'])
        drain_all(rd)
        assert before + [r.inline['id'] for r in restored.records] == list(range(count))
        assert [r.sequence for r in restored.records] == list(range(7+len(before), 7+count))
        assert not runner._finished_inputs and not restored._finished_inputs
        from demiflow.execution.contracts.chunk_boundary import INPUT_SCHEMA
        snapshot = rd.snapshot()
        assert snapshot['schema'] == INPUT_SCHEMA
        assert snapshot['work_id'] == work.work_id
        assert snapshot['member_index'] == 1 and snapshot['frame_position'] == 0
        resumed = setup_input((root,), store=store, bounds=bounds, mode='durable_incremental')
        resumed._finite_input.restore(snapshot)
        drain_all(resumed._finite_input)
        assert not resumed.records
        resumed._finite_input.close()
        rejected = setup_input((root,), store=store, bounds=bounds, mode='durable_incremental')
        with pytest.raises(DataflowError, match='Unknown original chunk input cursor'):
            rejected._finite_input.restore(dict(snapshot, schema='unversioned'))
        rd.close()
        with pytest.raises(DataflowError, match='actual upstream'):
            setup_input((root,), store=store, bounds=bounds, mode='durable_incremental')._finite_input.adopt_chunk(
                work, restored_position=count+1)


@contextmanager
def actual_peer_input(format='records', *, count=3):
    bounds = make_bounds(max_row_bytes=4096, max_resident_bytes=4*1024**2)
    endpoint = lambda who: TransportEndpoint(who, None, who+'-boot', 'local', 'same-process',
        None, ('local_ref', 'local_channel'), ('records', 'buffer_views', 'record_frames'))
    producer = PeerBuffers(bounds=bounds, serve=False, endpoint=endpoint('producer'))
    receiver = PeerBuffers(bounds=bounds, serve=False, endpoint=endpoint('reader'))
    producer.bind_peer(receiver.endpoint, shared_allowed=True)
    receiver.bind_peer(producer.endpoint, shared_allowed=True)
    rows = tuple(clone_record(record({'id': i, 'array': np.arange(4)}, bounds), sequence=i+10) for i in range(count))
    if format == 'records':
        body = rows
    elif format == 'buffer_views':
        body = describe_buffer_block(rows, bounds=bounds)
        assert body is not None
    else:
        body = b''.join(encode_frame(row, bounds) for row in rows)
    locator = producer.put(body, format=format, row_count=count,
        encoded_bytes=sum(row.encoded_bytes for row in rows), carriers=('local_ref', 'local_channel'), deadline_ms=1000)
    block = TransferBlock('demiflow.transfer_block.v1', 'a'*64, count,
        sum(row.encoded_bytes for row in rows), None, locator)
    runner = setup_input((block,), bounds=bounds, peer=receiver)
    work, epoch = runner._work_binding
    spec, = runner.e._input_specs
    route = dict(edge_id=spec.edge_id, route_epoch=spec.route_epoch,
        target_partition=work.partition_id, producer_partition=spec.producer_partitions[0],
        producer_work_id='f'*64, producer_assignment_epoch=1,
        receiver_work_id=work.work_id, receiver_assignment_epoch=epoch)
    try:
        yield runner, producer, receiver, block, route
    finally:
        runner._finite_input.close()
        runner.records.clear()
        receiver.drain_releases()
        receiver.close(deadline_ms=1000, cancelled=True)
        producer.close(deadline_ms=1000, cancelled=True)


@pytest.mark.parametrize('format', ['records', 'buffer_views', 'record_frames'])
def test_memory_chunk_partial_prefix_and_actual_view_lifetime(format):
    with actual_peer_input(format) as (runner, producer, receiver, block, route):
        drain, work = runner._finite_input, runner.services.work
        drain.adopt_chunk(work)
        assert not receiver._borrows  # Registration is not reading or adoption.
        assert drain.step(max_records=1, deadline_ms=100) == 0
        assert not receiver._borrows and not runner.records
        key = (work.work_id, 3, route['edge_id'], producer.endpoint.identity)
        runner.e._transport_inputs[key] = (route, producer.endpoint, True)
        # Full physical validation, including EOF, consumes the same original
        # quantum. No logical progress or callback precedes that validation.
        for _ in range(block.row_count):
            assert drain.step(max_records=1, deadline_ms=100) == 1
            assert not runner.records and not runner.e.events
            assert drain.chunk_snapshot() == dict(member=0, position=0)
        assert drain.step(max_records=1, deadline_ms=100) == 1
        assert not runner.records
        admitted = runner.e.events[-1].payload
        assert admitted['consumed_rows'] == 0 and admitted['admitted'] is True and admitted['released'] is False
        drain.step(max_records=1, deadline_ms=100)
        assert len(runner.records) == 1
        first = runner.e.events[-1].payload
        assert first['consumed_rows'] == 1 and first['admitted'] is True and first['released'] is False
        drain_all(drain)
        assert [r.inline['id'] for r in runner.records] == [0, 1, 2]
        final = runner.e.events[-1].payload
        assert final['consumed_rows'] == 3 and final['admitted'] is True
        assert not runner._finished_inputs
        if format != 'record_frames':
            held = runner.records[0].inline['array'][1:]
            runner.records.clear()
            receiver.drain_releases()
            assert receiver._borrows and producer._buffers[block.peer['key']].sending == 1
            assert not runner.e.events[-1].payload['released']
            del held
        else:
            runner.records.clear()
        receiver.drain_releases()
        assert not receiver._borrows and producer._buffers[block.peer['key']].sending == 0
        assert runner.e.events[-1].payload['released'] is True
        producer.release(block.peer['key'])


def test_versioned_input_binding_uses_actual_producer_partition_and_rejects_old_shape():
    with actual_peer_input() as (runner, producer, receiver, block, route):
        command = dict(schema='demiflow.transport_binding.v2', kind='bind_transport',
            operation_id='c'*64, producer=endpoint_document(producer.endpoint),
            receiver=endpoint_document(receiver.endpoint), shared_allowed=True, routes=[route])
        assert decode_transport_binding(command)[-1][0]['producer_partition'] == 'source-stage-0'
        old = dict(command)
        del old['schema']
        with pytest.raises(DataflowError, match='unexpected fields'):
            decode_transport_binding(old)
        legacy_route = {key: value for key, value in route.items() if key != 'producer_partition'}
        assert 'producer_partition' not in decode_transport_binding(dict(old, routes=[legacy_route]))[-1][0]
        with pytest.raises(DataflowError, match='unexpected fields'):
            decode_transport_binding(dict(command, routes=[legacy_route]))
        executor = runner.e
        executor._control_lock = threading.RLock()
        executor._peer, executor._closed = receiver, False
        executor.assignment = SimpleNamespace(lease=SimpleNamespace(allocation_id='reader', boot_id='reader-boot'))
        executor._work_binding = runner._work_binding
        executor._transport_routes, executor._transport_inputs = {}, {}
        executor._max_pending = 8
        DataflowWorkerExecutor._bind_transport(executor, command)
        assert len(executor._transport_inputs) == 1
        with pytest.raises(DataflowError, match='producer partition'):
            DataflowWorkerExecutor._bind_transport(executor, dict(command, routes=[dict(route, producer_partition='other')]))
        assert len(executor._transport_inputs) == 1


def test_durable_corruption_is_rejected_before_any_business_callback(tmp_path):
    with store_fixture(tmp_path) as (_, store, port):
        bounds = make_bounds(max_row_bytes=4096, max_resident_bytes=4*1024**2)
        raw = encode_frame(record({'id': 1}, bounds), bounds)
        leaf = store.put(iter([raw]), max_bytes=len(raw), media_type=RECORDS_MEDIA)
        forest = SegmentForest(store, bounds)
        forest.append(leaf, rows=1)
        root = forest.seal()
        path = store.root / store.store_id / 'objects' / leaf.digest
        payload = path.read_bytes()
        assert b':1}' in payload
        path.write_bytes(payload.replace(b':1}', b':2}', 1))
        runner = setup_input((root,), store=store, bounds=bounds, mode='durable_incremental')
        runner._finite_input.adopt_chunk(runner.services.work)
        try:
            with pytest.raises(DataflowError, match='bytes do not match'):
                drain_all(runner._finite_input)
            assert not runner.records
            assert runner._finite_input.chunk_snapshot() == dict(member=0, position=0)
        finally:
            runner._finite_input.close()


def test_memory_count_mismatch_is_rejected_before_callbacks_or_admission():
    with actual_peer_input() as (runner, producer, receiver, block, route):
        bad = replace(block, row_count=2)
        runner.services.work = replace(runner.services.work, input_refs=(bad,))
        runner._work_binding = runner.e._work_binding = (runner.services.work, 3)
        key = (runner.services.work.work_id, 3, route['edge_id'], producer.endpoint.identity)
        runner.e._transport_inputs[key] = (route, producer.endpoint, True)
        runner._finite_input.adopt_chunk(runner.services.work)
        for _ in range(bad.row_count):
            assert runner._finite_input.step(max_records=1, deadline_ms=100) == 1
            assert not runner.records and not runner.e.events
        with pytest.raises(DataflowError, match='declared output'):
            runner._finite_input.step(max_records=1, deadline_ms=100)
        assert not runner.records and not runner.e.events


def test_foreign_work_and_restored_member_cannot_borrow_or_advance():
    with actual_peer_input() as (runner, producer, receiver, block, route):
        drain, work = runner._finite_input, runner.services.work
        with pytest.raises(DataflowError, match='assigned work'):
            drain.adopt_chunk(replace(work, input_refs=(replace(block, block_id='f'*64),)))
        for member, position in ((True, 0), (0, True), (2, 0), (1, 1), (0, 4)):
            with pytest.raises(DataflowError):
                drain.adopt_chunk(work, restored_member=member, restored_position=position)
        assert not receiver._borrows and drain._chunk is None
        drain.adopt_chunk(work, restored_position=1)
        with pytest.raises(DataflowError, match='changed after'):
            drain.adopt_chunk(work)
        assert not receiver._borrows


def test_partial_reader_close_preserves_cursor_and_never_consumes_unread_tail():
    with actual_peer_input() as (runner, producer, receiver, block, route):
        key = (runner.services.work.work_id, 3, route['edge_id'], producer.endpoint.identity)
        runner.e._transport_inputs[key] = (route, producer.endpoint, True)
        drain = runner._finite_input
        drain.adopt_chunk(runner.services.work)
        for _ in range(block.row_count + 1):
            assert drain.step(max_records=1, deadline_ms=100) == 1
            assert not runner.records
        drain.step(max_records=1, deadline_ms=100)
        held = runner.records[0].inline['array'][1:]
        drain.close()
        runner.records.clear()
        receiver.drain_releases()
        assert receiver._borrows
        assert drain.chunk_snapshot() == dict(member=0, position=1)
        assert not drain.chunk_eof
        assert all(item.payload['admitted'] and not item.payload['released'] for item in runner.e.events)
        assert runner.e.events[-1].payload['consumed_rows'] == 1
        del held
        receiver.drain_releases()
        assert not receiver._borrows
        # Actual view exit reports release, without advancing consumption or
        # retiring the original publisher's separate chunk-domain custody.
        assert block.peer['key'] in producer._buffers
        assert runner.e.events[-1].payload['released'] is True
        assert runner.e.events[-1].payload['consumed_rows'] == 1
