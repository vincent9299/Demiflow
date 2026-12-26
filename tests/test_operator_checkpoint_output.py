"""Original output roots cross admission, one saver and exact route replay."""
import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.exchange.operator_replay import OperatorReplay
from demiflow.execution.worker.operator_output import OperatorOutputBuffer
from test_checkpoint_plan_storage import prepared
from test_operator_checkpoint_worker import controller, slot, receive
from test_runtime_v3_d import make_record
from test_runtime_v3_x import make_bounds


def buffer(bounds, *, unit_id='a'*64, max_rows=3, frame_call=None, workspace=None):
    return OperatorOutputBuffer(unit_id=unit_id, bounds=bounds, memory_bytes=bounds.max_resident_bytes,
        max_rows=max_rows, frame_call=frame_call or (lambda fn, *a, **k: fn(*a, **k)), workspace=workspace)


def stream(target):
    return dict(producer_unit_id='a'*64, edge_id='fanout', output_port='out',
                target_partition=target, route_epoch=0)


def test_original_delta_transfers_once_and_replays_each_fanout_selection(tmp_path):
    with prepared(tmp_path, data.range(3)) as (execution, _):
        bounds = execution._bounds
        live = buffer(bounds)
        old = make_record(41, {'answer': 'expensive original'}, bounds)
        new = make_record(41, {'answer': 'different answer'}, bounds)
        routes = [stream('p0'), stream('p1')]
        from demiflow.execution.contracts.operator_checkpoint import operator_stream_id
        assert live.append(old, streams=routes) == (0, tuple((operator_stream_id(route), 0) for route in routes))
        assert live.append(old, streams=routes[1:]) == (1, ((operator_stream_id(routes[1]), 1),))
        frozen = live.capture()
        live.accept(frozen)
        assert not live.rows and len(frozen.rows) == 2
        assert live.append(new, streams=routes[:1]) == (2, ((operator_stream_id(routes[0]), 1),))
        try:
            saved = frozen.persist(store=execution._store, partition_id='p', check_stop=lambda: None,
                frame_call=lambda fn, *a, **k: fn(*a, resident_bytes=bounds.max_resident_bytes, **k))
            assert len(saved) == 2
            from demiflow.execution.contracts.operator_checkpoint_spec import validate_operator_output_limits
            limits = dict(output_streams=2, output_ranges=2, output_segments=2)
            validate_operator_output_limits(saved, limits=limits)
            for name in limits:
                with pytest.raises(DataflowError, match='sealed owner counts'):
                    validate_operator_output_limits(saved, limits={**limits, name: 1})
            for output in saved:
                replay = OperatorReplay(output['segments'][0], stream=output['stream'], represented=[],
                                        store=execution._store, bounds=bounds)
                actual = list(replay)
                expected = [0] if output['stream']['target_partition'] == 'p0' else [0, 1]
                assert actual == [(old, ordinal) for ordinal in expected]
            assert live.rows[0][2] is new
        finally:
            frozen.close(); live.close()


@pytest.mark.parametrize('reader_bytes', [512, 2 << 20])
def test_output_save_enforces_both_reader_and_worker_limits(reader_bytes):
    bounds = make_bounds(max_resident_bytes=1 << 20)
    limits = {'format_capacity_bytes': reader_bytes, 'save_bytes': 65536, 'output_streams': 1}
    live = OperatorOutputBuffer(unit_id='a'*64, bounds=bounds, memory_bytes=65536,
        max_rows=2, frame_call=lambda fn, *a, **k: fn(*a, **k), limits=limits)
    frozen = live.capture()
    try:
        assert frozen.frame_capacity_bytes == min(reader_bytes, bounds.max_resident_bytes)
        assert limits['format_capacity_bytes'] == reader_bytes
    finally:
        frozen.close()
        live.close()


def test_rejected_capture_keeps_live_delta_and_full_buffer_backpressures():
    bounds = make_bounds(); live = buffer(bounds, max_rows=2)
    original = make_record(7, {'x': 1}, bounds)
    live.append(original, streams=[stream('p0')])
    stale = live.capture()
    live.append(original, streams=[stream('p0')])
    with pytest.raises(DataflowError, match='no longer matches'):
        live.accept(stale)
    stale.close()
    with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
        live.append(original, streams=[stream('p0')])
    assert len(live.rows) == 2 and live.next_positions == {'out': 2}
    live.close()


def test_sparse_routes_keep_dense_progress_and_exact_originals_across_save_and_restore(tmp_path):
    from demiflow.execution.contracts.operator_checkpoint import decode_operator_output, operator_stream_id
    from demiflow.execution.worker.operator_output import merge_operator_output_deltas
    from demiflow.execution.contracts.dataflow import thaw_json
    with prepared(tmp_path, data.range(23)) as (execution, _):
        bounds, outputs, expected = execution._bounds, (), {'p0': [], 'p1': []}
        live = buffer(bounds, max_rows=3)
        try:
            for start, end in ((0, 11), (11, 23)):
                for index in range(start, end):
                    target = 'p0' if index % 3 == 0 else 'p1'
                    route = stream(target)
                    record = make_record(41, {'original': index}, bounds)
                    assert live.append(record, streams=[route]) == (
                        index, ((operator_stream_id(route), len(expected[target])),))
                    expected[target].append(record)
                    if len(live.rows) == 3 or index == end - 1:
                        frozen = live.capture(); live.accept(frozen)
                        try:
                            delta = frozen.persist(store=execution._store, partition_id='p', check_stop=lambda: None,
                                frame_call=lambda fn, *a, **k: fn(*a, resident_bytes=bounds.max_resident_bytes, **k))
                            outputs = merge_operator_output_deltas(outputs, delta, unit_id='a' * 64, bounds=bounds)
                        finally:
                            frozen.close()
                if end == 11:
                    live.close()
                    live = OperatorOutputBuffer(unit_id='a' * 64, bounds=bounds,
                        memory_bytes=bounds.max_resident_bytes, max_rows=3,
                        frame_call=lambda fn, *a, **k: fn(*a, **k),
                        next_positions={'out': end}, previous=outputs)
            for output in outputs:
                target = output['stream']['target_partition']
                assert output['coverage'] == ((0, len(expected[target])),)
                assert live.next_stream_positions[operator_stream_id(output['stream'])] == len(expected[target])
                actual = []
                for descriptor in output['segments']:
                    actual.extend(OperatorReplay(descriptor, stream=output['stream'], represented=[[0, 2]],
                        store=execution._store, bounds=bounds))
                assert sorted(actual, key=lambda pair: pair[1]) == list(zip(expected[target][2:], range(2, len(expected[target]))))
                bad = thaw_json(output)
                bad['segments'][0]['route_start'] += 1
                with pytest.raises(DataflowError, match='dense route'):
                    decode_operator_output(bad, bounds=bounds)
        finally:
            live.close()


def test_byte_bounded_window_packs_small_rows_and_backpressures_wide_rows_before_retaining():
    from dataclasses import replace
    bounds = replace(make_bounds(), max_row_bytes=32768, max_batch_bytes=65536)
    route = [stream('p0')]
    def window():
        return OperatorOutputBuffer(unit_id='a' * 64, bounds=bounds, memory_bytes=40960,
            max_rows=16, frame_call=lambda fn, *args, **kwargs: fn(*args, **kwargs))
    small = window()
    try:
        for index in range(16):
            small.append(make_record(index, {'id': index}, bounds), streams=route)
        assert len(small.rows) == 16 and small.retained_bytes <= small.memory_bytes
        with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
            small.append(make_record(16, {'id': 16}, bounds), streams=route)
        assert small.next_positions == {'out': 16}
    finally:
        small.close()
    wide = window()
    try:
        wide.append(make_record(0, {'value': 'x' * 22000}, bounds), streams=route)
        before = wide.retained_bytes
        with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
            wide.append(make_record(1, {'value': 'y' * 22000}, bounds), streams=route)
        assert len(wide.rows) == 1 and wide.next_positions == {'out': 1}
        assert wide.retained_bytes == before and wide.needs_save
    finally:
        wide.close()


def test_output_only_candidate_uses_original_work_port_and_closes_scoped_writer(tmp_path):
    import time
    from test_operator_checkpoint_storage import worker_store
    from demiflow.execution.contracts.operator_checkpoint import operator_unit_id
    with worker_store(tmp_path) as (execution, ledger, candidate, work, client, _, wire):
        bounds = execution._bounds
        original = execution._store.with_journal(client)
        unit_id = operator_unit_id(candidate['unit'], bounds=bounds)
        live = buffer(bounds, unit_id=unit_id)
        edge = next(edge for edge in execution._graph.edges if edge.producer == candidate['unit']['occurrence_id'])
        route = dict(producer_unit_id=unit_id, edge_id=edge.edge_id, output_port=edge.output_port,
            target_partition=ledger.stages[edge.consumer].partitions[0], route_epoch=0)
        record = make_record(0, {'answer': 'original'}, bounds)
        live.append(record, streams=[route])
        frozen = live.capture()
        live.accept(frozen)
        try:
            saved = frozen.persist_candidate(store=original, candidate=candidate,
                capture_bytes=64 << 10, deadline=time.monotonic() + 10,
                assignment=client._root._grant_assignment)
            part, = saved[0]['segments']
            assert list(OperatorReplay(part, stream=route, represented=[], store=original, bounds=bounds)) == [(record, 0)]
            scoped = frozen.candidate_store
            frozen.close()
            assert frozen.candidate_store is None and scoped._writer_closed
            assert not original._writer_closed
            assert set(wire.frames) == {'demiflow.runtime_wire.v15'}
        finally:
            frozen.close()
            live.close()
            original.close()


def test_post_transfer_submit_failure_cannot_resume_with_missing_output(monkeypatch):
    units, workspace, wake, _ = controller()
    live = buffer(units.bounds)
    live.append(make_record(0, {'x': 1}, units.bounds), streams=[stream('p0')])
    local = slot('local', capture=lambda _: live.capture(), close=lambda value: value.close())
    local.capture_bytes = 16 << 10
    local.accept_capture = live.accept
    units.add(local)
    with local.mutation():
        pass
    monkeypatch.setattr(units.saver, 'submit', lambda *a, **k: (_ for _ in ()).throw(
        DataflowError('CAPACITY_PENDING', 'physical saver startup failed')))
    try:
        with pytest.raises(DataflowError, match='startup failed'):
            units.schedule()
        assert local.failed and not live.rows
        with pytest.raises(DataflowError, match='failed operator'):
            with local.mutation():
                pass
        assert workspace.query() == workspace.limit
    finally:
        units.stop(deadline=units.deadline); live.close()


def test_long_input_flushes_original_outputs_before_its_state_is_snapshotable(tmp_path):
    from types import SimpleNamespace
    from demiflow.execution.contracts.operator_checkpoint import operator_unit_id
    from demiflow.execution.worker.operator_output import OperatorOutputSpool, merge_operator_output_deltas
    from demiflow.execution.compiler_support.capabilities import operator_checkpoint_unit_limits
    # This component exercises a multi-output invocation. Use the original
    # batch adapter's expansion window, not a one-row source cursor proof.
    dataset = data.range(1).map_batches(lambda rows: rows, batch_size=1, batch_format='rows')
    with prepared(tmp_path, dataset) as (execution, _):
        units, workspace, wake, received = controller(size=8 << 20, bounds=execution._bounds)
        active, captured, invocations = [True], [], []
        local = slot('expander', safe=lambda: not active[0], bounds=units.bounds)
        local.capture_bytes = 64 << 10
        unit_id = operator_unit_id(local.unit, bounds=units.bounds)
        physical = execution._physical
        declarations = operator_checkpoint_unit_limits(execution._graph, stages=physical.stages,
            exchanges=physical.exchanges, sources=physical.sources, splits=physical.splits,
            policy=physical.policy, bounds=units.bounds, output_rows=2)
        occurrence = next(node.occurrence_id for node in execution._graph.nodes if node.kind == 'transform')
        declared = declarations[occurrence]
        live = OperatorOutputBuffer(unit_id=unit_id, bounds=units.bounds, memory_bytes=declared['output_bytes'],
            max_rows=2, frame_call=lambda fn, *args, **kwargs: fn(*args, **kwargs),
            workspace=workspace, limits=declared)
        route = dict(stream('p0'), producer_unit_id=unit_id)
        def save(delta, **kwargs):
            return delta.persist(store=execution._store, partition_id='p0', check_stop=lambda: None,
                frame_call=lambda fn, *a, **k: fn(*a, resident_bytes=units.bounds.max_resident_bytes, **k))
        spool = OperatorOutputSpool(live, save=save, metadata_bytes=2 << 20)
        local.output_saver = spool
        def capture(candidate):
            assert not active[0]
            captured.append(candidate)
            return SimpleNamespace(delta=live.capture(), staged=spool.outputs)
        def accept(handle):
            live.accept(handle.delta)
            spool.accept_checkpoint(handle.staged)
        local.capture, local.accept_capture = capture, accept
        local.persist = lambda handle, **kwargs: merge_operator_output_deltas(
            handle.staged, save(handle.delta, **kwargs), unit_id=unit_id, bounds=units.bounds)
        local.close_capture = lambda handle: handle.delta.close()
        units.add(local)
        def expand():
            invocations.append('original invocation')
            for index in range(15):
                yield make_record(77, {'original': index}, units.bounds)
        iterator = expand()
        try:
            for record in iterator:
                with local.mutation():
                    live.append(record, streams=[route])
                if live.needs_save:
                    assert units.schedule()
                    receive(units, wake)
                    assert not live.rows and not received and not captured
                    assert local.current.state == 'admitted'
                    assert local.current.candidate['version'] == 1
                    assert workspace.query() == workspace.limit - spool.metadata_bytes and not units.saver.busy
            active[0] = False
            local.complete()
            assert units.schedule()
            receive(units, wake)
            assert len(captured) == len(received) == len(invocations) == 1
            candidate, outputs = received[0]
            emitted, = outputs
            assert emitted['coverage'] == ((0, 15),) and len(emitted['segments']) == 8
            actual = []
            for segment in emitted['segments']:
                actual.extend(OperatorReplay(segment, stream=emitted['stream'], represented=[],
                    store=execution._store, bounds=units.bounds))
            actual.sort(key=lambda pair: pair[1])
            assert [(record.inline['original'], ordinal) for record, ordinal in actual] == [(i, i) for i in range(15)]
            assert {record.sequence for record, _ in actual} == {77}
            units.confirm(candidate)
            assert local.version == 1 and local.current is None and not spool.outputs
        finally:
            iterator.close()
            units.stop(deadline=units.deadline)
            spool.close()
            live.close()
            assert workspace.query() == workspace.limit
