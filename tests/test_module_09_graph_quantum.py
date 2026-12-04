"""Original recursive push/output calls retain roots across worker quanta."""
from contextvars import ContextVar
import time

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker import snapshot
from test_module_09_delivery_quantum import delivery
from test_runtime_v3_b import _events, _send
from test_runtime_v3_k import rec


def test_two_real_synchronous_kernels_keep_the_original_recursive_call_stack():
    from demiflow.execution.contracts.recovery_contract import identity
    first, second = identity(["first"]), identity(["second"])
    from types import SimpleNamespace as NS
    import threading
    from demiflow.execution.kernels.operator import OperatorKernel
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    from demiflow.execution.contracts.record_codec import retained_records_bytes
    from test_runtime_v3_k import spec, program
    from test_module_09_kernel_work_binding import bound_services as services
    svc = services(programs={
        first: program(lambda row: ({'v': row['v'] + n} for n in range(3))),
        second: program(lambda row: ({'v': row['v'] * 10 + n} for n in range(2)))})
    kernels = {name: OperatorKernel(spec('FlatMapOp', {'occurrence_id': name, 'program': name}),
        services=svc, partition_id='p0') for name in (first, second)}
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner.services, runner.bounds, runner.partition = svc, svc.bounds, 'p0'
    runner._condition = threading.Condition()
    runner._frame_call = lambda function, *args, **kwargs: function(*args, **kwargs)
    runner._peer = NS(pending_record_bytes=lambda records: retained_records_bytes(records, svc.bounds))
    runner._checkpoint_business_calls = set()
    runner._checkpoint_wait_notification = lambda: None
    runner._finished, runner._dirty_metrics, runner._closed_outputs = set(), set(), set()
    runner._direct_collection = None
    runner._track_input_progress, runner._observation_rows = True, 0
    runner._metrics = {name: {'rows_input': 0, 'rows_output': 0} for name in kernels}
    runner.e = NS(_node_specs={name: NS(kind='transform') for name in kernels},
        _kernels={(name, 'p0'): kernel for name, kernel in kernels.items()})
    runner._outgoing = {first: (NS(edge_id='local', consumer=second, input_port='input'),), second: ()}
    iterator = runner._push_steps(first, 'input', rec({'v': 1}))
    try:
        for kernel in kernels.values():
            kernel.start()
            assert kernel._calls is None
        assert next(iterator) == 1
        owner = runner._active_graph
        assert [frame.occurrence for frame in owner.frames] == [first, second]
        assert runner._metrics[first]['rows_output'] == 0
        assert runner._metrics[second]['rows_output'] == 1
        assert owner.retained_bytes() > 8192
        while True:
            before = runner._metrics[second]['rows_output']
            try:
                assert next(iterator) == 1
            except StopIteration:
                break
            assert runner._metrics[second]['rows_output'] - before <= 1
        assert runner._metrics == {first: {'rows_input': 1, 'rows_output': 3},
                                   second: {'rows_input': 3, 'rows_output': 6}}
        assert runner._active_graph is None and owner.closed and not owner.frames
    finally:
        iterator.close()
        for kernel in kernels.values():
            kernel.close()


def test_one_input_multi_output_keeps_original_context_and_ack_boundary(tmp_path, monkeypatch):
    with delivery(tmp_path, monkeypatch) as (_, consumer, command):
        runner = consumer.worker._runner
        (occurrence, _), kernel = next(iter(consumer.worker._kernels.items()))
        context = ContextVar('original-recursive-call', default='outside')
        visited, closed = [], []
        def push(port, record):
            try:
                for index in range(3):
                    visited.append((record.record_id, index, context.get()))
                    yield rec({'x': record.inline['x'], 'part': index})
            finally:
                closed.append(record.record_id)
        monkeypatch.setattr(kernel, 'push', push)
        token = context.set('original')
        try:
            assert consumer.worker.step(max_records=1, deadline_ms=50).processed == 1
        finally:
            context.reset(token)
        owner, graph = runner._active_delivery, runner._active_graph
        assert len(visited) == 1 and graph.frames[0].record is owner.record
        assert graph.frames[0].raw is not None and not closed
        assert graph.retained_bytes() > 0 and not runner._whole_drained()
        with pytest.raises(DataflowError):
            snapshot.capture_snapshot(runner, None, deadline=time.monotonic()+1)
        events = list(_events(consumer))
        assert not any(e.kind == 'ack' and e.payload.get('admitted') for e in events)
        for _ in range(32):
            if runner._active_delivery is None:
                break
            before = len(visited)
            assert consumer.worker.step(max_records=1, deadline_ms=50).processed <= 1
            assert 0 <= len(visited) - before <= 1
            current = _events(consumer)
            if runner._active_delivery is not None:
                assert not any(e.kind == 'ack' and e.payload.get('admitted') for e in current)
            events.extend(current)
        assert runner._active_delivery is runner._active_graph is None
        assert len(visited) == 3 * command['block']['row_count']
        assert {value for _, _, value in visited} == {'original'}
        assert len(closed) == len(set(closed)) == command['block']['row_count']
        assert runner._metrics[occurrence]['rows_output'] == len(visited)
        assert any(e.kind == 'ack' and e.payload.get('admitted') for e in events)
        assert graph.closed and not graph.frames and owner.closed


def test_original_stop_closes_an_unbounded_push_without_another_result(tmp_path, monkeypatch):
    with delivery(tmp_path, monkeypatch) as (_, consumer, _):
        runner = consumer.worker._runner
        (occurrence, _), kernel = next(iter(consumer.worker._kernels.items()))
        visited, closed = [], []
        def push(port, record):
            try:
                index = 0
                while True:
                    visited.append(index)
                    yield rec({'x': index})
                    index += 1
            finally:
                closed.append(True)
        monkeypatch.setattr(kernel, 'push', push)
        consumer.worker.step(max_records=1, deadline_ms=50)
        graph = runner._active_graph
        _send(consumer.worker, {'kind': 'close_output', 'edge_id': consumer.assignment.outputs[0].edge_id})
        consumer.worker.step(max_records=1, deadline_ms=50)
        assert visited == [0] and not closed and occurrence not in runner._finished
        for _ in range(8):
            consumer.worker.step(max_records=1, deadline_ms=50)
            if closed:
                break
        assert visited == [0] and closed == [True]
        assert graph.closed and occurrence in runner._finished


def test_failed_nested_result_close_preserves_real_frame_until_cleanup_retry(tmp_path, monkeypatch):
    with delivery(tmp_path, monkeypatch) as (_, consumer, _):
        runner = consumer.worker._runner
        _, kernel = next(iter(consumer.worker._kernels.items()))
        primary = ValueError('original nested callback failure')
        def push(port, record):
            yield rec({'x': 1})
            raise primary
        monkeypatch.setattr(kernel, 'push', push)
        consumer.worker.step(max_records=1, deadline_ms=50)
        graph = runner._active_graph
        frame = graph.frames[0]
        delivery_owner = runner._active_delivery
        original_reservations, released = delivery_owner.reservations, []
        from types import SimpleNamespace
        def release():
            for value in original_reservations or ():
                value.release()
            released.append(True)
        delivery_owner.reservations = (SimpleNamespace(release=release),)
        original, allow = frame.raw, [False]
        class Pending:
            def close(self):
                if not allow[0]:
                    raise RuntimeError('nested original close is still pending')
                original.close()
        frame.raw = Pending()
        with pytest.raises(ValueError) as caught:
            consumer.worker.step(max_records=1, deadline_ms=50)
        assert caught.value is primary and primary.__notes__
        assert runner._active_graph is graph and graph.frames == [frame]
        assert frame.raw is not None and frame.record is not None
        with pytest.raises(DataflowError, match='graph still owns this delivery'):
            delivery_owner.close()
        assert not released and not delivery_owner.closed
        allow[0] = True
        runner.close()
        assert graph.closed and not graph.frames and frame.raw is frame.record is None
        assert released == [True] and delivery_owner.closed


def test_actual_nested_next_respects_the_remaining_deadline(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from demiflow.execution.worker import dataflow_graph_runner as module
    with delivery(tmp_path, monkeypatch) as (_, consumer, _):
        runner = consumer.worker._runner
        _, kernel = next(iter(consumer.worker._kernels.items()))
        now, visited = [time.monotonic()], []
        monkeypatch.setattr(module, 'time', SimpleNamespace(monotonic=lambda: now[0]))
        def push(port, record):
            for index in range(4):
                visited.append(index)
                now[0] += .02
                yield rec({'x': index})
        monkeypatch.setattr(kernel, 'push', push)
        assert consumer.worker.step(max_records=8, deadline_ms=5).processed == 1
        assert visited == [0] and runner._active_graph is not None
