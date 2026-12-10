"""Original poll/finish output iterators survive bounded scheduling and cleanup."""
from contextvars import ContextVar
from types import SimpleNamespace as NS
import threading
import time

import pytest

from demiflow.execution.contracts.dataflow import PartitionWork
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import retained_records_bytes
from demiflow.execution.kernels.operator import OperatorKernel
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from demiflow.execution.worker import snapshot
from demiflow.execution.worker.checkpoint_window import GROWTH_RESERVATION
from test_runtime_v3_k import InputPort, program, rec, spec
from test_module_09_kernel_work_binding import bound_services as services


def runner_for(kernel, svc):
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner.services, runner.bounds = svc, svc.bounds
    runner._work_binding = (svc.work, 2)
    runner.e = NS(_work_binding=runner._work_binding)
    runner._condition = threading.Condition()
    runner._active_kernel = None
    runner._checkpoint_window = None
    runner._finished_ports = set()
    runner._enter_node = lambda occurrence: None
    runner._leave_node = lambda previous: None
    runner._frame_call = lambda function, *args, **kwargs: function(*args, **kwargs)
    runner._peer = NS(pending_record_bytes=lambda records: retained_records_bytes(records, svc.bounds))
    runner.rows = []
    runner._output_steps = lambda occurrence, record: (runner.rows.append(record.inline) or iter(()))
    return runner


def test_real_timed_batch_retains_original_inputs_context_and_iterator(monkeypatch):
    original_context = ContextVar('original-kernel-context', default='other')
    entered = []
    svc = services(programs={'fn': program(lambda rows: entered.append(original_context.get()) or
        [{'v': index} for index in range(5)])})
    svc.work = PartitionWork('demiflow.partition_work.v1', 'a'*64, 'stage', 'p0', (), ())
    svc.assignment_epoch = 2
    now = [0]
    svc.clock_ms = lambda: now[0]
    kernel = OperatorKernel(spec('MapBatchesOp', {'program': 'fn', 'batch_size': 4,
        'batch_format': 'rows', 'flush_interval': 1}, inputs=[InputPort('input', 'incremental')]),
        services=svc, partition_id='p0')
    kernel.start()
    runner = runner_for(kernel, svc)
    try:
        for index in range(2):
            assert list(kernel.push('input', rec({'v': index}))) == []
        original_inputs = kernel._batch
        now[0] = 1001
        token = original_context.set('original')
        try:
            runner._start_kernel(kernel._occurrence, kernel)
        finally:
            original_context.reset(token)
        owner = runner._active_kernel
        for index in range(5):
            assert runner._advance_kernel(max_records=1, deadline=time.monotonic()+1) == 1
            assert len(runner.rows) == index+1 and runner._active_kernel is owner
            assert owner.inputs is original_inputs
            assert owner.retained_bytes > owner.held_record_bytes >= retained_records_bytes(original_inputs, svc.bounds) > 0
            with pytest.raises(DataflowError, match='kernel output iterator'):
                snapshot.capture_snapshot(runner, None, deadline=time.monotonic()+1)
        assert entered == ['original'] and not kernel._batch
        assert runner._advance_kernel(max_records=1, deadline=time.monotonic()+1) == 0
        assert runner._active_kernel is None and owner.closed and owner.retained_bytes == 0
        assert owner.inputs is owner.results is owner.record is None
        assert [row['v'] for row in runner.rows] == list(range(5))
    finally:
        if runner._active_kernel is not None:
            runner._active_kernel.close()
        kernel.close()


def test_real_finish_preserves_port_until_all_group_outputs_and_eof():
    svc = services()
    svc.work = PartitionWork('demiflow.partition_work.v1', 'b'*64, 'stage', 'p0', (), ())
    svc.assignment_epoch = 2
    kernel = OperatorKernel(spec('StreamGroupBatchesOp', {'on': ['key'], 'max_rows': 8,
        'max_batch': 8, 'chunk_bytes': 4096, 'buffer_bytes': 8192, 'max_groups': 8,
        'output': 'items'}, inputs=[InputPort('input', 'incremental')], state='auto_json'),
        services=svc, partition_id='p0')
    kernel.start()
    runner = runner_for(kernel, svc)
    try:
        for key in ('a', 'b', 'c'):
            assert list(kernel.push('input', rec({'key': key, 'v': key}))) == []
        runner._start_kernel(kernel._occurrence, kernel, port='input', edge_id='edge')
        owner = runner._active_kernel
        for index in range(3):
            assert runner._advance_kernel(max_records=1, deadline=time.monotonic()+1) == 1
            assert len(runner.rows) == index+1 and not runner._finished_ports
        assert runner._advance_kernel(max_records=1, deadline=time.monotonic()+1) == 1
        assert runner._finished_ports == {'edge'} and owner.closed and not kernel._groups
        assert [row['key'] for row in runner.rows] == ['a', 'b', 'c']
    finally:
        if runner._active_kernel is not None:
            runner._active_kernel.close()
        kernel.close()


def test_actual_step_keeps_reservation_and_failed_close_until_real_exit(tmp_path, monkeypatch):
    from test_runtime_v3_b import worker_env, _start
    from demiflow.execution.worker import dataflow_graph_runner as module
    with worker_env(tmp_path) as env:
        item = env.make('transform')
        _start(item.worker)
        runner = item.worker._runner
        (occurrence, _), kernel = next(iter(item.worker._kernels.items()))
        expected = ValueError('original poll failed after first output')
        calls, releases = [], []
        reservation = NS(release=lambda: releases.append('released'))
        def poll(**kwargs):
            kernel._batch_ordinal += 1
            calls.append(GROWTH_RESERVATION.get())
            yield rec({'v': 1})
            calls.append(GROWTH_RESERVATION.get())
            raise expected
        monkeypatch.setattr(kernel, 'poll', poll)
        monkeypatch.setattr(kernel, 'poll_ready', lambda **kwargs: True)
        monkeypatch.setattr(runner, '_output_steps', lambda *args: iter(()))
        runner._start_kernel(occurrence, kernel, reservation=reservation)
        owner = runner._active_kernel
        assert item.worker.step(max_records=1, deadline_ms=50).processed == 1
        assert calls == [reservation] and not releases
        original = owner.results
        allow = [False]
        class Root:
            def __next__(self):
                return next(original)
            def close(self):
                if not allow[0]:
                    raise RuntimeError('real poll root remains')
                original.close()
        owner.results = Root()
        with pytest.raises(ValueError) as caught:
            item.worker.step(max_records=1, deadline_ms=50)
        assert caught.value is expected and calls == [reservation, reservation]
        assert runner._active_kernel is owner and not releases and not owner.closed
        assert any('cleanup remains pending' in note for note in expected.__notes__)
        allow[0] = True
        runner.close()
        assert owner.closed and runner._active_kernel is None and releases == ['released']


def test_actual_step_uses_one_deadline_and_fences_original_poll_binding(tmp_path, monkeypatch):
    from test_runtime_v3_b import worker_env, _start
    from demiflow.execution.worker import dataflow_graph_runner as module
    with worker_env(tmp_path) as env:
        item = env.make('transform')
        _start(item.worker)
        runner = item.worker._runner
        _, kernel = next(iter(item.worker._kernels.items()))
        now = [time.monotonic()]
        monkeypatch.setattr(module, 'time', NS(monotonic=lambda: now[0]))
        monkeypatch.setattr(kernel, 'poll', lambda **kw: (rec({'v': i}) for i in range(3)))
        monkeypatch.setattr(kernel, 'poll_ready', lambda **kwargs: True)
        rows = []
        def output(occurrence, record):
            rows.append(record.inline['v'])
            now[0] += .02
            return iter(())
        monkeypatch.setattr(runner, '_output_steps', output)
        assert item.worker.step(max_records=8, deadline_ms=5).processed == 1
        owner = runner._active_kernel
        binding = runner._work_binding
        for _ in range(2):
            assert item.worker.step(max_records=8, deadline_ms=5).processed == 1
        assert rows == [0, 1, 2] and not owner.closed
        runner._work_binding = (binding[0], binding[1]+1)
        with pytest.raises(DataflowError, match='Kernel continuation lost'):
            item.worker.step(max_records=8, deadline_ms=5)
        assert rows == [0, 1, 2] and runner._active_kernel is owner
        runner._work_binding = binding
        # A fenced original business loop stays stopped until physical cleanup.
        assert item.worker.step(max_records=8, deadline_ms=5).processed == 0
        runner.close()
        assert rows == [0, 1, 2] and owner.closed


def test_early_satisfaction_waits_for_original_poll_iterator_exit(tmp_path, monkeypatch):
    from test_runtime_v3_b import worker_env, _start
    with worker_env(tmp_path) as env:
        item = env.make('transform')
        _start(item.worker)
        runner = item.worker._runner
        (occurrence, _), kernel = next(iter(item.worker._kernels.items()))
        closed, visited = [], []
        def poll(**kwargs):
            try:
                for index in range(3):
                    visited.append(index)
                    yield rec({'v': index})
            finally:
                closed.append(True)
        monkeypatch.setattr(kernel, 'poll', poll)
        monkeypatch.setattr(kernel, 'poll_ready', lambda **kwargs: True)
        monkeypatch.setattr(runner, '_output_steps', lambda occurrence, record: (runner._finish_node(occurrence) or iter(())))
        assert item.worker.step(max_records=1, deadline_ms=50).processed == 1
        assert occurrence not in runner._finished and not closed
        assert item.worker.step(max_records=1, deadline_ms=50).processed == 0
        assert visited == [0] and closed == [True] and occurrence in runner._finished


def test_original_output_stop_preempts_a_suspended_unbounded_poll(tmp_path, monkeypatch):
    from test_runtime_v3_b import worker_env, _start, _send
    with worker_env(tmp_path) as env:
        item = env.make('transform')
        _start(item.worker)
        runner = item.worker._runner
        (occurrence, _), kernel = next(iter(item.worker._kernels.items()))
        visited, closed = [], []
        def poll(**kwargs):
            try:
                index = 0
                while True:
                    visited.append(index)
                    yield rec({'v': index})
                    index += 1
            finally:
                closed.append(True)
        monkeypatch.setattr(kernel, 'poll', poll)
        monkeypatch.setattr(kernel, 'poll_ready', lambda **kwargs: True)
        monkeypatch.setattr(runner, '_output_steps', lambda occurrence, record: iter(()))
        assert item.worker.step(max_records=1, deadline_ms=50).processed == 1
        owner = runner._active_kernel
        output = item.assignment.outputs[0]
        _send(item.worker, {'kind': 'close_output', 'edge_id': output.edge_id})
        assert item.worker.step(max_records=1, deadline_ms=50).processed == 1
        assert visited == [0] and not closed and runner._active_kernel is owner
        assert owner.finish_requested and occurrence not in runner._finished
        assert item.worker.step(max_records=1, deadline_ms=50).processed == 0
        assert visited == [0] and closed == [True] and owner.closed
        assert occurrence in runner._finished and runner._active_kernel is None
