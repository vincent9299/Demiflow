"""Fused local handoffs finish a producer before entering a slow consumer."""
import threading
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts import state_codec
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.exchange.operator_handoff import LocalOperatorHandoff
from demiflow.execution.kernels.operator import OperatorKernel
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from test_module_09_kernel_work_binding import bound_services
from test_runtime_v3_k import program, rec, rid, spec


def runner_for(first, second, *, rows=2, start=True):
    names = rid('first'), rid('second')
    svc = bound_services(programs={names[0]: program(first), names[1]: program(second)})
    kernels = {name: OperatorKernel(spec('FlatMapOp', {'occurrence_id': name, 'program': name}),
        services=svc, partition_id='p0') for name in names}
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner.services, runner.bounds, runner.partition = svc, svc.bounds, 'p0'
    runner._condition = threading.Condition()
    runner._frame_call = lambda function, *args, **kwargs: function(*args, **kwargs)
    runner._checkpoint_business_calls = set()
    runner._checkpoint_wait_notification = lambda: None
    runner._finished, runner._dirty_metrics, runner._closed_outputs = set(), set(), set()
    runner._direct_collection = None
    runner._track_input_progress, runner._observation_rows = True, 0
    runner._metrics = {name: {'rows_input': 0, 'rows_output': 0} for name in kernels}
    runner.e = NS(_node_specs={name: NS(kind='transform') for name in kernels},
        _kernels={(name, 'p0'): kernel for name, kernel in kernels.items()})
    runner._outgoing = {names[0]: (NS(edge_id='local', consumer=names[1], input_port='input', output_port='out'),), names[1]: ()}
    runner._incoming = {names[0]: (), names[1]: runner._outgoing[names[0]]}
    runner._relational_regions, runner._active_finishes = {}, {}
    runner._operator_handoff_rows = rows
    if start:
        for kernel in kernels.values():
            kernel.start()
    return runner, names, kernels


@pytest.mark.parametrize('rows', (1, 2))
def test_upstream_kernel_is_snapshotable_while_real_downstream_callback_blocks(rows):
    entered, release = threading.Event(), threading.Event()
    def slow(row):
        entered.set()
        assert release.wait(3)
        yield row
    runner, (first, second), kernels = runner_for(lambda row: iter((row,)), slow, rows=rows)
    errors = []
    iterator = runner._push_steps(first, 'input', rec({'v': 1}))
    def run():
        try:
            list(iterator)
        except BaseException as error:
            errors.append(error)
    thread = threading.Thread(target=run)
    thread.start()
    try:
        assert entered.wait(2)
        owner = runner._active_graph
        assert first not in owner.executing and second in owner.executing
        assert not any(frame.occurrence == first for frame in owner.frames)
        assert kernels[first].checkpoint_ready
        image = state_codec.loads(kernels[first].snapshot(), max_bytes=runner.bounds.max_state_bytes)
        assert image['output_cursor'] == 1
        assert runner._metrics[first]['rows_output'] == 1
        release.set()
        thread.join(3)
        assert not thread.is_alive() and not errors
        assert owner.closed and not owner.frames
    finally:
        release.set()
        thread.join(3)
        iterator.close()
        for kernel in kernels.values():
            kernel.close()


@pytest.mark.parametrize('rows', [1, 2])
def test_expansion_backpressures_with_bounded_local_roots_and_exact_multiplicity(rows):
    seen = []
    def downstream(row):
        for copy in range(2):
            seen.append((row['v'], copy))
            yield {'v': row['v'], 'copy': copy}
    runner, (first, second), kernels = runner_for(
        lambda row: ({'v': row['v'] + index} for index in range(9)), downstream, rows=rows)
    iterator = runner._push_steps(first, 'input', rec({'v': 1}))
    owner = None
    try:
        for count in iterator:
            assert count in (0, 1)  # A full local handoff yields an original no-progress turn.
            owner = runner._active_graph
            assert max(map(len, owner.handoff.queues.values())) <= rows
            assert len(owner.frames) <= rows + 2  # two active kernels and original queued rows
            assert len(owner.executing) <= 2
        assert seen == [(value, copy) for value in range(1, 10) for copy in range(2)]
        assert runner._metrics[first] == {'rows_input': 1, 'rows_output': 9}
        assert runner._metrics[second] == {'rows_input': 9, 'rows_output': 18}
        assert owner.closed and not owner.frames and runner._active_graph is None
    finally:
        iterator.close()
        for kernel in kernels.values():
            kernel.close()


def test_cancel_keeps_failed_original_iterator_root_until_actual_close_retry():
    runner, (first, _), kernels = runner_for(lambda row: (row for _ in range(20)), lambda row: iter((row,)))
    iterator = runner._push_steps(first, 'input', rec({'v': 1}))
    try:
        assert next(iterator) == 1
        owner = runner._active_graph
        frame = next(frame for frame in owner.frames if frame.occurrence == first)
        raw, allow = frame.raw, [False]
        class Pending:
            def close(self):
                if not allow[0]:
                    raise RuntimeError('original callback close pending')
                raw.close()
        frame.raw = Pending()
        with pytest.raises(RuntimeError, match='original callback close pending'):
            iterator.close()
        assert not owner.closed and frame in owner.frames and frame.record is not None
        assert owner.retained_bytes() > 0
        allow[0] = True
        owner.close()
        assert owner.closed and not owner.frames
    finally:
        for kernel in kernels.values():
            kernel.close()


def test_local_fifo_does_not_grant_consumption_and_close_retries_same_holder():
    queue = LocalOperatorHandoff(('edge',), bounds=bound_services().bounds, rows_per_edge=2)
    first, second = object(), object()
    queue.offer('edge', first)
    queue.offer('edge', second)
    assert not queue.can_publish(('edge',))
    with pytest.raises(DataflowError, match='overtook'):
        queue.claim('edge', second)
    assert queue.claim('edge', first) is first
    attempts = []
    def release(owner):
        attempts.append(owner)
        if len(attempts) == 1:
            raise ConnectionError('original holder still owned')
    with pytest.raises(ConnectionError):
        queue.close(release)
    assert list(queue.queues['edge']) == [second]
    queue.close(release)
    assert attempts == [second, second] and not queue.queues['edge']


def test_local_checkpoint_wait_does_not_starve_queued_downstream_progress():
    seen = []
    def downstream(row):
        seen.append(row)
        yield row
    runner, (first, _), kernels = runner_for(lambda row: iter((row,)), downstream, rows=2)
    push = runner._push_node_steps
    def waiting(occurrence, *args, **kwargs):
        original = push(occurrence, *args, **kwargs)
        try:
            for count in original:
                yield count
                # The producer has handed off its original output and now
                # waits for a local save/resource boundary. Other admitted
                # iterators must still run in this same bounded graph.
                while occurrence == first and not seen:
                    yield 0
        finally:
            original.close()
    runner._push_node_steps = waiting
    iterator = runner._push_steps(first, 'input', rec({'v': 1}))
    try:
        for _ in range(12):
            if next(iterator, None) is None:
                break
        assert seen == [{'v': 1}]
        assert runner._active_graph is None
    finally:
        iterator.close()
        for kernel in kernels.values():
            kernel.close()


def test_original_local_eoi_follows_every_queued_row_before_finishing_consumer():
    runner, (first, second), kernels = runner_for(lambda row: iter((row,)), lambda row: iter((row,)))
    runner._work_binding = None
    runner._flush_metrics = lambda: None
    for occurrence, node in runner.e._node_specs.items():
        node.kernel = kernels[occurrence].spec
    notices = []
    runner._edge_eoi = lambda edge, partition: notices.append((edge, partition, runner._metrics[second]['rows_input']))
    iterator = runner._push_steps(first, 'input', rec({'v': 1}))
    try:
        assert next(iterator) == 1
        assert runner._metrics[second]['rows_input'] == 0
        runner._finish_node(first)
        assert notices == []
        list(iterator)
        assert notices == [('local', 'p0', 1)]
        assert first in runner._finished and runner._active_graph is None
    finally:
        iterator.close()
        for kernel in kernels.values():
            kernel.close()
