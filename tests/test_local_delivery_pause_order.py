"""A producer pause cannot send a later published body ahead of its queue."""
from collections import deque
from threading import Condition, Event, RLock
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow import WorkerStep
from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner


@pytest.mark.parametrize('boundary', ['pause', 'sealed_cut', 'sealed_inputs'])
def test_published_local_bodies_keep_original_fifo_across_business_pause(boundary):
    sent = []
    binding = (SimpleNamespace(work_id='original-work'), 7)
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner._condition = Condition()
    runner._queue = deque()
    runner._work_binding = binding
    runner._paused = runner._inputs_sealed = False
    runner._sealed_cut = None
    runner._queue_metadata_bytes = 0
    def enqueue(command):
        runner._queue_metadata_bytes += runner._queued_command_bytes(command)
        runner._queue.append(command)
    runner.receive = enqueue
    executor = SimpleNamespace(_transport=SimpleNamespace(authorize_local_delivery=lambda command: True),
        _control_lock=RLock(), _runner=runner, _work_binding=binding, _state='started',
        _cancel_event=Event(), _deliver_local=lambda command, *, direct: sent.append((command['delivery_id'], direct)))
    runner.e = executor

    def receive(sequence):
        DataflowWorkerExecutor._receive_local_delivery(executor, dict(kind='deliver_local',
            delivery_id=sequence, producer_work_id=binding[0].work_id, producer_assignment_epoch=binding[1]))

    receive(1)
    if boundary == 'pause':
        runner._paused = True
    elif boundary == 'sealed_cut':
        runner._sealed_cut = 'fixed-cut'
    else:
        runner._inputs_sealed = True
    receive(2)
    assert sent == []
    assert [command['delivery_id'] for command in runner._queue] == [1, 2]

    # A storage pause also stops business. Already published transport must
    # still make progress through the same queue, without a direct callback.
    runner._storage_pause_id = 'storage-pause'
    runner._drain_storage_pause = lambda **kwargs: WorkerStep(0, True, False, ())
    for expected in (1, 2):
        result = runner._step_owned(max_records=1, deadline_ms=50)
        assert sent[-1] == (expected, False)
        assert result.processed == 1 and not result.blocked
        assert runner._storage_pause_id == 'storage-pause'
    assert not runner._queue


def test_released_producer_material_uses_original_transport_without_new_runner_authority():
    sent = []
    executor = SimpleNamespace(_transport=SimpleNamespace(authorize_local_delivery=lambda command: True),
        _control_lock=RLock(), _runner=None, _work_binding=None, _state='ready', _cancel_event=Event(),
        _deliver_local=lambda command, *, direct: sent.append((command['delivery_id'], direct)))
    DataflowWorkerExecutor._receive_local_delivery(executor, dict(kind='deliver_local', delivery_id=1,
        producer_work_id='released-work', producer_assignment_epoch=7))
    assert sent == [(1, False)]


@pytest.mark.parametrize('tail', ['closed', 'fused', 'unknown', 'unfinished', 'missing_eoi'])
def test_sealed_work_accepts_only_its_already_finished_output_tail(tail):
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner._condition, runner._inputs_sealed = Condition(), True
    runner._queue = deque()
    runner.partition = 'p0'
    runner._work_binding = (SimpleNamespace(work_id='original-work'), 7)
    runner._closed_outputs = {'edge'} if tail == 'closed' else set()
    runner._emitted_eoi = runner._reported_output_stops = set()
    edge = SimpleNamespace(edge_id='edge', producer='producer', consumer='consumer')
    runner.e = SimpleNamespace(_graph=SimpleNamespace(edges=(edge,)),
                               _node_specs={'producer': None, 'consumer': None})
    runner._finished = {'producer'} if tail == 'unfinished' else {'producer', 'consumer'}
    runner._finished_inputs = set() if tail == 'missing_eoi' else {('edge', 'p0')}
    command = dict(kind='close_output', work_id='original-work', assignment_epoch=7, edge_id='unknown' if tail == 'unknown' else 'edge')
    if tail in {'closed', 'fused'}:
        runner.receive(command)
    else:
        with pytest.raises(DataflowError, match='FENCED'):
            runner.receive(command)
    assert not runner._queue and runner._inputs_sealed
