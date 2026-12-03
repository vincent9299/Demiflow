"""Original unsent control events survive the physical close handoff."""
from dataclasses import replace
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow import WorkerEvent
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
from demiflow.execution.worker.mailbox import ControlMailbox
from demiflow.execution.worker.runtime import WorkerRuntime
from demiflow.planning.dataflow_policy import resolve_runtime_policy


def _progress(operation='a', work='b', epoch=1):
    return WorkerEvent(schema='demiflow.dataflow_event.v4', kind='progress',
        operation_id=operation*64, run_id='run', attempt=1, fence='fence',
        allocation_id='allocation', boot_id='boot', plan_revision=0,
        scope_id='scope', controller_epoch=1, work_id=work*64,
        assignment_epoch=epoch, payload_ref=None, payload={'occurrence_id': 'd'*64,
            'partition_id': 'p', 'metrics': {'rows_output': epoch}})


def _mailbox():
    bounds = resolve_runtime_policy({}, {}, provider='local')[1]
    return bounds, ControlMailbox(bounds=bounds, check_stop=lambda: None)


@pytest.mark.parametrize('limit', ['bytes', 'events'])
def test_final_handoff_is_atomic_with_progress_ack_and_unrelated_traffic(limit):
    bounds, mailbox = _mailbox()
    progress = _progress()
    ack = replace(progress, kind='ack', operation_id='c'*64,
        payload={'phase': 'producer_released', 'delivery_id': 'e'*64,
                 'producer_partition': 'p'})
    ordinary_ack = replace(ack, operation_id='f'*64,
        payload={'delivery_id': 'legacy', 'producer_partition': 'p'})
    try:
        for event in (progress, ack, ordinary_ack):
            mailbox.send(event)
        before = tuple(mailbox._outbox)
        with pytest.raises(DataflowError, match='exceed close receipt bound'):
            mailbox.take_final_observations(
                max_bytes=2 if limit == 'bytes' else bounds.max_control_bytes,
                max_events=1 if limit == 'events' else bounds.max_pending_events)
        assert tuple(mailbox._outbox) == before
        result = mailbox.take_final_observations(max_bytes=bounds.max_control_bytes,
                                                max_events=bounds.max_pending_events)
        assert [e['operation_id'] for e in result['final_progress']] == [progress.operation_id]
        assert [e['operation_id'] for e in result['final_transport_acks']] == [ack.operation_id]
        assert result['final_progress'][0]['work_id'] == progress.work_id
        assert mailbox.drain(max_events=8) == (ordinary_ack,)
    finally:
        mailbox.close()


def test_io_drain_and_close_do_not_both_take_the_same_progress():
    bounds, mailbox = _mailbox()
    first, last = _progress(), _progress('c', 'e', 2)
    try:
        mailbox.send(first)
        mailbox.send(last)
        assert mailbox.drain(max_events=1) == (first,)
        result = mailbox.take_final_observations(max_bytes=bounds.max_control_bytes,
                                                max_events=bounds.max_pending_events)
        value, = result['final_progress']
        assert (value['operation_id'], value['work_id'], value['assignment_epoch']) == (
            last.operation_id, last.work_id, last.assignment_epoch)
        assert mailbox.drain(max_events=8) == ()
    finally:
        mailbox.close()


def test_original_physical_close_retains_progress_across_failed_store_close():
    from demiflow.execution.hosts.endpoints import _EndpointBase
    bounds, mailbox = _mailbox()
    attempts = []
    def close_store():
        attempts.append(True)
        if len(attempts) == 1:
            raise RuntimeError('original store has not exited')
    services = SimpleNamespace(bounds=bounds, assignment=None,
                               store=SimpleNamespace(close=close_store))
    executor = DataflowWorkerExecutor(services=services, mailbox=mailbox)
    runtime = WorkerRuntime.__new__(WorkerRuntime)
    event = _progress('c', 'e', 2)
    mailbox.send(event)
    try:
        with pytest.raises(BaseExceptionGroup, match='worker store cleanup failed'):
            executor.close()
        assert not executor._closed and not mailbox._closed
        assert mailbox.drain(max_events=8) == ()
        first = runtime._final_observations({'kind': 'Drain'}, executor)
        value, = first['final_progress']
        assert (value['work_id'], value['assignment_epoch']) == (event.work_id, event.assignment_epoch)
        assert 'diagnostics' not in value['payload']
        executor.close()
        assert executor._closed and mailbox._closed
        assert runtime._final_observations({'kind': 'Cancel'}, executor) == first
        assert runtime._final_observations({'kind': 'Assign'}, executor) == {}
        # The fixed original host consumes this same closed WorkerEvent shape.
        endpoint = _EndpointBase.__new__(_EndpointBase)
        endpoint._services = services
        accepted = []
        endpoint._early_event = accepted.append
        endpoint._accept_final_observations(first)
        assert accepted == [event]
    finally:
        executor.close()


def test_final_dirty_progress_retains_original_counters_when_outbox_is_full():
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    bounds, mailbox = _mailbox()
    bounds = replace(bounds, max_pending_events=2)
    mailbox = ControlMailbox(bounds=bounds, check_stop=lambda: None)
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner._track_input_progress = False
    runner._metrics = {'d'*64: {'rows_output': 7}}
    runner._dirty_metrics = {'d'*64}
    runner.partition = 'p'
    runner.bounds = bounds
    runner._work_binding = ('fixed-test-binding', 2)
    runner.services = SimpleNamespace()
    def event(kind, payload, *, work_binding):
        assert kind == 'progress' and work_binding is runner._work_binding
        return replace(_progress('c', 'e', 2), payload=payload)
    runner.e = SimpleNamespace(_mailbox=mailbox, _event=event)
    try:
        first = _progress()
        mailbox.send(first)
        with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
            runner._flush_metrics(blocking=False)
        assert runner._dirty_metrics == {'d'*64}
        assert mailbox.drain(max_events=1) == (first,)
        runner._flush_metrics(blocking=False)
        assert not runner._dirty_metrics
        value, = mailbox.take_final_observations(max_bytes=bounds.max_control_bytes,
            max_events=bounds.max_pending_events)['final_progress']
        assert value['payload']['metrics'] == {'rows_output': 7}
    finally:
        mailbox.close()
