"""Work and transport cleanup keep their original instance and work identity."""
from dataclasses import replace
import threading
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
from demiflow.execution.worker.finite_input import _ValidatedFiniteEntry, _FIELDS
from demiflow.execution.worker.mailbox import ControlMailbox
from demiflow.execution.worker.runtime import WorkerRuntime
from demiflow.execution.worker.source_chunks import source_chunk_options


def test_old_source_callback_cannot_publish_into_reused_instance(monkeypatch):
    from test_chunk_assignment import assignment
    value, policy = assignment()
    split = NS(split_id=policy.source_split_ids[0])
    original = NS(work_id='a' * 64, stage_id=value.stages[0].stage_id, chunk=None,
                  source_split_ids=(split.split_id,))
    executor = NS(assignment=value, _services=NS(work=original, assignment_epoch=1),
                  _physical=NS(chunk_policies={policy.domain_id: policy}),
                  _work_binding=(original, 1), _runner=NS(_work_binding=(original, 1)))
    put = source_chunk_options(executor, policy.occurrences[0], split)['put_peer']
    monkeypatch.setattr('demiflow.execution.worker.chunk_output.put_chunk_records',
                        lambda *a, **kw: pytest.fail('stale source allocated a new work body'))
    current = NS(work_id='b' * 64)
    executor._work_binding = executor._runner._work_binding = (current, 2)
    with pytest.raises(DataflowError, match='original active runner'):
        put(())


def test_finite_scan_capability_cannot_cross_work_or_epoch_on_same_store():
    entry = dict.fromkeys(_FIELDS, 'original')
    service = NS(store=object(), assignment=object(), bounds=object(),
                 work=NS(work_id='a' * 64), assignment_epoch=1)
    proof = _ValidatedFiniteEntry(entry, service, 'sealed spec')
    assert proof.permits(service, entry, 'sealed spec')
    service.assignment_epoch = 2
    assert not proof.permits(service, entry, 'sealed spec')
    service.assignment_epoch = 1
    service.work = NS(work_id='b' * 64)
    assert not proof.permits(service, entry, 'sealed spec')


@pytest.mark.parametrize('kind', ['ack', 'receipt', 'work_completion_accepted', 'share_reclaim'])
def test_draining_physical_worker_keeps_original_cleanup_channel(kind):
    runtime = WorkerRuntime.__new__(WorkerRuntime)
    received = []
    runtime.assignment, runtime.state = object(), 'DRAINING'
    runtime._v3_executor = NS(receive=received.append)
    command = {'kind': kind}
    runtime.receive(command)
    assert received == [command]
    with pytest.raises(DataflowError, match='FENCED'):
        runtime.receive({'kind': 'assign_work'})
    with pytest.raises(DataflowError, match='FENCED'):
        runtime.receive({'kind': 'data'})


def test_idle_and_cancelled_steps_never_report_successful_eoi():
    executor = DataflowWorkerExecutor.__new__(DataflowWorkerExecutor)
    executor._control_lock = threading.Lock()
    executor._cancel_event = threading.Event()
    executor._state, executor._work_binding = 'loaded', None
    executor._work_start_thread = None
    with pytest.raises(DataflowError, match='FENCED'):
        executor.step(max_records=1, deadline_ms=10)
    executor._work_start_thread = object()
    result = executor.step(max_records=1, deadline_ms=10)
    assert result.processed == 0 and result.blocked and not result.end_of_input
    executor._cancel_event.set()
    with pytest.raises(DataflowError, match='CANCELLED'):
        executor.step(max_records=1, deadline_ms=10)


def test_operation_overflow_fails_before_mutating_original_sequence():
    executor = DataflowWorkerExecutor.__new__(DataflowWorkerExecutor)
    executor._control_lock = threading.Lock()
    executor._event_sequence = 2**63 - 1
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        executor._next_operation_id('progress')
    assert executor._event_sequence == 2**63 - 1
    executor.assignment = None
    with pytest.raises(DataflowError, match='FENCED'):
        executor._identity()


def test_notification_byte_limit_is_checked_before_outbox_admission():
    from demiflow.execution.contracts.dataflow import WorkerEvent
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    bounds = resolve_runtime_policy({}, {}, provider='local')[1]
    mailbox = ControlMailbox(bounds=bounds, check_stop=lambda: None)
    try:
        oversized = WorkerEvent(schema='demiflow.dataflow_event.v4', kind='artifact',
            operation_id='a' * 64, run_id='run', attempt=1, fence='fence',
            allocation_id='allocation', boot_id='boot', plan_revision=0,
            scope_id='scope', controller_epoch=1, work_id='b' * 64,
            assignment_epoch=1, payload_ref=None,
            payload={'padding': 'x' * bounds.max_control_bytes})
        with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
            mailbox.send(oversized)
        assert mailbox.drain(max_events=1) == ()
    finally:
        mailbox.close()


def test_direct_input_readiness_rechecked_under_business_lock():
    from test_direct_callback_close_boundary import direct_runner
    runner, worker, release, _, _ = direct_runner()
    release.set()
    worker.join(1)
    decisions = iter((True, False))
    runner.input_ready = lambda *args: next(decisions)
    runner._receive_delivery = lambda *a, **kw: pytest.fail('changed input window admitted a body')
    runner._idle_sent = True
    try:
        assert not runner.try_receive_direct({'edge_id': 'edge', 'work_id': 'work', 'assignment_epoch': 1}, object())
        assert runner._idle_sent
        assert not runner._step_lock.locked()
    finally:
        import time
        runner.close(deadline=time.monotonic() + 1)


def test_failed_output_flush_does_not_mark_node_finished():
    from types import SimpleNamespace
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner._finished, runner._dirty_metrics = set(), set()
    runner.e = SimpleNamespace(_node_specs={'node': SimpleNamespace(kernel=SimpleNamespace(configuration={}))})
    runner._work_binding = None
    edge = SimpleNamespace(edge_id='edge', consumer='outside')
    runner._outgoing, runner._closed_outputs = {'node': [edge]}, set()
    runner._exchange = {'edge': SimpleNamespace(mode='memory_incremental', consumer_partitions=('p1',), route_epoch=1)}
    runner.partition, runner._transport_tails, runner._emitted_eoi = 'p0', {}, set()
    runner._flush_metrics = lambda: None
    calls = []
    def flush(**kwargs):
        calls.append('flush')
        if len(calls) == 1:
            raise DataflowError('UNKNOWN_EFFECT', 'original output still pending')
    runner._flush_delivery_blocks = flush
    runner._send = lambda *args: calls.append('eoi')
    with pytest.raises(DataflowError, match='UNKNOWN_EFFECT'):
        runner._finish_node('node')
    assert runner._finished == set() and runner._emitted_eoi == set()
    runner._finish_node('node')
    assert runner._finished == {'node'} and runner._emitted_eoi == {'edge'}
    assert calls == ['flush', 'flush', 'eoi']
