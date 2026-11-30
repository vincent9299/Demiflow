"""A held whole completion is released by the original local work service."""

from collections import deque
from dataclasses import asdict
import threading
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow import ArtifactReply, PartitionWork, WorkerLease, WORK_COMPLETION_MEDIA
from demiflow.execution.contracts.dataflow_codec import decode_wire, encode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.exchange.dataflow_channels import open_channels, reserve_credit
from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from demiflow.execution.worker.runtime import WorkerJournalClient
from test_runtime_v3_artifact_accounting import store_fixture
from test_whole_channel_completion import _channel
from test_work_completion_contract import completion


class Mailbox:
    def __init__(self):
        self.events = []
        self.ready = threading.Event()
        self.closed = 0
        self.cancelled = 0

    def send(self, event):
        self.events.append(event)
        self.ready.set()

    def close(self):
        self.closed += 1

    def cancel_pending(self):
        self.cancelled += 1


def _worker(run, store, port):
    completion_value = completion(run_id=run.ref.run_id)
    wire = encode_wire(completion_value, type_name='WorkCompletion', bounds=store._bounds)
    ref = store.put(iter((wire,)), max_bytes=len(wire), media_type=WORK_COMPLETION_MEDIA)
    work = PartitionWork('demiflow.partition_work.v1', completion_value.work_id,
                         completion_value.stage_id, completion_value.partition_id, (), ())
    lease = WorkerLease(completion_value.allocation_id, completion_value.boot_id, work.stage_id,
                        (work.partition_id,), 'local', 'endpoint', ref, 2**63 - 1)
    physical_journal = WorkerJournalClient(transport=object(), lease=lease, bounds=store._bounds,
                                          action_id=completion_value.action_id)
    mailbox = Mailbox()
    physical = SimpleNamespace(bounds=store._bounds, store=store, journal=physical_journal)
    executor = DataflowWorkerExecutor(services=physical, mailbox=mailbox)
    executor.assignment = SimpleNamespace(**{key: getattr(completion_value, key)
        for key in ('plan_id', 'plan_revision', 'run_id', 'action_id', 'attempt', 'fence')},
        lease=lease, bounds=store._bounds)
    view = store.with_journal(port)
    journal = physical_journal.bind_work(work, assignment_epoch=completion_value.assignment_epoch)
    executor._services = SimpleNamespace(bounds=store._bounds, store=view, journal=journal, check_stop=lambda: None)
    executor._work_binding = (work, completion_value.assignment_epoch)
    owner = identity(['work-completion-owner-v1', completion_value.run_id, completion_value.action_id,
                      lease.allocation_id, lease.boot_id, work.work_id, completion_value.assignment_epoch])
    assert view.retain_closure(ref, owner=owner).present
    spec = _channel('handoff', work.partition_id, 'peer')
    executor._channels = open_channels((spec,), services=executor._services)
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner.e, runner.bounds = executor, store._bounds
    runner._condition = threading.Condition()
    runner._wake_generation = 0
    runner._cut_controls = deque()
    runner._credits, runner._credit_payloads = {}, {}
    runner._pending_completion_ref, runner._completion_owner = ref, owner
    runner._thread = threading.Thread(target=lambda: None)
    runner._thread.start()
    runner._active_finishes, runner._finite = {}, {}
    runner._finite_input = runner._peer = runner._terminal_blocks = SimpleNamespace(close=lambda: None)
    runner._metrics_payload = lambda occurrence: {}
    executor._runner = runner
    executor._relational_regions = {}
    executor._source_run = None
    executor._finite_services = executor._services
    executor.start = lambda: setattr(executor, '_state', 'started')
    executor.run = lambda: None
    executor._work_start_thread = threading.Thread(target=executor._serve_work)
    command = {'kind': 'work_completion_accepted', 'work_id': work.work_id,
               'assignment_epoch': completion_value.assignment_epoch, 'completion_ref': asdict(ref)}
    return executor, view, journal, mailbox, owner, ref, spec, command


def test_work_release_waits_for_actual_ack_and_preserves_the_physical_instance(tmp_path):
    with store_fixture(tmp_path) as (run, store, port):
        executor, view, journal, mailbox, owner, ref, spec, command = _worker(run, store, port)
        kernel_started, continue_close = threading.Event(), threading.Event()
        closures = []

        def close_kernel():
            kernel_started.set()
            assert continue_close.wait(4)
            closures.append('kernel')

        executor._kernels[('occ', spec.producer_partitions[0])] = SimpleNamespace(close=close_kernel)
        executor._readers['split'] = SimpleNamespace(close=lambda: closures.append('reader'))
        executor._snapshot_contributions['original-cut'] = object()
        delivery = identity('original unacknowledged delivery')
        lease = reserve_credit(spec.channel_id, 'peer', rows=1, size_bytes=16,
                               operation_id=delivery, state=executor._channels)
        executor._runner._credits[delivery] = (lease, None)
        executor._runner._credit_payloads[delivery] = {'ref': asdict(ref)}
        executor._work_start_thread.start()
        try:
            with pytest.raises(DataflowError, match='no current original binding'):
                executor.receive({**command, 'assignment_epoch': command['assignment_epoch'] + 1})
            with pytest.raises(DataflowError, match='changed the original reference'):
                executor.receive({**command, 'completion_ref': {**command['completion_ref'], 'size_bytes': 8}})
            executor.receive(command)
            assert not kernel_started.wait(.05)
            assert not mailbox.events
            executor.receive({'kind': 'ack', 'delivery_id': delivery})
            assert kernel_started.wait(2)
            executor.receive(command)
            executor.receive({'kind': 'receipt', 'cut_id': 'original-cut', 'commit_id': 'commit'})
            assert not mailbox.events
        finally:
            continue_close.set()
            executor._work_start_thread.join(5)
        assert not executor._work_start_thread.is_alive()
        assert closures == ['kernel', 'reader'] and not executor._cancel_event.is_set()
        assert executor._services.store is store and not store._writer_closed and view._writer_closed
        assert journal._root._active_work is None and journal._work_closed
        with run.journal._connection() as db:
            assert db.execute('SELECT status FROM runtime_artifact_closures WHERE owner=?',
                              (owner,)).fetchone() == ('released',)
        released, = mailbox.events
        assert released.kind == 'work_released' and released.payload_ref is None
        assert (released.work_id, released.assignment_epoch) == (command['work_id'], command['assignment_epoch'])
        assert dict(released.payload['completion_ref']) == asdict(ref)
        assert decode_wire(encode_wire(released, type_name='WorkerEvent', bounds=store._bounds),
                           type_name='WorkerEvent', bounds=store._bounds) == released
        executor.receive(command)
        executor.receive({'kind': 'receipt', 'cut_id': 'original-cut', 'commit_id': 'commit'})
        assert mailbox.events == [released, released]
        with pytest.raises(DataflowError, match='Conflicting receipt'):
            executor.receive({'kind': 'receipt', 'cut_id': 'original-cut', 'commit_id': 'changed'})
        executor.close()
        executor.close()
        assert mailbox.closed == 1 and closures == ['kernel', 'reader']


def test_unconfirmed_release_never_reports_work_released(tmp_path, monkeypatch):
    with store_fixture(tmp_path) as (run, store, port):
        executor, view, journal, mailbox, owner, _, _, command = _worker(run, store, port)
        monkeypatch.setattr(view, 'release_closure',
                            lambda ref, owner: ArtifactReply(identity('unproven receipt'), True, 0))
        executor._work_start_thread.start()
        executor.receive(command)
        executor._work_start_thread.join(5)
        assert not executor._work_start_thread.is_alive()
        failure, = mailbox.events
        assert failure.kind == 'failure' and failure.work_id == command['work_id']
        assert not view._writer_closed and journal._root._active_work is not None
        with run.journal._connection() as db:
            assert db.execute('SELECT status FROM runtime_artifact_closures WHERE owner=?',
                              (owner,)).fetchone() == ('complete',)
        executor.close()


def test_cancel_wakes_work_service_waiting_for_acceptance(tmp_path):
    with store_fixture(tmp_path) as (run, store, port):
        executor, _, _, mailbox, _, _, _, _ = _worker(run, store, port)
        ready = threading.Event()
        executor.run = ready.set
        executor._work_start_thread.start()
        assert ready.wait(2)
        executor.cancel('test cancellation', deadline_ms=500)
        executor._work_start_thread.join(1)
        assert not executor._work_start_thread.is_alive() and not mailbox.events
        executor.close()
        assert mailbox.cancelled == 1
