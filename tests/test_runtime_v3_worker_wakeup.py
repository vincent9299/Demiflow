"""Use barriers, not elapsed-time thresholds, to exercise the lost-wake seam."""
from collections import deque
import threading
from types import SimpleNamespace

import pytest

from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner


class ObservedCondition(threading.Condition):
    def __init__(self, cancel):
        super().__init__()
        self.waits = []
        self.cancel = cancel

    def wait(self, timeout=None):
        self.waits.append(timeout)
        # A wait here would lose a notification already delivered by the test.
        # Stop deterministically instead of relying on a noisy 5ms assertion.
        self.cancel.set()
        return False


def runner():
    value = WorkerGraphRunner.__new__(WorkerGraphRunner)
    from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
    from test_runtime_v3_c import make, bounds
    assignment = make('WorkerAssignment', bounds=bounds(), attempt=1)
    events = []
    services = SimpleNamespace(assignment=assignment, bounds=assignment.bounds, store=None)
    value.e = DataflowWorkerExecutor(services=services,
        mailbox=SimpleNamespace(send=events.append, try_send=lambda event: events.append(event) or True))
    value.e.assignment = assignment
    value.e._state = 'started'
    value._work_binding = value.e._work_binding = (make('PartitionWork'), 1)
    value._storage_pause_id = None
    value._storage_pause_ready = False
    value._drained_reason = None
    value._checkpoint_window = None
    value._business_failed = False
    value._condition = ObservedCondition(value.e._cancel_event)
    value._wake_generation = 0
    value._queue = deque()
    value._queue_metadata_bytes = 0
    value.bounds = SimpleNamespace(max_pending_events=64)
    value._idle_sent = False
    value._send = lambda *args, **kwargs: None
    return value


def local_command(value, **payload):
    work, epoch = value._work_binding
    return dict(kind='deliver_local', producer_work_id=work.work_id,
                producer_assignment_epoch=epoch, **payload)


@pytest.mark.parametrize('notification', ['command', 'wake', 'cancel'])
def test_notification_between_empty_step_and_wait_is_not_lost(notification):
    value = runner()
    empty_step = threading.Event(); notification_done = threading.Event()
    calls = []
    command = local_command(value, sequence=7)
    def step():
        calls.append('step')
        if len(calls) == 1:
            empty_step.set()
            assert notification_done.wait(2)
            return 0
        assert notification == 'wake' or value._queue.popleft() is command
        value.e._cancel_event.set()
        return 1
    value._step_ready = step
    def notify():
        assert empty_step.wait(2)
        if notification == 'command':
            value.receive(command)
        else:
            if notification == 'cancel':
                value.e._cancel_event.set()
            value.wake()
        notification_done.set()
    worker = threading.Thread(target=notify)
    worker.start()
    try:
        value._run()
    finally:
        notification_done.set()
        worker.join(2)
    assert not worker.is_alive()
    assert value._condition.waits == []
    assert len(calls) == (1 if notification == 'cancel' else 2)


def test_truly_idle_worker_keeps_original_bounded_wait_without_spinning():
    value = runner()
    calls = []
    value._step_ready = lambda: calls.append('step') or 0
    value._run()
    assert calls == ['step']
    assert value._condition.waits == [.005]


def test_command_after_wait_started_wakes_original_condition():
    value = runner()
    entered_wait = threading.Event()
    class ReadyCondition(threading.Condition):
        def wait(self, timeout=None):
            entered_wait.set()
            return super().wait(timeout)
    value._condition = ReadyCondition()
    command = local_command(value, sequence=9)
    handled = []
    def step():
        with value._condition:
            if value._queue:
                handled.append(value._queue.popleft())
                value.e._cancel_event.set()
                return 1
        return 0
    value._step_ready = step
    worker = threading.Thread(target=value._run)
    worker.start()
    try:
        assert entered_wait.wait(2)
        value.receive(command)
        worker.join(2)
        assert not worker.is_alive()
        assert handled == [command]
    finally:
        value.e._cancel_event.set()
        value.wake()
        worker.join(2)


def test_publish_does_not_sleep_over_credit_ack_between_check_and_wait():
    from test_runtime_v3_c import make, bounds
    value = runner()
    exhausted, acknowledged = threading.Event(), threading.Event()
    sent = []
    class CreditTable(dict):
        captured = False
        def __len__(self):
            count = super().__len__()
            if count and not self.captured:
                self.captured = True
                exhausted.set()
                assert acknowledged.wait(2)
            # Real concurrency can release credit immediately after len() was
            # evaluated, before the capacity error enters condition.wait().
            return count
    class NoDelayCondition(threading.Condition):
        def __init__(self):
            super().__init__(); self.waits = []
        def wait(self, timeout=None):
            self.waits.append(timeout)
            return False
    value._condition = NoDelayCondition()
    value._credits = CreditTable()
    value._credit_payloads = {}
    value._credit_limit = 1
    value._park_mode = False
    value.partition = 'partition'
    value.bounds = bounds()
    value.services = SimpleNamespace(check_stop=lambda: None)
    value.e._driver_control_limits = dict(carrier='thread',
        control_bytes=value.bounds.max_control_bytes, ingress_bytes=value.bounds.max_control_bytes)
    value.e._next_operation_id = lambda kind: 'b' * 64
    value.e._kernels = {}
    from demiflow.execution.contracts.dataflow import TransportEndpoint
    from demiflow.execution.exchange.dataflow_transport import PeerBuffers
    from demiflow.execution.worker.transport import WorkerTransport
    endpoint = TransportEndpoint('worker', None, 'boot', 'host', 'process', None,
                                 ('local_channel',), ('records',))
    controller = TransportEndpoint(None, 'controller', 'controller-boot', 'host', 'process', None,
                                   ('local_channel',), ('records',))
    value._peer = value.e._peer = PeerBuffers(bounds=value.bounds, serve=False, endpoint=endpoint)
    value.e._terminal_transport = (controller, True)
    value.e._transport = WorkerTransport(value.e, value._peer)
    value._terminal_delivery_sequence = 0
    value._settled_delivery_acks = {}
    value._frame_call = lambda fn, *args, **kwargs: fn(*args,
        **{key: item for key, item in kwargs.items() if not key.startswith('_frame_')})
    value._send = lambda kind,payload: sent.append((kind,payload))
    from demiflow.execution.contracts.record_codec import row_bytes as _row_bytes
    row = {'row':1}
    record = make('Record', inline=row, encoded_bytes=_row_bytes(row, max_bytes=value.bounds.max_row_bytes))
    old = value._peer.put((record,), format='records', row_count=1,
        encoded_bytes=record.encoded_bytes, carriers=('local_channel',), deadline_ms=2000)
    work, epoch = value._work_binding
    value._credits['a' * 64] = (None, old['key'])
    value.e._transport.publish('a' * 64, owner=(work.work_id, epoch),
        partition=value.partition, key=old['key'], lease=None, channels=None,
        notify=value._peer_admitted)
    def acknowledgement(delivery, phase):
        value.e._transport.acknowledge(dict(kind='ack', delivery_id=delivery, phase=phase,
            work_id=work.work_id, assignment_epoch=epoch))
    def ack():
        assert exhausted.wait(2)
        acknowledgement('a' * 64, 'input_admitted')
        acknowledged.set()
    thread = threading.Thread(target=ack); thread.start()
    try:
        value._publish(record)
    finally:
        acknowledged.set()
        thread.join(2)
    assert not thread.is_alive()
    assert value._condition.waits == []
    # Admission returns only scheduling credit; the old body is still owned.
    assert old['key'] in value._peer._buffers
    acknowledgement('a' * 64, 'release_body')
    assert old['key'] not in value._peer._buffers
    assert list(value._credits) == ['b' * 64]
    assert sent[0][0] == 'terminal'
    assert sent[0][1]['delivery_id'] == 'b' * 64

    acknowledgement('b' * 64, 'input_admitted')
    acknowledgement('b' * 64, 'release_body')
    assert not value._peer._buffers and not value._credits
    value._peer.close()


def test_queue_codec_charge_tracks_local_dispatch_and_priority_control():
    from demiflow.execution.contracts.record_codec import metadata_bytes
    value = runner()
    commands = [local_command(value, payload={'nested': ['original', i]}) for i in range(64)]
    for command in commands:
        value.receive(command)
    assert value._queue_metadata_bytes == sum(map(metadata_bytes, commands))
    with value._condition:
        value._remove_queued(commands[31])
    assert value._queue_metadata_bytes == sum(map(metadata_bytes, value._queue))
    local = local_command(value, payload={'original': 'body owner'})
    value.receive(local)
    value.e._deliver_local = lambda command, direct: None
    assert value._advance_local_delivery(material_only=True)
    assert value._queue_metadata_bytes == sum(map(metadata_bytes, value._queue))
    with value._condition:
        for command in tuple(value._queue):
            value._remove_queued(command)
    assert value._queue_metadata_bytes == 0
    value.e._graph = SimpleNamespace(edges=(SimpleNamespace(edge_id='original-edge', producer='original-node'),))
    value.e._node_specs = {'original-node': object()}
    work, epoch = value._work_binding
    value.receive(dict(kind='close_output', edge_id='original-edge',
                       work_id=work.work_id, assignment_epoch=epoch))
    assert value._queue_metadata_bytes == metadata_bytes(value._queue[0])


def test_business_workspace_return_does_not_echo_through_transport_service():
    from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
    from demiflow.execution.worker.frame_workspace import FrameWorkspace
    from types import SimpleNamespace
    from threading import Condition, Event, Thread, current_thread

    worker = object.__new__(DataflowWorkerExecutor)
    worker._work_condition = Condition()
    worker._execution_slots = worker._checkpoint_command = None
    worker._operator_checkpoint_work = None
    worker._checkpoint_cleanup = False
    worker._material_captures = SimpleNamespace(due=lambda: None)
    worker._pending_work_command = worker._storage_pause = worker._work_binding = None
    worker._service_stop = False
    worker._cancel_event = Event()
    for name in ('execution', 'transport', 'checkpoint', 'storage'):
        setattr(worker, '_' + name + '_dirty', Event())
    worker._checkpoint_memory_generation = 0
    pumped, woke = Event(), Event()
    worker._runner = SimpleNamespace(_thread=current_thread(), wake=woke.set)
    worker._peer = SimpleNamespace(drain_releases=lambda **kwargs: 0)
    worker._transport = None
    worker._pump_checkpoint = pumped.set
    worker._pump_storage_pause = worker._pump_execution_control = lambda: None
    workspace = FrameWorkspace(65536, worker._wake_frame_workspace)
    thread = Thread(target=worker._serve_work)
    thread.start()
    try:
        with workspace.business_scope():
            workspace.claim('business', 4096)
        assert pumped.wait(2), 'Original saver must see returned business room'
        assert not woke.is_set(), 'No transport event occurred during this empty poll'
        worker._wake_transport()
        assert woke.wait(2), 'Original transport readiness must still wake business'
        woke.clear()
        worker._wake_frame_workspace('native')
        assert woke.wait(2), 'Provider releases must still relay through the service'
    finally:
        with worker._work_condition:
            worker._service_stop = True
            worker._work_condition.notify_all()
        thread.join(2)
    assert not thread.is_alive()


def test_unregistered_cut_dto_is_rejected_without_queue_ownership():
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from test_runtime_v3_c import make, bounds
    value = runner()
    value.bounds = bounds()
    value._sealed_cut = None
    command = {'kind': 'cut', 'request': make('CutRequest')}
    with pytest.raises(DataflowError, match='registered checkpoint_capture'):
        value.receive(command)
    assert value._queue_metadata_bytes == 0 and not value._queue
