import gc
import os
import threading
import weakref
from contextvars import ContextVar, copy_context
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.runtime import WorkerRuntime
from demiflow.execution.worker.transport import WorkerTransport, validate_restored_transport_frontier


@pytest.mark.parametrize('fail', [False, True])
def test_socket_binding_receipt_follows_actual_install_and_uses_inner_operation(fail):
    runtime = WorkerRuntime.__new__(WorkerRuntime)
    history = []

    def install(command):
        history.append(('install', command['operation_id']))
        if fail:
            raise DataflowError('FENCED', 'wrong physical boot')

    runtime.receive = install
    assert runtime.handle_socket_command({'type': 'dataflow_command',
        'operation_id': 'unrelated-envelope', 'command': {
            'kind': 'bind_transport', 'operation_id': 'binding-operation'}},
        bounds=None, send=lambda reply: history.append(('reply', reply))) is False
    assert history[0] == ('install', 'binding-operation')
    reply = history[1][1]
    assert reply['response_to'] == 'binding-operation'
    if fail:
        assert reply['error']['code'] == 'FENCED'
        assert 'transport_bound' not in reply
    else:
        assert reply == {'response_to': 'binding-operation', 'transport_bound': True}


def test_other_socket_dataflow_commands_keep_original_one_way_behavior():
    runtime = WorkerRuntime.__new__(WorkerRuntime)
    received, replies = [], []
    runtime.receive = received.append
    command = {'kind': 'resume'}
    runtime.handle_socket_command({'type': 'dataflow_command', 'command': command},
                                  bounds=None, send=replies.append)
    assert received == [command]
    assert replies == []


@pytest.mark.parametrize('kind,value', [('prepare_transport_probe', {'descriptor': 'exact'}),
    ('check_transport_probe', True), ('finish_transport_probe', None), ('retire_transport_peer', False)])
def test_socket_probe_reply_preserves_actual_result(kind, value):
    runtime = WorkerRuntime.__new__(WorkerRuntime)
    runtime.receive = lambda command: value
    replies = []
    runtime.handle_socket_command({'type': 'dataflow_command', 'operation_id': 'wrong',
        'command': {'kind': kind, 'operation_id': 'original'}}, bounds=None, send=replies.append)
    assert replies == [{'response_to': 'original', 'transport_probe': value}]


class _Executor:
    def __init__(self):
        self._instance_services = SimpleNamespace(bounds=SimpleNamespace(max_pending_events=4))
        self.events = []
        self._mailbox = SimpleNamespace(send=self.events.append,
            try_send=lambda event: (self.events.append(event), True)[1])

    def _identity(self):
        return {'run_id': 'run', 'attempt': 1, 'fence': 'fence',
                'allocation_id': 'allocation', 'boot_id': 'boot',
                'plan_revision': 0, 'scope_id': 'scope', 'controller_epoch': 1}

    def _wake_transport(self):
        pass


class _Peer:
    def __init__(self):
        self.released = []
        self.fail = False

    def release(self, key):
        if self.fail:
            raise DataflowError('UNKNOWN_EFFECT', 'sender still holds the body')
        self.released.append(key)

    def try_release(self, key):
        self.release(key)
        return True


class _Runner:
    def __init__(self):
        self.admitted = []

    def notify(self, delivery):
        self.admitted.append(delivery)


def _published(*, on_released=None, key='body'):
    executor, peer, runner = _Executor(), _Peer(), _Runner()
    manager = WorkerTransport(executor, peer)
    credits = []
    owner, delivery = ('a' * 64, 1), 'd' * 64
    manager.publish(delivery, owner=owner, partition='partition', key=key,
                    lease='lease', channels=SimpleNamespace(release=credits.append),
                    notify=runner.notify, on_released=on_released)
    command = {'kind': 'ack', 'delivery_id': delivery,
               'work_id': owner[0], 'assignment_epoch': owner[1]}
    return executor, peer, runner, manager, credits, command


def test_admission_returns_only_credit_and_body_survives_old_runner_collection():
    executor, peer, runner, manager, credits, command = _published()
    manager.acknowledge(dict(command, phase='input_admitted'))
    assert credits == ['lease'] and not peer.released
    assert runner.admitted == [command['delivery_id']]
    old_runner = weakref.ref(runner)
    del runner
    gc.collect()
    assert old_runner() is None
    manager.acknowledge(dict(command, phase='release_body'))
    assert peer.released == ['body']
    event = executor.events[-1]
    assert (event.work_id, event.assignment_epoch) == (command['work_id'], 1)
    assert event.payload['phase'] == 'producer_released'
    manager.acknowledge(dict(command, phase='release_body'))
    assert peer.released == ['body'] and credits == ['lease']
    assert executor.events[-1] == event


def test_wrong_old_work_or_failed_cleanup_never_releases_or_confirms():
    executor, peer, runner, manager, credits, command = _published()
    with pytest.raises(DataflowError, match='original producer work'):
        manager.acknowledge(dict(command, phase='input_admitted', assignment_epoch=2))
    with pytest.raises(DataflowError, match='precedes input admission'):
        manager.acknowledge(dict(command, phase='release_body'))
    assert credits == [] and executor.events == []
    manager.acknowledge(dict(command, phase='input_admitted'))
    peer.fail = True
    with pytest.raises(DataflowError, match='sender still holds'):
        manager.acknowledge(dict(command, phase='release_body'))
    assert executor.events == [] and command['delivery_id'] in manager._published
    peer.fail = False
    manager.acknowledge(dict(command, phase='release_body'))
    assert executor.events[-1].payload['phase'] == 'producer_released'


def test_output_reservation_returns_only_after_original_physical_body_release():
    released = []
    executor, peer, runner, manager, credits, command = _published(
        on_released=lambda: released.append('actual body'))
    manager.acknowledge(dict(command, phase='input_admitted'))
    assert credits == ['lease'] and released == []
    peer.fail = True
    with pytest.raises(DataflowError, match='sender still holds'):
        manager.acknowledge(dict(command, phase='release_body'))
    assert released == []
    peer.fail = False
    manager.acknowledge(dict(command, phase='release_body'))
    manager.acknowledge(dict(command, phase='release_body'))
    assert released == ['actual body']


def test_durable_window_returns_actual_consumer_hold_without_deleting_stored_artifact():
    released = []
    executor, peer, runner, manager, credits, command = _published(
        key=None, on_released=lambda: released.append('actual material consumer'))
    manager.acknowledge(dict(command, phase='input_admitted'))
    assert credits == ['lease'] and not released
    manager.acknowledge(dict(command, phase='release_body'))
    manager.acknowledge(dict(command, phase='release_body'))
    assert released == ['actual material consumer'] and peer.released == []
    assert executor.events[-1].payload['phase'] == 'producer_released'


def test_full_original_outbox_retains_release_confirmation_without_blocking_controller():
    import time
    from dataclasses import replace
    from demiflow.execution.worker.mailbox import ControlMailbox
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    executor, peer, runner, manager, credits, command = _published()
    bounds = replace(resolve_runtime_policy({}, {}, provider='local')[1], max_pending_events=4)
    executor._mailbox = mailbox = ControlMailbox(bounds=bounds, check_stop=lambda: None)
    manager.acknowledge(dict(command, phase='input_admitted'))
    for index in range(4):
        manager.send_ack(('a' * 64, 1), {'phase': 'consumer', 'delivery_id': f'{index:064x}',
            'producer_partition': 'partition', 'consumed_rows': 1, 'admitted': True, 'released': True})
    manager.acknowledge(dict(command, phase='release_body'))
    assert peer.released == ['body'] and len(mailbox._outbox) == 4
    assert command['delivery_id'] in manager._published and not manager._settled
    service = threading.Thread(target=manager.drain_confirmations)
    service.start()
    deadline = time.monotonic() + 2
    while not manager._published[command['delivery_id']].ack_sending and time.monotonic() < deadline:
        time.sleep(.001)
    # The original service may wait on its outbox, but it holds no transport
    # lock and a duplicate synchronous controller message still returns.
    manager.acknowledge(dict(command, phase='release_body'))
    assert peer.released == ['body'] and len(mailbox._outbox) == 4
    mailbox.drain(max_events=1)
    service.join(2)
    assert not service.is_alive() and not manager._published
    events = mailbox.drain(max_events=4)
    assert len(events) == 4 and events[-1].payload['phase'] == 'producer_released'
    assert events[-1].work_id == command['work_id']


def test_consumer_release_keeps_original_work_and_monotonic_real_facts():
    executor, peer = _Executor(), _Peer()
    manager = WorkerTransport(executor, peer)
    owner = ('a' * 64, 1)
    release = manager.consumer({'delivery_id': 'd' * 64, 'producer_partition': 'p'},
                               owner=owner, rows=2)
    release.admit(2)
    assert executor.events[-1].payload['admitted'] is True
    assert executor.events[-1].payload['released'] is False
    release.release()
    assert executor.events[-1].payload['released'] is True
    assert (executor.events[-1].work_id, executor.events[-1].assignment_epoch) == owner


def test_independent_custody_returns_original_copy_without_consumer_ack():
    from demiflow.execution.contracts.recovery_contract import identity
    callbacks = []
    executor, peer, runner, manager, credits, original = _published(key=None,
        on_released=lambda: callbacks.append('actual release'))
    delivery = original['delivery_id']
    manager._published[delivery].payload_digest = identity({'original': 'descriptor'})
    command = dict(original, kind='operator_delivery_custody',
        park_receipt_id='f'*64, payload_digest=identity({'original': 'descriptor'}))
    for change in (dict(assignment_epoch=2), dict(payload_digest='0'*64)):
        with pytest.raises(DataflowError, match='absent-reader delivery'):
            manager.handoff_delivery(dict(command, **change))
    assert not credits and not callbacks and not executor.events
    manager.handoff_delivery(command)
    assert credits == ['lease'] and callbacks == ['actual release']
    assert not peer.released and not runner.admitted
    assert executor.events[-1].payload == dict(phase='producer_handed_off', delivery_id=delivery,
        producer_partition='partition', park_receipt_id='f'*64)
    manager.handoff_delivery(command)
    assert len(callbacks) == len(credits) == 1
    with pytest.raises(DataflowError):
        manager.acknowledge(dict(original, phase='input_admitted'))
    with pytest.raises(DataflowError):
        manager.handoff_delivery(dict(command, park_receipt_id='a'*64))


def test_failed_output_release_cannot_turn_into_success_on_retry():
    calls = []
    def failed():
        calls.append(1)
        raise RuntimeError('real output hold did not release')
    executor, peer, runner, manager, credits, command = _published(on_released=failed)
    manager.acknowledge(dict(command, phase='input_admitted'))
    with pytest.raises(RuntimeError, match='real output hold'):
        manager.acknowledge(dict(command, phase='release_body'))
    with pytest.raises(DataflowError, match='did not confirm cleanup'):
        manager.drain_confirmations()
    assert calls == [1] and not executor.events and manager._published


def test_decoder_can_release_independent_frames_before_input_admission():
    executor, peer = _Executor(), _Peer()
    manager = WorkerTransport(executor, peer)
    release = manager.consumer({'delivery_id': 'd' * 64, 'producer_partition': 'p'},
                               owner=('a' * 64, 1), rows=1)
    release.release()
    assert executor.events == []
    release.admit(1)
    assert executor.events[-1].payload['released'] is True


def test_final_ack_handoff_is_bounded_and_shares_ownership_with_original_io_drain():
    from dataclasses import replace
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    from demiflow.execution.worker.mailbox import ControlMailbox

    bounds = resolve_runtime_policy({}, {}, provider='local')[1]
    executor = _Executor()
    executor._mailbox = mailbox = ControlMailbox(bounds=bounds, check_stop=lambda: None)
    manager = WorkerTransport(executor, _Peer())
    manager.send_ack(('a' * 64, 1), {'phase': 'producer_released',
        'delivery_id': 'd' * 64, 'producer_partition': 'partition'})
    ack = mailbox._outbox[0]
    other = replace(ack, kind='ack', operation_id='e' * 64,
                    payload={'delivery_id': 'legacy', 'producer_partition': 'partition'})
    mailbox.send(other)
    with pytest.raises(DataflowError, match='exceed close receipt bound'):
        mailbox.take_transport_acks(max_bytes=2)
    assert tuple(mailbox._outbox) == (ack, other)
    # The IO pump wins this ACK; the close receipt must not copy it again.
    assert mailbox.drain(max_events=1) == (ack,)
    assert mailbox.take_transport_acks(max_bytes=-1) == ()
    mailbox.send(ack)
    taken = mailbox.take_transport_acks(max_bytes=bounds.max_control_bytes)
    assert len(taken) == 1 and taken[0]['operation_id'] == ack.operation_id
    assert taken[0]['work_id'] == 'a' * 64 and taken[0]['assignment_epoch'] == 1
    assert mailbox.drain(max_events=8) == (other,)
    assert mailbox.take_transport_acks(max_bytes=bounds.max_control_bytes) == ()


def test_late_terminal_satisfaction_does_not_reopen_a_sealed_finished_work():
    from collections import deque
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner

    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner.e = SimpleNamespace(_node_specs={'terminal': SimpleNamespace(kind='terminal')})
    runner._condition, runner._queue = threading.Condition(), deque()
    runner.bounds = SimpleNamespace(max_pending_events=4)
    runner._inputs_sealed, runner._finished = True, {'terminal'}
    runner._wake_generation = 0
    runner._checkpoint_wait_notification = lambda: None
    runner._work_binding = (SimpleNamespace(work_id='a' * 64), 1)
    command = {'kind': 'satisfy', 'work_id': 'a' * 64, 'assignment_epoch': 1}
    # The real business loop has sealed completed output and returned; the
    # driver now receives the last terminal delivery and asks it to stop again.
    runner.receive(command)
    assert not runner._queue, 'Duplicate satisfaction stranded work after its business owner exited'
    # The original driver broadcasts satisfaction to source/transform workers
    # too; this command has no terminal operation there, before or after seal.
    runner.e._node_specs = {'source': SimpleNamespace(kind='source')}
    for sealed in (True, False):
        runner._inputs_sealed = sealed
        runner.receive(command)
        assert not runner._queue
    # A sealed flag alone cannot claim a terminal really completed.
    runner.e._node_specs = {'terminal': SimpleNamespace(kind='terminal')}
    runner._inputs_sealed = True
    runner._finished.clear()
    runner.receive(command)
    assert list(runner._queue) == [command]


def test_legacy_recovery_requires_each_target_tail_before_reopening_business():
    spec = SimpleNamespace(edge_id='edge', channel_id='channel', mode='memory_incremental',
                           producer_partitions=('p',), consumer_partitions=('left', 'right'))
    frontier = {'schema': 'demiflow.worker-frontier.v3', 'emitted_eoi': [], 'durable_deliveries': {}}
    with pytest.raises(DataflowError, match='each target final routing ordinal'):
        validate_restored_transport_frontier(frontier, outputs=(spec,), partition='p', routing={'channel': 3})
    # No output, or a certified original EOI, needs no invented tail.
    validate_restored_transport_frontier(frontier, outputs=(spec,), partition='p', routing={'channel': 0})
    validate_restored_transport_frontier(dict(frontier, emitted_eoi=['edge']),
        outputs=(spec,), partition='p', routing={'channel': 3})
    with pytest.raises(DataflowError, match='pending deliveries'):
        validate_restored_transport_frontier(dict(frontier, durable_deliveries={'old': {}}),
            outputs=(), partition='p', routing={})


def test_v5_target_tails_use_real_ordinals_not_counts_or_another_partition():
    spec = SimpleNamespace(edge_id='edge', channel_id='channel', mode='memory_incremental',
                           producer_partitions=('p',), consumer_partitions=('left', 'right'))
    frontier = {'schema': 'demiflow.worker-frontier.v5',
                'transport_tails': {'edge': {'left': 2, 'right': 3}}}
    validate_restored_transport_frontier(frontier, outputs=(spec,), partition='p', routing={'channel': 4})
    for tails in ({'edge': {'left': 4}}, {'edge': {'other': 1}}, {'edge': {'left': True}}):
        with pytest.raises(DataflowError, match='differs from sealed routing facts'):
            validate_restored_transport_frontier(dict(frontier, transport_tails=tails),
                outputs=(spec,), partition='p', routing={'channel': 4})
    with pytest.raises(DataflowError, match='unversioned'):
        validate_restored_transport_frontier(dict(frontier, schema='demiflow.worker-frontier.v3'),
            outputs=(spec,), partition='p', routing={'channel': 4})


def test_real_native_alias_releases_original_input_after_old_work_and_runner_are_gone():
    """A -> B (derived native output) -> C; B's original service drains idle."""
    import numpy as np
    from demiflow.execution.contracts.dataflow import (
        Record, TransportEndpoint, describe_buffer_block, restore_buffer_block, clone_record,
    )
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    from demiflow.execution.exchange.dataflow_transport import PeerBuffers, read_peer
    from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
    from demiflow.execution.contracts.record_codec import row_bytes

    bounds = resolve_runtime_policy({}, {}, provider='local')[1]
    peers = [PeerBuffers(bounds=bounds) for _ in range(3)]
    producer, middle, consumer = peers
    endpoints = [TransportEndpoint(name, None, 'boot-' + name, 'host',
        'pytest-process-' + str(os.getpid()), None,
        ('local_ref', 'local_channel', 'tcp'), ('records', 'record_frames', 'buffer_views'))
        for name in ('a', 'b', 'c')]
    for peer, endpoint in zip(peers, endpoints):
        peer.bind_endpoint(endpoint)
    for left, right in ((0, 1), (1, 2)):
        peers[left].bind_peer(endpoints[right], shared_allowed=True)
        peers[right].bind_peer(endpoints[left], shared_allowed=True)

    events, released_original = [], threading.Event()

    def emit(event):
        events.append(event)
        if event.kind == 'ack' and event.payload.get('phase') == 'consumer' and event.payload['released']:
            released_original.set()

    executor = DataflowWorkerExecutor(
        services=SimpleNamespace(bounds=bounds, store=None, assignment=None),
        mailbox=SimpleNamespace(send=emit, try_send=lambda event: (emit(event), True)[1]))
    executor._identity = _Executor()._identity
    executor._peer = middle
    executor._work_binding = None
    executor._pump_execution_control = lambda: None
    executor._transport = manager = WorkerTransport(executor, middle)
    middle.set_wakeup(executor._wake_transport)
    service = threading.Thread(target=executor._serve_work, daemon=True)
    service.start()
    source_borrow = sink_borrow = None
    try:
        value = {'array': np.arange(32, dtype=np.int32)}
        source = Record('1' * 64, {'source': 's', 'position': 0}, None,
            value, row_bytes(value, max_bytes=bounds.max_row_bytes), 0)
        native = describe_buffer_block((source,), bounds=bounds)
        locator = producer.put(native, format='buffer_views', row_count=1,
            encoded_bytes=source.encoded_bytes, carriers=('local_channel',), deadline_ms=2000)
        release = manager.consumer({'delivery_id': '2' * 64, 'producer_partition': 'a'},
                                   owner=('3' * 64, 1), rows=1)
        source_borrow = read_peer(locator, bounds=bounds, receiver=endpoints[1],
            transport=middle, deadline_ms=2000, on_released=release.release)
        body = source_borrow.body
        row = restore_buffer_block(body.layout, body.buffers, owner=body.owner, bounds=bounds)[0]
        projection = row.inline.project((('array', 'array'),))
        output = clone_record(row, record_id='4' * 64, inline=projection)
        assert np.shares_memory(output.inline['array'], row.inline['array'])
        output_native = describe_buffer_block((output,), bounds=bounds)
        output_locator = middle.put(output_native, format='buffer_views', row_count=1,
            encoded_bytes=output.encoded_bytes, carriers=('local_channel',), deadline_ms=2000)
        runner = _Runner()
        old_runner = weakref.ref(runner)
        manager.publish('5' * 64, owner=('3' * 64, 1), partition='b', key=output_locator['key'],
                        lease=None, channels=None, notify=runner.notify)
        command = {'kind': 'ack', 'delivery_id': '5' * 64,
                   'work_id': '3' * 64, 'assignment_epoch': 1}
        sink_borrow = read_peer(output_locator, bounds=bounds, receiver=endpoints[2],
            transport=consumer, deadline_ms=2000,
            on_released=lambda: manager.acknowledge(dict(command, phase='release_body')))
        sink_body = sink_borrow.body
        sink_row = restore_buffer_block(sink_body.layout, sink_body.buffers,
                                       owner=sink_body.owner, bounds=bounds)[0]
        child = sink_row.inline['array'][5:9]
        assert np.shares_memory(child, output.inline['array'])
        assert not child.flags.writeable
        manager.acknowledge(dict(command, phase='input_admitted'))
        release.admit(1)
        source_borrow.close()
        source_borrow = None
        del row, body, projection, output, output_native, runner, value
        # The physical Worker is idle/new-work-capable; no old runner survives.
        gc.collect()
        assert old_runner() is None
        assert not released_original.wait(.05)
        assert middle.retained_bytes > 0
        assert child.tolist() == [5, 6, 7, 8]
        sink_borrow.close()
        sink_borrow = None
        del sink_row, sink_body
        consumer.drain_releases()
        assert not released_original.is_set()  # A native child is still a user.
        del child
        gc.collect()
        consumer.drain_releases()
        assert released_original.wait(2), 'Original idle Worker did not drain the old input release'
        final = [event for event in events if event.payload.get('phase') == 'consumer'][-1]
        assert (final.work_id, final.assignment_epoch) == ('3' * 64, 1)
        assert final.payload['consumed_rows'] == 1 and final.payload['released'] is True
        producer.release(locator['key'])
    finally:
        if source_borrow is not None:
            source_borrow.close()
        if sink_borrow is not None:
            sink_borrow.close()
        with executor._work_condition:
            executor._cancel_event.set()
            executor._service_stop = True
            executor._work_condition.notify_all()
        service.join(timeout=2)
        assert not service.is_alive()
        for peer in reversed(peers):
            peer.close(deadline_ms=2000, cancelled=True)


def test_direct_receiver_uses_its_original_context_and_cannot_overlap_business_step():
    from collections import deque
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner

    marker = ContextVar('transport_test_original_work')
    marker.set('receiver')
    receiver_context = copy_context()
    marker.set('producer')
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    work = SimpleNamespace(work_id='a' * 64)
    runner._work_binding = (work, 2)
    runner.e = SimpleNamespace(_work_binding=runner._work_binding, _cancel_event=threading.Event())
    from demiflow.execution.worker.frame_workspace import FrameWorkspace
    runner.e._frame_workspace = FrameWorkspace(1024, lambda owner: None)
    from test_runtime_v3_x import make_bounds
    runner.bounds = make_bounds(timeout_ms=2000)
    runner.services = SimpleNamespace(check_stop=lambda: None)
    runner._enter_node = lambda occurrence: None
    runner._leave_node = lambda previous: None
    runner._calls = None
    runner._dirty_metrics = set()
    runner._frame_call = lambda *args, **kwargs: None
    runner._condition = threading.Condition()
    runner._step_lock = threading.Lock()
    runner._paused = runner._inputs_sealed = False
    runner._sealed_cut = None
    runner._storage_pause_id = None
    runner._cut_controls = deque()
    runner._queue = deque()
    runner._direct_context = receiver_context
    runner._wake_generation = 0
    observed = []
    def receive(payload, *, prefetched, reservations, owner):
        observed.append((marker.get(), threading.get_ident()))
        return 1
        yield  # The original resumable delivery entry is an iterator.
    runner._receive_delivery_owned = receive
    runner.partition = 'receiver-partition'
    runner._finished = set()
    runner.e._kernels = {}
    runner.e._graph = SimpleNamespace(edges=(SimpleNamespace(
        edge_id='c'*64, consumer='consumer', input_port='input'),))
    payload = {'work_id': work.work_id, 'assignment_epoch': 2, 'edge_id': 'c'*64}
    # Cold original-output replay precedes every live-input shortcut, even
    # while no replay iterator is on the business stack. A native pending
    # call can otherwise let local_ref overtake its selected input prefix.
    for name, state, done in (
            ('_checkpoint_replay', SimpleNamespace(pending=True), 'pending'),
            ('_operator_replay', SimpleNamespace(closed=False), 'closed')):
        setattr(runner, name, state)
        assert runner.try_receive_direct(payload, object()) is False
        assert runner._ready_peer_commands() == []
        assert observed == []
        setattr(state, done, name == '_operator_replay')
    with runner._step_lock:
        assert runner.try_receive_direct(payload, object()) is False
    assert observed == []
    assert runner.try_receive_direct(payload, object()) is True
    assert observed == [('receiver', threading.get_ident())]
    assert marker.get() == 'producer'
    runner.e._work_binding = (SimpleNamespace(work_id='b' * 64), 3)
    assert runner.try_receive_direct(payload, object()) is False
    assert len(observed) == 1


@pytest.mark.parametrize('changed_work', [False, True])
def test_old_or_paused_producer_local_delivery_only_enqueues_on_control_thread(changed_work):
    import json
    from demiflow.execution.contracts.dataflow import Record, TransferBlock, TransportEndpoint
    from demiflow.execution.contracts.dataflow_codec import encode_wire
    from demiflow.execution.contracts.record_codec import row_bytes
    from demiflow.execution.contracts.transport import endpoint_document
    from demiflow.execution.exchange.dataflow_transport import PeerBuffers, read_peer
    from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
    from demiflow.planning.dataflow_policy import resolve_runtime_policy

    bounds = resolve_runtime_policy({}, {}, provider='local')[1]
    endpoints = [TransportEndpoint(name, None, 'boot-' + name, 'host', 'local-control-test',
        None, ('local_ref', 'local_channel', 'tcp'), ('records', 'record_frames'))
        for name in ('paused-producer', 'queued-receiver')]
    producer, receiver = [PeerBuffers(bounds=bounds, endpoint=endpoint) for endpoint in endpoints]
    producer.bind_peer(endpoints[1], shared_allowed=True)
    receiver.bind_peer(endpoints[0], shared_allowed=True)
    queued, invoked, failures = [], [], []
    class Consumer:
        def direct(self, payload, block):
            invoked.append(threading.get_ident())
            raise AssertionError('The control thread entered the consumer callback')
        def enqueue(self, payload):
            queued.append((threading.get_ident(), payload))
    consumer = Consumer()
    receiver.set_local_receiver(consumer.direct)
    receiver.set_local_enqueue(consumer.enqueue)
    executor = DataflowWorkerExecutor.__new__(DataflowWorkerExecutor)
    executor._instance_services = SimpleNamespace(bounds=bounds)
    executor._peer, executor._timeout_ms = producer, 2000
    executor._control_lock = threading.RLock()
    executor._cancel_event = threading.Event()
    executor._state = 'started'
    original = ('a' * 64, 1)
    executor._work_binding = (SimpleNamespace(work_id=('c' if changed_work else 'a') * 64),
                              2 if changed_work else 1)
    from collections import deque
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    pending_local = deque()
    executor._runner = runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner._paused, runner._sealed_cut, runner._inputs_sealed = not changed_work, None, False
    runner._condition, runner._queue, runner.e = threading.Condition(), pending_local, executor
    runner._queue_metadata_bytes = 0
    def receive(command):
        pending_local.append(command)
        runner._queue_metadata_bytes += runner._queued_command_bytes(command)
    runner.receive = receive
    executor._transport = manager = WorkerTransport(executor, producer)
    original_runner = _Runner()
    value = {'value': 7}
    row = Record('b' * 64, {'source': 's', 'position': 0}, None, value,
                 row_bytes(value, max_bytes=bounds.max_row_bytes), 0)
    locator = producer.put((row,), format='records', row_count=1,
        encoded_bytes=row.encoded_bytes, carriers=('local_ref', 'local_channel'), deadline_ms=2000)
    block = TransferBlock('demiflow.transfer_block.v1', 'd' * 64, 1, row.encoded_bytes, None, locator)
    payload = {'delivery_id': 'd' * 64, 'producer_partition': 'p', 'target_partition': 'r',
        'edge_id': 'edge', 'route_epoch': 1, 'first_route_sequence': 0, 'last_route_sequence': 0,
        'block': json.loads(encode_wire(block, type_name='TransferBlock', bounds=bounds))['payload']}
    manager.publish('d' * 64, owner=original, partition='p', key=locator['key'], lease=None,
        channels=None, notify=original_runner.notify, payload=payload,
        receiver=(endpoints[1].identity, 'e' * 64, 3))
    command = {'kind': 'deliver_local', 'delivery_id': 'd' * 64, 'producer_work_id': original[0],
        'producer_assignment_epoch': 1, 'receiver_work_id': 'e' * 64, 'receiver_assignment_epoch': 3,
        'receiver': endpoint_document(endpoints[1]), 'payload': payload}
    def control():
        try:
            executor._receive_local_delivery(command)
        except BaseException as exc:
            failures.append(exc)
    thread = threading.Thread(target=control, name='original-control-test', daemon=True)
    try:
        thread.start()
        thread.join(2)
        assert not thread.is_alive() and failures == [] and invoked == []
        if changed_work:
            assert not pending_local
            assert len(queued) == 1 and queued[0][0] == thread.ident
        else:
            # An active paused producer keeps its original FIFO. Its business
            # runner forwards only already published material, without calling
            # the receiving operator, before admitting any new business input.
            assert not queued and list(pending_local) == [command]
            assert WorkerGraphRunner._advance_local_delivery(executor._runner, material_only=True)
            assert not pending_local and invoked == []
            assert len(queued) == 1 and queued[0][0] == threading.get_ident()
        received = queued.pop()[1]
        assert (received['work_id'], received['assignment_epoch']) == ('e' * 64, 3)
        # The original body is read later by a business owner, without rerouting
        # it to the producer's new work or invoking the rejected direct callback.
        borrowed = read_peer(received['block']['peer'], bounds=bounds,
            receiver=endpoints[1], transport=receiver, deadline_ms=2000, on_released=lambda: None)
        assert borrowed.body[0].inline['value'] == 7
        borrowed.close()
        receiver.drain_releases()
        producer.release(locator['key'])
    finally:
        receiver.close(deadline_ms=2000, cancelled=True)
        producer.close(deadline_ms=2000, cancelled=True)


def test_physical_close_retries_real_held_view_without_closing_notification_ports():
    import numpy as np
    from demiflow.execution.contracts.dataflow import Record, TransportEndpoint, describe_buffer_block, restore_buffer_block
    from demiflow.execution.contracts.record_codec import row_bytes
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    from demiflow.execution.exchange.dataflow_transport import PeerBuffers, read_peer
    from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
    from demiflow.execution.worker.mailbox import ControlMailbox

    bounds = resolve_runtime_policy({}, {}, provider='local')[1]
    endpoints = [TransportEndpoint(name, None, 'boot-' + name, 'host', 'same-process', None,
        ('local_channel', 'tcp'), ('records', 'buffer_views', 'record_frames')) for name in ('close-a', 'close-b')]
    producer, receiver = [PeerBuffers(bounds=bounds, endpoint=endpoint) for endpoint in endpoints]
    producer.bind_peer(endpoints[1], shared_allowed=True)
    receiver.bind_peer(endpoints[0], shared_allowed=True)
    closed, released = [], []
    store = SimpleNamespace(close=lambda: closed.append('store'))
    mailbox = ControlMailbox(bounds=bounds, check_stop=lambda: None)
    original_close = mailbox.close
    def close_mailbox():
        closed.append('mailbox')
        original_close()
    mailbox.close = close_mailbox
    executor = DataflowWorkerExecutor(services=SimpleNamespace(bounds=bounds, store=store, assignment=None), mailbox=mailbox)
    executor._peer = receiver
    executor.assignment = SimpleNamespace(run_id='run', action_id='action', attempt=1, fence='fence',
        lease=SimpleNamespace(allocation_id=endpoints[1].allocation_id, boot_id=endpoints[1].boot_id),
        plan_revision=0, plan_id='f' * 64)
    executor._transport = manager = WorkerTransport(executor, receiver)
    release = manager.consumer({'delivery_id': 'd' * 64, 'producer_partition': 'close-a'},
                               owner=('b' * 64, 1), rows=1)
    release.admit(1)
    assert mailbox.drain(max_events=1)[0].payload['released'] is False
    def release_original():
        released.append(True)
        release.release()
    value = {'array': np.arange(16)}
    source = Record('a' * 64, {'source': 's', 'position': 0}, None, value,
                    row_bytes(value, max_bytes=bounds.max_row_bytes), 0)
    native = describe_buffer_block((source,), bounds=bounds)
    locator = producer.put(native, format='buffer_views', row_count=1,
        encoded_bytes=source.encoded_bytes, carriers=('local_channel',), deadline_ms=2000)
    borrowed = read_peer(locator, bounds=bounds, receiver=endpoints[1], transport=receiver,
                         deadline_ms=2000, on_released=release_original)
    body = borrowed.body
    rows = restore_buffer_block(body.layout, body.buffers, owner=body.owner, bounds=bounds)
    child = rows[0].inline['array'][2:5]
    borrowed.close()
    del rows, body, borrowed
    try:
        for _ in range(2):
            with pytest.raises(BaseExceptionGroup, match='worker cleanup failed'):
                executor.close()
            assert executor._closed is False and closed == [] and released == []
            assert child.tolist() == [2, 3, 4]
        del child
        gc.collect()
        executor.close()
        assert executor._closed is True and released == [True]
        assert closed == ['store', 'mailbox']
        runtime = WorkerRuntime.__new__(WorkerRuntime)
        receipt = runtime._final_observations({'kind': 'Drain'}, executor)
        assert len(receipt['final_transport_acks']) == 1
        final_ack = receipt['final_transport_acks'][0]
        assert (final_ack['work_id'], final_ack['assignment_epoch']) == ('b' * 64, 1)
        assert final_ack['payload']['released'] is True
        assert mailbox.drain(max_events=8) == ()
        executor.close()
        assert closed == ['store', 'mailbox']
    finally:
        child = None
        gc.collect()
        receiver.drain_releases()
        producer.release(locator['key'])
        receiver.close(deadline_ms=2000, cancelled=True)
        producer.close(deadline_ms=2000, cancelled=True)



@pytest.mark.parametrize('material_only', [False, True])
def test_credit_wait_moves_original_delivery_past_inputs_without_entering_business(material_only):
    from collections import deque
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner

    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner._condition = threading.Condition()
    earlier = {'kind': 'data', 'delivery_id': 'input-a'}
    later = {'kind': 'data', 'delivery_id': 'input-b'}
    first = {'kind': 'deliver_local', 'delivery_id': 'published-a'}
    second = {'kind': 'deliver_local', 'delivery_id': 'published-b'}
    tail = {'kind': 'edge_eoi', 'edge_id': 'original'}
    runner._queue = deque([earlier, first, later, second, tail])
    runner._queue_metadata_bytes = sum(runner._queued_command_bytes(command) for command in runner._queue)
    delivered = []
    runner.e = SimpleNamespace(_deliver_local=lambda command, *, direct:
                              delivered.append((command, direct)))
    def forbidden(command):
        raise AssertionError('Transport crossing a queued input must not enter business')
    runner._deliver_local = forbidden
    assert runner._advance_local_delivery(material_only=material_only)
    assert delivered == [(first, False)]
    assert list(runner._queue) == [earlier, later, second, tail]
    assert runner._advance_local_delivery(material_only=material_only)
    assert delivered == [(first, False), (second, False)]
    assert list(runner._queue) == [earlier, later, tail]
    assert not runner._advance_local_delivery(material_only=material_only)
