"""Real sockets and original native worker authorities; no replacement kernels."""
from contextlib import contextmanager
from dataclasses import replace
import json
import socket
import struct
import threading
import time
import pytest

from demiflow.execution.contracts.dataflow import thaw_record_value, TransportEndpoint
from demiflow.execution.contracts.transport import endpoint_document
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.storage.objects import RunArtifactStore
from demiflow.execution.exchange.dataflow_transport import PeerBuffers, read_peer
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from test_runtime_v3_b import worker_env, _events, _cut, _start, _send


@contextmanager
def peer_store(tmp_path, *, max_files=16, controller=False):
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    bounds = replace(bounds, max_row_bytes=4 << 20, max_resident_bytes=16 << 20,
                     max_open_files=max_files, timeout_ms=1000)
    store = RunArtifactStore(root=tmp_path / 'store', store_id='peer-test', journal=None, bounds=bounds)
    import uuid
    birth = uuid.uuid4().hex
    sender = TransportEndpoint('sender-' + birth, None, 'boot', 'host', 'sender-process', None,
                               ('tcp',), ('record_frames',))
    endpoint = TransportEndpoint(None if controller else 'receiver-' + birth,
        'controller-' + birth if controller else None, 'receiver-boot', 'host', 'receiver-process', None,
        ('tcp',), ('record_frames',))
    peer = PeerBuffers(bounds=bounds, store=store, endpoint=sender)
    receiver = PeerBuffers(bounds=bounds, endpoint=endpoint, serve=False)
    peer.bind_peer(endpoint, shared_allowed=False)
    receiver.bind_peer(sender, shared_allowed=False)
    try:
        yield peer, receiver, store, bounds
    finally:
        receiver.close(cancelled=True)
        peer.close(cancelled=True)
        assert not peer._active and not any(value.sending for value in peer._buffers.values())
        assert not any(t.is_alive() for t in (peer._thread, *peer._threads))
        assert store.open_file_slots == peer._files == receiver._files == 0
        store.close()


def _put(peer, body):
    return peer.put(body, format='record_frames', row_count=1, encoded_bytes=len(body),
                    carriers=('tcp',), deadline_ms=1000)


def _read(locator, receiver, bounds):
    borrowed = read_peer(locator, bounds=bounds, receiver=receiver.endpoint, transport=receiver,
                         deadline_ms=1000, on_released=lambda: None)
    value = bytes(borrowed.body)
    borrowed.close()
    assert receiver.drain_releases() == 1
    return value


@pytest.mark.parametrize('max_files,capacity', [(7, 1), (8, 4)])
def test_peer_concurrency_uses_original_fd_grant_and_low_budget_falls_back(tmp_path, max_files, capacity):
    with peer_store(tmp_path, max_files=max_files) as (peer, receiver, store, bounds):
        assert peer._files == store.open_file_slots == 2  # actual TCP and Unix listeners
        clients = []
        # Preserve the original low/high admission windows by occupying real
        # unrelated descriptors in the same store grant, not a copied counter.
        with store.file_slots(max_files - 2 - capacity):
            try:
                clients = [socket.create_connection(peer._address) for _ in range(capacity)]
                deadline = time.monotonic() + 1
                while len(peer._active) != capacity and time.monotonic() < deadline:
                    time.sleep(.001)
                assert len(peer._active) == capacity and store.open_file_slots == max_files
                with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
                    with store.file_slots(1):
                        raise AssertionError('descriptor admitted beyond the original grant')
            finally:
                for client in clients:
                    client.close()
                deadline = time.monotonic() + 1
                while peer._active and time.monotonic() < deadline:
                    time.sleep(.001)
                assert not peer._active
        with store.file_slots(store.PUT_FILES):
            assert store.open_file_slots == 2 + store.PUT_FILES
        locator = _put(peer, b'same bytes')
        assert _read(locator, receiver, bounds) == b'same bytes'
        peer.release(locator['key'])
        assert peer.retained_bytes == receiver.retained_bytes == 0


def test_slow_peer_does_not_block_another_reader_and_ack_cannot_free_sender(tmp_path):
    with peer_store(tmp_path) as (peer, receiver, store, bounds):
        slow, fast = _put(peer, b'x' * (4 << 20)), _put(peer, b'fast')
        client = socket.socket()
        client.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024)
        client.connect((slow['tcp']['host'], slow['tcp']['port']))
        request = json.dumps({'key': slow['key'], 'token': slow['tcp']['token'],
                             'reader': endpoint_document(receiver.endpoint), 'carrier': 'tcp'}).encode()
        client.sendall(struct.pack('!I', len(request)) + request)
        deadline = time.monotonic() + 1
        while not peer._buffers[slow['key']].sending and time.monotonic() < deadline:
            time.sleep(.001)
        assert peer._buffers[slow['key']].sending == 1
        assert _read(fast, receiver, bounds) == b'fast'
        peer.release(fast['key'])
        released, errors = threading.Event(), []
        def release():
            try:
                peer.release(slow['key'])
                released.set()
            except BaseException as exc:
                errors.append(exc)
        thread = threading.Thread(target=release)
        thread.start()
        try:
            assert not released.wait(.04)
            assert peer._bytes == (4 << 20) + 256 and slow['key'] in peer._buffers
        finally:
            client.close()
            thread.join(2)
        assert not errors and released.is_set() and peer._bytes == 0


@contextmanager
def native_batch(tmp_path, monkeypatch):
    with worker_env(tmp_path, rows=[{'x': n} for n in range(4)], queue_depth=4) as env:
        producer, consumer = env.make(), env.make('transform')
        _start(producer.worker)
        _start(consumer.worker)
        # This fixture is the original driver boundary, with one source owner.
        # Grant its original run allowance: a one-max-row helper window pauses
        # after one small row because the next unknown row needs a full reserve.
        limits = env.execution._action.context.limits
        assert limits['checkpoint_unconfirmed_rows'] >= 4
        _send(producer.worker, {'kind': 'resume', 'source_credit': {
            'rows': 4, 'bytes': limits['checkpoint_unconfirmed_bytes']}})
        for _ in range(4):
            producer.worker.step(max_records=1, deadline_ms=50)
            # This transport test needs four actual independent blocks. Seal
            # each original row explicitly now ordinary output may aggregate.
            producer.worker._runner._flush_delivery_blocks(reason='full')
        commands = [dict(thaw_record_value(e.payload), kind='data')
                    for e in _events(producer) if e.kind == 'data']
        assert len(commands) == 4
        assert all(c['block']['peer']['max_batch_records'] == 32 for c in commands)
        sockets, connect = [], PeerBuffers._connection
        def counted(owner, *args, **kwargs):
            result = connect(owner, *args, **kwargs)
            sockets.append(result[1])
            return result
        monkeypatch.setattr(PeerBuffers, '_connection', counted)
        yield producer, consumer, commands, sockets


def _assert_receipts(acks, commands):
    from demiflow.execution.contracts.transport import validate_transport_ack
    for ack in acks:
        validate_transport_ack(ack)
    # Queue custody is a separate receipt; it never proves row consumption
    # or the physical release exercised by this original qualification.
    acks = [ack for ack in acks if ack['phase'] == 'consumer']
    assert [(ack['delivery_id'], ack['consumed_rows'], ack['admitted'], ack['released'])
            for ack in acks] == [(command['delivery_id'], 1, True, released)
                                for command in commands for released in (False, True)]


def test_ready_batch_runs_original_step_order_and_per_record_ack(tmp_path, monkeypatch):
    with native_batch(tmp_path, monkeypatch) as (producer, consumer, commands, sockets):
        for command in commands:
            _send(consumer.worker, command)
        assert len(producer.worker._runner._credits) == 4
        runner = consumer.worker._runner
        polls, original = [], runner.step
        def step(**kwargs):
            polls.append(kwargs)
            return original(**kwargs)
        monkeypatch.setattr(runner, 'step', step)
        assert runner._step_ready() >= 4
        assert polls == [{'max_records': 1, 'deadline_ms': 50}] * 4
        assert len(sockets) == 4 and len(consumer.worker._peer._outgoing) <= 1
        acks = [thaw_record_value(e.payload) for e in _events(consumer) if e.kind == 'ack']
        _assert_receipts(acks, commands)
        for ack in acks:
            if ack['phase'] == 'consumer':
                _send(producer.worker, dict(ack, kind='ack'))
        assert not producer.worker._runner._credits
        assert producer.worker._runner._peer._bytes == 0


@pytest.mark.parametrize('failure', ['digest', 'sequence', 'business'])
def test_second_frame_failure_keeps_original_success_prefix_only(tmp_path, monkeypatch, failure):
    with native_batch(tmp_path, monkeypatch) as (producer, consumer, commands, sockets):
        runner = consumer.worker._runner
        if failure == 'digest':
            commands[1]['block']['peer']['sha256'] = '0' * 64
        elif failure == 'sequence':
            commands[1]['first_route_sequence'] = commands[1]['last_route_sequence'] = commands[0]['first_route_sequence']
        else:
            original, called = runner._push, []
            def push(*args):
                called.append(True)
                if len(called) == 2:
                    raise ValueError('original business failure')
                return original(*args)
            monkeypatch.setattr(runner, '_push', push)
        for command in commands:
            _send(consumer.worker, command)
        with pytest.raises((DataflowError, ValueError)) as caught:
            runner._step_ready()
        assert ('checksum' if failure == 'digest' else 'duplicate' if failure == 'sequence'
                else 'original business failure') in str(caught.value)
        acks = [thaw_record_value(e.payload) for e in _events(consumer) if e.kind == 'ack']
        _assert_receipts(acks, commands[:1])
        assert len(runner._queue) == 2
        assert len(consumer.worker._peer._outgoing) <= 1 and runner._read_batch is None
        assert len(producer.worker._runner._credits) == 4


def test_ready_read_stops_before_cut_and_closes_slow_step_at_original_deadline(tmp_path, monkeypatch):
    with native_batch(tmp_path, monkeypatch) as (producer, consumer, commands, sockets):
        runner = consumer.worker._runner
        _send(consumer.worker, commands[0])
        _send(consumer.worker, commands[1])
        consumer.worker.request_cut(_cut(consumer))
        _send(consumer.worker, commands[2])
        assert runner._ready_peer_commands() == commands[:2]
        # receive owns a private descriptor so processing can retire its
        # locator without mutating the producer's replay/capture evidence.
        queued_second, queued_after_cut = runner._queue[1], runner._queue[3]
        assert queued_second == commands[1] and queued_after_cut == commands[2]
        original = runner._push
        def slow(*args):
            time.sleep(.06)
            return original(*args)
        monkeypatch.setattr(runner, '_push', slow)
        runner._step_ready()
        assert runner._queue[0] is queued_second
        assert len(consumer.worker._peer._outgoing) <= 1
        monkeypatch.setattr(runner, '_push', original)
        runner._step_ready()
        assert runner._queue[0]['kind'] == 'cut' and runner._queue[1] is queued_after_cut
        assert 'peer' in commands[0]['block']  # Original producer metadata survives.
        acks = [thaw_record_value(e.payload) for e in _events(consumer) if e.kind == 'ack']
        _assert_receipts(acks, commands[:2])


@pytest.mark.parametrize('hint', [None, True, 0, 33, '32'])
def test_absent_or_invalid_hint_cannot_expand_the_consumer_window(tmp_path, monkeypatch, hint):
    import copy
    from demiflow.execution.exchange.dataflow_transport import peer_batch_limit
    with native_batch(tmp_path, monkeypatch) as (producer, consumer, commands, sockets):
        for command in commands:
            malformed = copy.deepcopy(command)
            if hint is None:
                malformed['block']['peer'].pop('max_batch_records')
            else:
                malformed['block']['peer']['max_batch_records'] = hint
            assert peer_batch_limit(malformed['block']['peer']) == 1
            with pytest.raises(DataflowError, match='INVALID_CONTRACT'):
                _send(consumer.worker, malformed)
        assert not consumer.worker._runner._queue and not sockets
        assert len(producer.worker._runner._credits) == 4
        # The positive fallback still executes one input at a time, using the
        # explicit bounded field required by the current closed peer protocol.
        for command in commands:
            command['block']['peer']['max_batch_records'] = 1
            _send(consumer.worker, command)
        runner = consumer.worker._runner
        assert len(runner._ready_peer_commands()) == 1
        runner._step_ready()
        assert len(runner._queue) == 3 and len(sockets) == 1
        assert len(consumer.worker._peer._outgoing) <= 1


def test_close_unblocks_full_connection_window_and_releases_original_grant(tmp_path):
    with peer_store(tmp_path) as (peer, receiver, store, bounds):
        clients = [socket.create_connection(peer._address) for _ in range(4)]
        try:
            deadline = time.monotonic() + 1
            while len(peer._active) < 4 and time.monotonic() < deadline:
                time.sleep(.001)
            assert len(peer._active) == 4
            assert len(peer._threads) == 4 and store.open_file_slots == 6
            started = time.monotonic()
            peer.close()
            assert time.monotonic() - started < .5
            assert not peer._active and not peer._requests.qsize()
            assert store.open_file_slots == 0
        finally:
            for client in clients:
                client.close()
