"""Bounded, attempt-local control over the original Exchange carriers."""
import socket
import struct
import time
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.transport import reject_runtime_transport, validate_control_frame
from demiflow.execution.exchange.peer_control import MAX_FRAME
from demiflow.execution.worker.peer_delivery import PeerDeliveries
from demiflow.execution.worker.transport import WorkerTransport
from test_d11_transports import bounds, pair

GRANT = 'e' * 64
EDGE = 'a' * 64
DELIVERY = 'b' * 64


def _next(peer):
    deadline = time.monotonic() + 2
    while time.monotonic() < deadline:
        result = peer.control.take()
        if result is not None:
            return result
        time.sleep(.002)
    pytest.fail('no control progress')


@pytest.mark.parametrize('local', [True, False])
def test_existing_peer_pump_carries_bounded_receipts_and_retires_descriptors(bounds, local):
    producer, receiver = pair(bounds, same_process=local)
    try:
        address = None if local else receiver.prepare_peer_control()
        receiver.bind_control(GRANT, address, producer.endpoint, sender=False)
        producer.bind_control(GRANT, address, receiver.endpoint, sender=True)
        # Empty inputs can acknowledge EOF immediately, with no preceding
        # data from the producer. No polling for connection readiness.
        receiver.control.send(GRANT, dict(reverse=True))
        assert _next(producer) == (GRANT, dict(reverse=True))
        for n in range(4):
            message = dict(sequence=n, name='description')
            producer.control.send(GRANT, message)
            assert _next(receiver) == (GRANT, message)
            receiver.control.send(GRANT, dict(sequence=n))
            assert _next(producer) == (GRANT, dict(sequence=n))
        with pytest.raises(DataflowError):
            producer.control.send(
                GRANT, dict(body='x' * (bounds.max_resident_bytes + 1)))
        receiver.control.retire()
        producer.control.retire()
        with pytest.raises(DataflowError):
            producer.control.send(GRANT, dict(late=True))
    finally:
        producer.close()
        receiver.close()
    assert producer._files == receiver._files == 0


@pytest.mark.parametrize('frame', [b'x' * 32, bytes.fromhex(GRANT) + struct.pack('!I', 15) + b'{',
                                   bytes.fromhex(GRANT) + struct.pack('!I', MAX_FRAME + 1)])
def test_unknown_grant_truncated_and_oversize_frames_fail_closed(bounds, frame):
    producer, receiver = pair(bounds, same_process=False)
    try:
        address = receiver.prepare_peer_control()
        receiver.bind_control(GRANT, address, producer.endpoint, sender=False)
        with socket.create_connection((address['host'], address['port'])) as client:
            client.sendall(frame)
        with pytest.raises(DataflowError, match='control failed'):
            _next(receiver)
    finally:
        producer.close(cancelled=True)
        receiver.close(cancelled=True)
    assert producer._files == receiver._files == 0


def test_transport_authority_never_enters_recovery_or_dispatches_business_commands():
    with pytest.raises(DataflowError):
        reject_runtime_transport({'nested': [{'schema': 'demiflow.transport_binding.v4'}]})
    with pytest.raises(DataflowError):
        reject_runtime_transport({'peer_grant': GRANT})
    for payload in (dict(phase='producer_released'), dict(kind='resume'), dict(phase='stream_end')):
        with pytest.raises(DataflowError):
            validate_control_frame(payload)


def test_real_outbox_retries_original_after_revocation_and_distinguishes_credit_from_lifetime(bounds):
    class Executor:
        _instance_services = SimpleNamespace(bounds=bounds)

        def __init__(self):
            self.admitted = []

        def notify(self, delivery):
            self.admitted.append(delivery)

        def _wake_transport(self):
            pass

    executor = Executor()
    sent, returned, released = [], [], []
    control = SimpleNamespace(queued=0, descriptions=0, send=lambda grant, payload: sent.append((grant, payload)))
    peer = SimpleNamespace(control=control, try_release=lambda key: True)
    transport = WorkerTransport(executor, peer)
    direct = transport.direct = PeerDeliveries(transport)
    route = dict(edge_id=EDGE, producer_partition='p', target_partition='q', route_epoch=2)
    direct.bind([route], object(), GRANT, sender=True)
    payload = dict(route, delivery_id=DELIVERY, block={'row_count': 2},
                   first_route_sequence=0, last_route_sequence=1)
    transport.publish(DELIVERY, owner=('w', 1), partition='p', key='original', lease='credit',
        channels=SimpleNamespace(release=returned.append), notify=executor.notify,
        payload=payload, on_released=lambda: released.append('body'))
    assert direct.publish(payload)
    receipt = dict(delivery_id=DELIVERY, producer_partition='p')
    def queue(phase, revision):
        direct._receipt(GRANT, dict(receipt, phase=phase, revision=revision))
    queue('queue_accepted', 1)
    direct._receipt(GRANT, dict(phase='receiver_capacity', revision=3))
    queue('queue_deferred', 2)
    assert sent == [(GRANT, payload)] * 2 and not returned
    queue('queue_accepted', 4)
    tail = dict(route, scope='edge', last_route_sequence=1)
    direct.finish(tail)
    ends = []
    runner = SimpleNamespace(_send=lambda kind, payload: ends.append((kind, payload)))
    partial = dict(receipt, phase='consumer', consumed_rows=1, admitted=False, released=False)
    with pytest.raises(DataflowError):
        direct._receipt('0' * 64, partial)
    direct._receipt(GRANT, partial)
    with pytest.raises(DataflowError):
        direct._receipt(GRANT, dict(partial, consumed_rows=0))
    direct.flush_tails(runner)
    assert not ends and not returned
    adopted = dict(partial, consumed_rows=2, admitted=True)
    direct._receipt(GRANT, adopted)
    direct._receipt(GRANT, adopted)
    direct.flush_tails(runner)
    assert returned == ['credit'] and executor.admitted == [DELIVERY]
    assert control.descriptions == 0 and transport._published[DELIVERY].description is None
    assert ends == [('eoi', tail)] and not released and not direct.drained()
    direct._receipt(GRANT, dict(phase='stream_end', tail=tail))
    assert not direct.drained()
    direct._receipt(GRANT, dict(adopted, released=True))
    assert released == ['body'] and direct.drained()


def test_new_deferral_on_the_same_peer_keeps_its_own_capacity_wakeup():
    messages = []
    control = SimpleNamespace(send=lambda key, value: messages.append((key, value)))
    direct = PeerDeliveries(SimpleNamespace(peer=SimpleNamespace(control=control)))
    direct.readers[DELIVERY] = SimpleNamespace(grant=GRANT)
    deferred = dict(phase='queue_deferred', delivery_id=DELIVERY, revision=1)
    assert direct.reply(deferred)
    first = direct.capacity_waiters()
    assert direct.reply(dict(deferred, revision=3))
    assert first == {GRANT} and direct.capacity_waiters() == {GRANT}
    assert not direct.capacity_waiters()


@pytest.mark.parametrize('frontier, last, valid', [
    (None, None, True), (-1, None, True), (0, 0, True),
    (-1, 0, False), (0, None, False), (1, 0, False), (0, 1, False),
])
def test_live_tail_checks_empty_restored_and_nonempty_prefixes(frontier, last, valid):
    sent = []
    control = SimpleNamespace(send=lambda grant, payload: sent.append((grant, payload)))
    direct = PeerDeliveries(SimpleNamespace(peer=SimpleNamespace(control=control)))
    route = dict(edge_id=EDGE, producer_partition='p', target_partition='q', route_epoch=2)
    direct.bind([route], object(), GRANT, sender=False)
    command = dict(route, scope='edge', last_route_sequence=last)
    runner = SimpleNamespace(_memory_frontiers={} if frontier is None else {EDGE: {'p': frontier}})
    if valid:
        direct.check_end(runner, command)
        assert sent == [(GRANT, dict(phase='stream_end', tail=command))]
        assert direct.inputs[EDGE, 'p'].ended
    else:
        with pytest.raises(DataflowError, match='consumed prefix'):
            direct.check_end(runner, command)
        assert not sent and not direct.inputs[EDGE, 'p'].ended


@pytest.mark.parametrize('interleave', ['none', 'short', 'other', 'queued'])
def test_only_real_unsent_final_prefix_can_be_replaced(bounds, interleave):
    import json
    from demiflow.execution.exchange.peer_control import PeerControl, _Link
    peer = PeerControl(SimpleNamespace(_bounds=bounds))
    peer._notify = lambda: None
    link = peer.allowed[GRANT] = _Link(None, None, None)
    admitted = dict(phase='consumer', delivery_id=DELIVERY, producer_partition='x',
                    consumed_rows=2, admitted=True, released=False)
    peer.send(GRANT, admitted)
    old = bytes(link.sent[0])
    released = dict(admitted, released=True)
    if interleave == 'short':
        link.advance(1)
        peer.queued -= 1
    elif interleave == 'queued':
        peer.send(GRANT, dict(phase='receiver_capacity', revision=1,
                              schema='demiflow.receiver_admission.v1'))
    elif interleave == 'other':
        released['delivery_id'] = 'c' * 64
    peer.send(GRANT, released)
    assert peer.queued == sum(map(len, link.sent))
    assert len(link.sent) == {'none': 1, 'short': 2, 'other': 2, 'queued': 3}[interleave]
    if interleave != 'none':
        assert bytes(link.sent[0]) == (old[1:] if interleave == 'short' else old)
    assert json.loads(bytes(link.sent[-1])[4:]) == released


def test_single_route_codec_has_no_in_band_route_or_fallback():
    from demiflow.execution.contracts.transport import (
        SINGLE_ROUTE_BINDING, decode_peer_frame, encode_peer_frame,
    )
    route = dict(edge_id=EDGE, producer_partition='source', target_partition='reader', route_epoch=1)
    with pytest.raises(DataflowError):
        reject_runtime_transport({'schema': SINGLE_ROUTE_BINDING})
    receipt = dict(phase='consumer', delivery_id=DELIVERY, producer_partition='source',
                   consumed_rows=2, admitted=True, released=True)
    messages = [receipt, dict(phase='receiver_capacity', revision=1, schema='demiflow.receiver_admission.v1')]
    for message in messages:
        raw = encode_peer_frame(message, route=route)
        assert b'source' not in raw and decode_peer_frame(raw, route=route) == message
        validate_control_frame(decode_peer_frame(raw, route=route))
    for forged in (dict(receipt, producer_partition='wrong'), dict(receipt, extra=1)):
        with pytest.raises(DataflowError):
            encode_peer_frame(forged, route=route)
    for raw in (b'[4,1', b'[4,1,0]', b'[true,1]', b'[7]', b'{}', b'[5,{"k":1,"k":1}]'):
        with pytest.raises(DataflowError):
            decode_peer_frame(raw, route=route)
    with pytest.raises(DataflowError):
        validate_control_frame(decode_peer_frame(b'[4,false]', route=route))
