"""Queue custody composes with the real frame grant and original delivery."""
import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.transport import validate_transport_ack
from demiflow.execution.exchange.dataflow_transport import PeerBuffers
from demiflow.execution.exchange.deliveries import DeliveryExchange
from demiflow.execution.worker.frame_workspace import FrameWorkspace
from test_d11_delivery_admission import plan, owner, message, sha
from test_d11_transports import endpoint, record


def test_unread_queue_holding_cannot_hide_beneath_the_active_codec_or_save():
    wakes = []
    space = FrameWorkspace(1024, wakes.append)
    assert space.hold_queue(600)
    with space.business_scope():
        with pytest.raises(DataflowError) as busy:
            space.claim('business', 700)
        assert busy.value.context['queued_workspace_bytes'] == 600
        assert space.query() == 424  # Failed growth made no allocation/grant.
        space.release_queue(600)
        space.claim('business', 700)
        assert space.query() == 324
    assert space.query() == 1024
    assert space.hold_queue(600)
    space.release_queue(600, to_business=True)
    assert space.query() == 424  # The very same live command still owns bytes.
    space.observe_business(600)
    with space.business_scope():
        with pytest.raises(DataflowError):
            space.hold_capture('same-cut', 500)
    space.observe_business(0)
    assert space.query() == 1024
    with pytest.raises(DataflowError):
        space.release_queue(1)


def test_queue_receipts_admit_four_inputs_without_consuming_credit_and_retry_exact_tail(tmp_path):
    from test_runtime_v3_artifact_accounting import store_fixture
    with store_fixture(tmp_path) as (_,store,_):
        graph, physical, works = plan(limit=8)
        from dataclasses import replace
        physical=replace(physical,policy=replace(physical.policy,store_id=store.store_id))
        exchange = DeliveryExchange(bounds=physical.bounds,physical=physical,store=store)
        exchange.bind_admission(physical, graph, works)
        p = PeerBuffers(bounds=physical.bounds, endpoint=endpoint('p'))
        c = PeerBuffers(bounds=physical.bounds, endpoint=endpoint('c'))
        p.bind_peer(c.endpoint, shared_allowed=True)
        c.bind_peer(p.endpoint, shared_allowed=True)
        producer, consumer = owner('p', works['p'], p), owner('c', works['c'], c)
        sent, producer_commands, payloads = [], [], []
        consumer.send_business, producer.send_business = sent.append, producer_commands.append

        def receipt(phase, revision, value=None):
            value = dict(schema='demiflow.receiver_admission.v1', phase=phase, revision=revision,
                         **({} if value is None else dict(delivery_id=value['delivery_id'], producer_partition='p')))
            for target, command in exchange.receive_admission(value, consumer,
                    work_id=works['c'].work_id, assignment_epoch=1):
                target.send_business(command)

        try:
            for index in range(4):
                locator = p.put((record({'n': index}),), format='records', row_count=1,
                    encoded_bytes=10, carriers=('local_channel',), deadline_ms=500)
                value = message(sha('receiver-' + str(index)), locator, bounds=physical.bounds, ordinal=index)
                payloads.append(value)
                exchange.route(value, physical.exchanges[0], producer, {'c': consumer},
                               parking=False, bounds=physical.bounds)
            assert len(sent) == 1
            for index, value in enumerate(payloads):
                receipt('queue_accepted', index + 1, value)
            assert [value['delivery_id'] for value in sent] == [value['delivery_id'] for value in payloads]
            assert len(p._buffers) == 4 and not producer_commands
            assert all(not item.admitted and not item.released for item in exchange._inflight.values())
            # The receiver gives back actual unread tail roots. The driver still
            # owns their original locators, ordered identities and producer duty.
            receipt('queue_deferred', 5, payloads[3])
            receipt('queue_deferred', 6, payloads[2])
            assert len(sent) == 4 and len(p._buffers) == 4
            receipt('receiver_capacity', 7)
            assert sent[-1] == sent[2]
            receipt('queue_accepted', 8, payloads[2])
            assert sent[-1] == sent[3]
            receipt('queue_accepted', 9, payloads[3])
            assert len(sent) == 6 and not producer_commands
            with pytest.raises(DataflowError):
                exchange.receive_admission(dict(schema='demiflow.receiver_admission.v1',
                    phase='queue_deferred', revision=10, delivery_id=payloads[0]['delivery_id'],
                    producer_partition='p'), consumer, work_id=sha('different-work'), assignment_epoch=1)
            for value in payloads:
                p.release(value['block']['peer']['key'])
        finally:
            c.close(cancelled=True)
            p.close(cancelled=True)


def test_receiver_receipt_is_versioned_and_does_not_accept_fake_consumption():
    value = dict(schema='demiflow.receiver_admission.v1', phase='queue_accepted',
                 revision=1, delivery_id=sha('d'), producer_partition='p')
    validate_transport_ack(value)
    for changed in (dict(value, consumed_rows=1), dict(value, revision=True),
                    dict(value, schema='demiflow.receiver_admission.v2')):
        with pytest.raises(DataflowError):
            validate_transport_ack(changed)
