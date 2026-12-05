"""Exchange tests use sealed membership, real artifact ownership and original work IDs."""
from copy import deepcopy
from dataclasses import replace
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow import (
    CutContribution, CutRequest, PartitionWork, RecoveryImage, TransferBlock, RECOVERY_IMAGE_SCHEMA,
)
from demiflow.execution.contracts.dataflow_codec import compute_participant_id, compute_whole_work_id
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.contracts.transport import transfer_document, transfer_from_document
from demiflow.execution.exchange.deliveries import DeliveryExchange
from test_runtime_v3_artifact_accounting import store_fixture
from test_whole_channel_completion import _channel, _physical


class Endpoint:
    def __init__(self, partition):
        self.partition = partition
        self._work_started = True
        self.logical_worker_identity = (('allocation-' + partition, 'boot-' + partition),
            (compute_whole_work_id('action', 1, 'stage-' + partition, partition), 1))
        self.sent = []
        self.fail = None

    def binding_snapshot(self):
        from collections import namedtuple
        from demiflow.execution.contracts.dataflow import TransportEndpoint
        Snapshot = namedtuple('Snapshot', 'worker_identity installed_transport work work_started')
        physical, work = self.logical_worker_identity
        installed = getattr(self, '_transport_endpoint', TransportEndpoint(
            physical[0], None, physical[1], 'host', 'process', 'domain',
            ('local_channel', 'tcp'), ('records', 'record_frames')))
        return Snapshot(physical, installed, None if work is None else (*work, self.partition),
                        self._work_started if work is not None else False)

    def input_dispatch_ready(self, command):
        return True  # This transport fixture has no checkpoint capture.

    def send_business(self, command):
        if command['kind'] == self.fail:
            self.fail = None
            raise ConnectionError('unknown send outcome')
        self.sent.append(command)


@pytest.fixture
def original(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        spec = _channel('channel', 'p', 'c')
        physical = _physical(store, (), spec)
        exchange = DeliveryExchange(bounds=store._bounds, physical=physical, store=store)
        producer, consumer = Endpoint('p'), Endpoint('c')
        yield exchange, spec, store, producer, consumer


def payload_for(store, spec, name='one', sequence=0):
    from demiflow.execution.contracts.record_codec import encode_frame, RECORD_FRAMES_MEDIA_TYPE
    from test_runtime_v3_x import make_record
    row = make_record({'value': name}, sequence=sequence)
    raw = encode_frame(row, store._bounds)
    ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=RECORD_FRAMES_MEDIA_TYPE)
    key = identity(['module11-delivery', name])
    block = TransferBlock('demiflow.transfer_block.v1', key, 1, row.encoded_bytes, ref, None)
    return dict(delivery_id=key, producer_partition='p', target_partition='c', edge_id=spec.edge_id,
                route_epoch=spec.route_epoch, first_route_sequence=sequence, last_route_sequence=sequence,
                block=transfer_document(block, bounds=store._bounds))


def route(original, payload, *, parking=False, target=True):
    exchange, spec, store, producer, consumer = original
    return exchange.route(payload, spec, producer, {'c': consumer} if target else {},
                          parking=parking, bounds=store._bounds)


def ack(original, key):
    exchange, _, _, _, consumer = original
    work, epoch = consumer.logical_worker_identity[1]
    return exchange.acknowledge(key, consumer, work_id=work, assignment_epoch=epoch,
        producer_partition='p', consumed_rows=1, admitted=True, released=True)


def test_same_descriptor_retransmits_once_and_changed_content_or_work_is_fenced(original):
    exchange, spec, store, producer, consumer = original
    payload = payload_for(store, spec)
    route(original, payload)
    route(original, deepcopy(payload))
    assert len(consumer.sent) == 1 and len(exchange._inflight) == 1
    changed = deepcopy(payload)
    changed['block']['encoded_bytes'] += 1
    with pytest.raises(DataflowError, match='descriptor'):
        route(original, changed)
    assert ack(original, payload['delivery_id']) is None
    assert ack(original, payload['delivery_id']) is None
    route(original, deepcopy(payload))
    assert exchange.snapshot_acks() == (1, {spec.edge_id: 1})
    assert len(consumer.sent) == len(producer.sent) == 1
    producer.logical_worker_identity = (producer.logical_worker_identity[0], (identity('new-work'), 2))
    with pytest.raises(DataflowError, match='descriptor'):
        route(original, payload)


def test_failed_credit_notification_retries_without_recounting_consumption(original):
    exchange, spec, store, producer, _ = original
    payload = payload_for(store, spec)
    route(original, payload)
    producer.fail = 'ack'
    with pytest.raises(ConnectionError):
        ack(original, payload['delivery_id'])
    assert payload['delivery_id'] in exchange._inflight
    assert exchange.snapshot_acks()[0] == 1
    ack(original, payload['delivery_id'])
    assert payload['delivery_id'] not in exchange._inflight
    assert exchange.snapshot_acks()[0] == len(producer.sent) == 1


def test_park_retain_failure_has_no_half_registered_delivery(original, monkeypatch):
    exchange, spec, store, _, _ = original
    payload = payload_for(store, spec)
    real_retain = store.retain
    monkeypatch.setattr(store, 'retain', lambda *args, **kwargs: (_ for _ in ()).throw(OSError('retain failed')))
    with pytest.raises(OSError):
        route(original, payload, parking=True, target=False)
    assert not exchange._parked and not exchange._inflight and not exchange._target_last
    monkeypatch.setattr(store, 'retain', real_retain)
    route(original, payload, parking=True, target=False)
    assert exchange._inflight[payload['delivery_id']].producer_identity == original[3].logical_worker_identity
    route(original, payload, parking=True, target=False)
    assert len(exchange.parked_snapshot()) == 1


def test_park_proof_validates_every_item_before_changing_any_fact(original):
    exchange, spec, store, _, _ = original
    first, second = payload_for(store, spec), payload_for(store, spec, 'two', 1)
    for payload in (first, second):
        route(original, payload, parking=True, target=False)
    before = exchange.parked_snapshot()
    with pytest.raises(DataflowError, match='snapshot'):
        exchange.prove_parked(identity('cut'), 'p', {'durable_deliveries': {first['delivery_id']: first}})
    assert exchange.parked_snapshot() == before
    assert set(exchange._inflight) == set(before)
    with pytest.raises(DataflowError, match='another original channel'):
        exchange.prove_parked(identity('cut'), 'c', {'consumed_deliveries': {
            first['delivery_id']: spec.channel_id, second['delivery_id']: 'foreign'}})
    assert exchange.parked_snapshot() == before
    assert set(exchange._inflight) == set(before)


def test_credit_notification_keeps_cut_evidence_and_never_targets_a_rebound_work(original):
    exchange, spec, store, producer, consumer = original
    payload = payload_for(store, spec)
    route(original, payload, parking=True, target=False)
    list(exchange.redeliver_parked({'c': consumer}))
    ack(original, payload['delivery_id'])
    saved = exchange.parked_snapshot()
    assert saved[payload['delivery_id']]['consumed']
    assert payload['delivery_id'] in exchange._credited
    # Even after forgetting only the successful notification, a new epoch
    # cannot acquire the old lease just because it has the same partition.
    exchange._credited.clear()
    producer.logical_worker_identity = (producer.logical_worker_identity[0], (identity('next-work'), 2))
    before = list(producer.sent)
    exchange.return_parked_credit(producer, ('p',))
    assert producer.sent == before and exchange.parked_snapshot() == saved


def test_restore_validates_all_channel_facts_before_installing_parked_refs(original):
    exchange, spec, store, _, _ = original
    payload = payload_for(store, spec)
    route(original, payload, parking=True, target=False)
    exchange.prove_parked(identity('cut'), 'p', {'durable_deliveries': {payload['delivery_id']: payload}})
    target = DeliveryExchange(bounds=store._bounds, physical=exchange._physical, store=store)
    prior = dict(deliveries=exchange.parked_snapshot(), edge_eoi=[[spec.edge_id, 'wrong']], satisfied_inputs=[])
    with pytest.raises(DataflowError):
        target.restore_parked_channels(prior)
    assert not target._parked and not target.edge_eoi
    prior['edge_eoi'] = [[spec.edge_id, 'p']]
    target.restore_parked_channels(prior)
    assert target.parked_snapshot() == prior['deliveries'] and not target._inflight


def confirmed_image(original, cut_id, root):
    exchange = original[0]
    works, owners, contributions = {}, {}, []
    for endpoint in original[3:]:
        partition = endpoint.partition
        work_id, epoch = endpoint.logical_worker_identity[1]
        work = PartitionWork('demiflow.partition_work.v1', work_id, 'stage-' + partition, partition, (), ())
        works[work_id] = work
        allocation, boot = endpoint.logical_worker_identity[0]
        owners[work_id] = allocation, boot, epoch
        contributions.append(CutContribution(cut_id, compute_participant_id(work.stage_id, partition), boot,
            (), {}, {}, (), (), {}, False, schema='demiflow.dataflow_cut_contribution.v4', work_id=work_id,
            allocation_id=allocation, assignment_epoch=epoch))
    cut = CutRequest(cut_id, 1, exchange._physical.plan_revision, original[1].route_epoch,
        tuple(item.participant_id for item in contributions), False, schema='demiflow.dataflow_cut_request.v4',
        work_specs=works, work_assignments=owners, chunk_frontiers={}, handoff_completions={})
    return RecoveryImage(identity('confirmed'), cut, tuple(contributions), {}, (),
        schema=RECOVERY_IMAGE_SCHEMA, resume_work_ids=tuple(sorted(works)), material_roots=(root,))


def test_only_confirmed_image_retires_park_after_real_store_release(original, monkeypatch):
    exchange, spec, store, _, _ = original
    payload = payload_for(store, spec)
    key, cut = payload['delivery_id'], identity('cut')
    route(original, payload, parking=True)
    exchange.prove_parked(cut, 'p', {'durable_deliveries': {key: payload}})
    ack(original, key)
    exchange.prove_parked(cut, 'c', {'consumed_deliveries': {key: spec.channel_id}})
    root = transfer_from_document(payload['block']).artifact
    image = confirmed_image(original, cut, root)
    before = exchange.parked_snapshot()
    release = store.release
    monkeypatch.setattr(store, 'release', lambda *args, **kwargs: (_ for _ in ()).throw(OSError('release failed')))
    with pytest.raises(OSError):
        exchange.committed_parked(image)
    assert exchange.parked_snapshot() == before and key in exchange._credited
    monkeypatch.setattr(store, 'release', release)
    exchange.committed_parked(image)
    exchange.committed_parked(image)
    assert not exchange._parked and not exchange._credited


def test_unconfirmed_or_unrelated_image_cannot_drop_parked_owner(original):
    exchange, spec, store, _, _ = original
    payload = payload_for(store, spec)
    route(original, payload, parking=True)
    ack(original, payload['delivery_id'])
    root = transfer_from_document(payload['block']).artifact
    image = confirmed_image(original, identity('other-cut'), root)
    before = exchange.parked_snapshot()
    exchange.committed_parked(image)
    assert exchange.parked_snapshot() == before


def test_confirmed_producer_can_retire_in_later_consumer_cut_without_old_strong_root(original):
    exchange, spec, store, _, _ = original
    payload = payload_for(store, spec)
    key, first, second = payload['delivery_id'], identity('producer-cut'), identity('consumer-cut')
    root = transfer_from_document(payload['block']).artifact
    route(original, payload, parking=True)
    exchange.prove_parked(first, 'p', {'durable_deliveries': {key: payload}})
    exchange.committed_parked(confirmed_image(original, first, root))
    receipt = deepcopy(exchange._park_proofs[key]['producer'])
    assert receipt['cut_id'] == first and key in exchange._parked
    ack(original, key)
    exchange.prove_parked(second, 'c', {'consumed_deliveries': {key: spec.channel_id}})
    # The producer is active in a newer cut; its old contribution and the now
    # fully consumed body are deliberately absent from this image's roots.
    later = replace(confirmed_image(original, second, root), material_roots=())
    exchange.committed_parked(later)
    assert not exchange._parked and not exchange._park_proofs and not exchange._credited


@pytest.mark.parametrize('exit_before_redelivery', [True, False])
def test_original_physical_exit_skips_old_ack_but_keeps_confirmed_park_custody(
        original, monkeypatch, exit_before_redelivery):
    exchange, spec, store, producer, consumer = original
    payload = payload_for(store, spec)
    key, first, second = payload['delivery_id'], identity('producer-cut'), identity('consumer-cut')
    root = transfer_from_document(payload['block']).artifact
    route(original, payload, parking=True, target=False)
    exchange.prove_parked(first, 'p', {'durable_deliveries': {key: payload}})
    exchange.committed_parked(confirmed_image(original, first, root))
    original_owner = producer.logical_worker_identity
    receipt = deepcopy(exchange._park_proofs[key]['producer'])
    exited = [exit_before_redelivery]
    monkeypatch.setattr(producer, 'closed', lambda: exited[0], raising=False)
    producer.fail = 'ack'
    assert list(exchange.redeliver_parked({'c': consumer})) == [consumer]
    exited[0] = True
    ack(original, key)
    assert producer.sent == [] and key not in exchange._credited
    assert exchange._park_proofs[key] == dict(producer_owner=original_owner,
        consumer_owner=consumer.logical_worker_identity, producer=receipt, producer_exited=True)
    assert key in exchange.parked_snapshot()
    exchange.return_parked_credit(producer, ('p',))
    assert producer.sent == []
    # A later image without the consumer's exact frontier cannot release it.
    later = replace(confirmed_image(original, second, root), material_roots=())
    exchange.committed_parked(later)
    assert key in exchange.parked_snapshot()
    exchange.prove_parked(second, 'c', {'consumed_deliveries': {key: spec.channel_id}})
    release = store.release
    monkeypatch.setattr(store, 'release', lambda *a, **k: (_ for _ in ()).throw(OSError('release failed')))
    with pytest.raises(OSError, match='release failed'):
        exchange.committed_parked(later)
    assert key in exchange.parked_snapshot()
    monkeypatch.setattr(store, 'release', release)
    exchange.committed_parked(later)
    assert not exchange._parked and not exchange._park_proofs and not exchange._credited


def test_lost_socket_does_not_prove_park_producer_exit(original, monkeypatch):
    exchange, spec, store, producer, _ = original
    payload = payload_for(store, spec)
    route(original, payload, parking=True)
    monkeypatch.setattr(producer, 'closed', lambda: False, raising=False)
    producer.fail = 'ack'
    with pytest.raises(ConnectionError):
        ack(original, payload['delivery_id'])
    assert not exchange._park_proofs[payload['delivery_id']]['producer_exited']
    assert payload['delivery_id'] in exchange._inflight
    assert payload['delivery_id'] not in exchange._credited


def test_park_exit_cannot_be_proved_by_a_different_physical_birth(original, monkeypatch):
    exchange, spec, store, producer, consumer = original
    payload = payload_for(store, spec)
    route(original, payload, parking=True, target=False)
    producer.logical_worker_identity = (('replacement-allocation', 'replacement-boot'),
                                        producer.logical_worker_identity[1])
    monkeypatch.setattr(producer, 'closed', lambda: True, raising=False)
    with pytest.raises(DataflowError, match='original physical producer'):
        list(exchange.redeliver_parked({'c': consumer}))
    assert not exchange._park_proofs[payload['delivery_id']]['producer_exited']
    assert producer.sent == consumer.sent == []


def test_live_park_exit_fact_is_not_copied_into_cold_restore(original, monkeypatch):
    exchange, spec, store, producer, consumer = original
    payload = payload_for(store, spec)
    route(original, payload, parking=True, target=False)
    exchange.prove_parked(identity('producer-cut'), 'p',
                         {'durable_deliveries': {payload['delivery_id']: payload}})
    monkeypatch.setattr(producer, 'closed', lambda: True, raising=False)
    list(exchange.redeliver_parked({'c': consumer}))
    assert exchange._park_proofs[payload['delivery_id']]['producer_exited']
    target = DeliveryExchange(bounds=store._bounds, physical=exchange._physical, store=store)
    target.restore_parked_channels(dict(deliveries=exchange.parked_snapshot(), edge_eoi=[], satisfied_inputs=[]))
    assert not target._park_proofs and not target._credited
    assert not target._park_producer_exited(payload['delivery_id'], None)


def test_abandoned_candidate_does_not_pin_producer_proof_to_uncommitted_cut(original):
    exchange, spec, store, _, _ = original
    payload = payload_for(store, spec)
    key, old, actual = payload['delivery_id'], identity('abandoned'), identity('actual')
    route(original, payload, parking=True)
    exchange.prove_parked(old, 'p', {'durable_deliveries': {key: payload}})
    ack(original, key)
    # The exact original producer snapshot is still present even when the
    # consumer event preceded the producer's actual candidate proof.
    exchange.prove_parked(actual, 'p', {'durable_deliveries': {key: payload}})
    exchange.prove_parked(actual, 'c', {'consumed_deliveries': {key: spec.channel_id}})
    assert exchange.parked_snapshot()[key]['producer_cut'] == actual
    exchange.committed_parked(confirmed_image(original, actual, transfer_from_document(payload['block']).artifact))
    assert not exchange._parked


def test_confirmation_keeps_original_owner_and_is_atomic_at_metadata_limit(original):
    exchange, spec, store, _, _ = original
    payload = payload_for(store, spec)
    key, cut = payload['delivery_id'], identity('cut')
    route(original, payload, parking=True)
    exchange.prove_parked(cut, 'p', {'durable_deliveries': {key: payload}})
    image = confirmed_image(original, cut, transfer_from_document(payload['block']).artifact)
    owner = image.cut.work_specs[next(iter(image.cut.work_specs))].work_id
    changed = dict(image.cut.work_assignments)
    changed[owner] = ('other-allocation', 'other-boot', 2)
    foreign = replace(image, cut=replace(image.cut, work_assignments=changed), contributions=tuple(
        replace(item, allocation_id='other-allocation', boot_id='other-boot', assignment_epoch=2)
        if item.work_id == owner else item for item in image.contributions))
    before = deepcopy(exchange._park_proofs)
    with pytest.raises(DataflowError, match='original work or physical owner'):
        exchange.committed_parked(foreign)
    assert exchange._park_proofs == before
    bounds = exchange._bounds
    exchange._bounds = replace(bounds, max_state_bytes=exchange._control_metadata())
    with pytest.raises(DataflowError, match='state window'):
        exchange.committed_parked(image)
    assert exchange._park_proofs == before
    exchange._bounds = bounds
    exchange.committed_parked(image)
    assert exchange._park_proofs[key]['producer']['commit_id'] == image.commit_id


def test_volatile_confirmation_does_not_become_authority_on_cold_restore(original):
    exchange, spec, store, _, _ = original
    payload = payload_for(store, spec)
    key, cut = payload['delivery_id'], identity('cut')
    root = transfer_from_document(payload['block']).artifact
    route(original, payload, parking=True)
    exchange.prove_parked(cut, 'p', {'durable_deliveries': {key: payload}})
    exchange.committed_parked(confirmed_image(original, cut, root))
    saved = exchange.parked_snapshot()
    assert set(saved[key]) == {'payload', 'consumed', 'producer_cut', 'consumer_cut'}
    recovered = DeliveryExchange(bounds=store._bounds, physical=exchange._physical, store=store)
    recovered.restore_parked(saved)
    recovered.committed_parked(confirmed_image(original, identity('newer-cut'), root))
    assert not recovered._park_proofs and recovered.parked_snapshot() == saved


def cold_park(original, *, consumed=False):
    exchange, spec, store, _, _ = original
    payload = payload_for(store, spec)
    key, cut = payload['delivery_id'], identity('old-producer-cut')
    route(original, payload, parking=True, target=consumed)
    exchange.prove_parked(cut, 'p', {'durable_deliveries': {key: payload}})
    if consumed:
        ack(original, key)
        exchange.prove_parked(cut, 'c', {'consumed_deliveries': {key: spec.channel_id}})
    ref = transfer_from_document(payload['block']).artifact
    # The later old-attempt ACK may have superseded both original producers
    # and consumers. The exact 13 callback, not these current assignments,
    # authenticates its inherited custody and independent prior-entry exit.
    image = confirmed_image(original, identity('latest-old-cut'), ref)
    prior = dict(deliveries=exchange.parked_snapshot(), edge_eoi=[], satisfied_inputs=[])
    target = DeliveryExchange(bounds=store._bounds, physical=exchange._physical, store=store)
    calls = []
    def assertion(actual_image, actual_prior):
        assert actual_image is image and actual_prior is prior
        calls.append((actual_image, actual_prior))
    return target, prior, image, assertion, calls, payload, ref


def test_cold_custody_keeps_unconsumed_material_until_actual_new_consumer_proof(original, monkeypatch):
    target, prior, image, assertion, calls, payload, ref = cold_park(original)
    _, spec, store, producer, consumer = original
    key = payload['delivery_id']
    target.restore_parked_channels(prior, image=image, assert_recovered_custody=assertion)
    assert len(calls) == 1 and not target._credited and not target._inflight
    proof = target._park_proofs[key]
    assert proof['producer'] is None and proof['producer_owner'] is None
    assert proof['cold_custody']['ref'] == payload['block']['artifact']
    assert 'producer_exited' not in proof
    # An actually restored producer retires its saved debt independently.
    # An empty new producer frontier cannot relabel the inherited park cut.
    target.prove_parked(identity('new-producer-cut'), 'p', {'durable_deliveries': {}})
    assert target.parked_snapshot()[key]['producer_cut'] == prior['deliveries'][key]['producer_cut']
    consumer.logical_worker_identity = (('new-consumer-allocation', 'new-consumer-boot'),
                                       (consumer.logical_worker_identity[1][0], 2))
    assert list(target.redeliver_parked({'p': producer, 'c': consumer})) == [consumer]
    current = (target, spec, store, producer, consumer)
    ack(current, key)
    target.return_parked_credit(producer, ('p',))
    assert not producer.sent and not target._credited
    second = identity('new-consumer-cut')
    later = replace(confirmed_image(current, second, ref), material_roots=())
    target.committed_parked(later)
    assert key in target.parked_snapshot()  # Business ACK is not a reliable cut.
    target.prove_parked(second, 'c', {'consumed_deliveries': {key: spec.channel_id}})
    release = store.release
    monkeypatch.setattr(store, 'release', lambda *a, **k: (_ for _ in ()).throw(OSError('release failed')))
    with pytest.raises(OSError, match='release failed'):
        target.committed_parked(later)
    assert key in target._parked and target._park_proofs[key]['producer'] is None
    monkeypatch.setattr(store, 'release', release)
    target.committed_parked(later)
    assert not target._parked and not target._park_proofs and not target._credited


def test_cold_already_consumed_hold_releases_idempotently_without_reinventing_old_receipts(original, monkeypatch):
    target, prior, image, assertion, _, payload, ref = cold_park(original, consumed=True)
    store, key = original[2], payload['delivery_id']
    release = store.release
    monkeypatch.setattr(store, 'release', lambda *a, **k: (_ for _ in ()).throw(OSError('release failed')))
    with pytest.raises(OSError, match='release failed'):
        target.restore_parked_channels(prior, image=image, assert_recovered_custody=assertion)
    assert key in target._parked and target._park_proofs[key]['producer'] is None and not target._credited
    monkeypatch.setattr(store, 'release', release)
    target.committed_parked(image)
    assert not target._parked and not target._park_proofs
    # The original release can have succeeded before the process saw its reply.
    # Simulate later collection of this no-longer-required temporary test body.
    store._object_path(ref).unlink()
    fresh = DeliveryExchange(bounds=store._bounds, physical=target._physical, store=store)
    fresh.restore_parked_channels(prior, image=image, assert_recovered_custody=assertion)
    assert not fresh._parked and not fresh._credited


@pytest.mark.parametrize('failure', ['missing-callback', 'missing-image', 'gate', 'false-result', 'metadata'])
def test_cold_provenance_or_admission_failure_installs_no_material_authority(original, failure):
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    target, prior, image, assertion, _, _, _ = cold_park(original)
    if failure == 'missing-callback':
        assertion = None
    elif failure == 'missing-image':
        image = None
    elif failure == 'gate':
        def assertion(*args):
            raise DataflowError('FENCED', 'original entry cleanup unconfirmed')
    elif failure == 'false-result':
        assertion = lambda *args: False
    else:
        target._bounds = replace(target._bounds, max_state_bytes=target._control_metadata())
    with pytest.raises(RecoveryContractError if failure == 'metadata' else DataflowError):
        target.restore_parked_channels(prior, image=image, assert_recovered_custody=assertion)
    assert not target._parked and not target._park_proofs and not target._credited and not target.edge_eoi


def test_cold_proof_cannot_authorize_missing_unconsumed_or_replaced_material(original):
    target, prior, image, assertion, _, payload, ref = cold_park(original)
    target.restore_parked_channels(prior, image=image, assert_recovered_custody=assertion)
    changed = payload_for(original[2], original[1], 'replacement')
    target._parked[payload['delivery_id']]['payload']['block']['artifact'] = changed['block']['artifact']
    with pytest.raises(DataflowError, match='original confirmed custody'):
        target.committed_parked(image)
    fresh = DeliveryExchange(bounds=original[2]._bounds, physical=target._physical, store=original[2])
    original[2]._object_path(ref).unlink()
    with pytest.raises(DataflowError, match='material is absent'):
        fresh.restore_parked_channels(prior, image=image, assert_recovered_custody=assertion)
    assert not fresh._parked and not fresh._park_proofs


def test_publication_counter_cannot_create_negative_consumption(original):
    exchange = original[0]
    for value in (-1, True, 1):
        with pytest.raises(DataflowError):
            exchange.published(value, captured_summaries=())
    assert exchange.snapshot_acks() == (0, {})


def test_publication_retires_only_frozen_original_summaries_and_preserves_park(original):
    from demiflow.execution.contracts.control_memory import owned_control_memory
    exchange, spec, store, _, _ = original
    first = payload_for(store, spec)
    route(original, first, parking=True)
    ack(original, first['delivery_id'])
    admitted = []
    def reserve(value, *, copies):
        admitted.append(copies * owned_control_memory(value, maximum=store._bounds.max_state_bytes))
        with pytest.raises(TypeError):
            value['not-mutable'] = None
    sampled, _ = exchange.snapshot_acks()
    captured = exchange.snapshot_ack_summaries(reserve_retained=reserve)
    assert len(admitted) == 1 and admitted[0] >= owned_control_memory(captured, maximum=store._bounds.max_state_bytes)
    second = payload_for(store, spec, 'late-ack', 1)
    route(original, second)
    ack(original, second['delivery_id'])
    before = exchange.parked_snapshot()
    exchange.published(sampled, captured_summaries=captured)
    assert first['delivery_id'] not in exchange._released_peers
    assert second['delivery_id'] in exchange._released_peers
    assert exchange.snapshot_acks()[0] == 1
    assert exchange.parked_snapshot() == before and first['delivery_id'] in exchange._credited


def test_publication_keeps_changed_original_summary_and_rejects_partial_projection(original):
    exchange, spec, store, producer, _ = original
    first, second = payload_for(store, spec), payload_for(store, spec, 'two', 1)
    for payload in (first, second):
        route(original, payload)
        ack(original, payload['delivery_id'])
    captured = exchange.snapshot_ack_summaries(reserve_retained=lambda *a, **k: None)
    before = dict(exchange._released_peers)
    with pytest.raises(DataflowError):
        exchange.published(2, captured_summaries=(captured[0], ('malformed', captured[1][1])))
    assert exchange._released_peers == before and exchange.snapshot_acks()[0] == 2
    key = captured[0][0]
    summary = exchange._released_peers[key]
    changed_owner = (producer.logical_worker_identity[0], (identity('later-work'), 2))
    exchange._released_peers[key] = (changed_owner, *summary[1:])
    exchange.published(2, captured_summaries=captured)
    assert set(exchange._released_peers) == {key} and exchange.snapshot_acks()[0] == 0


def test_summary_freeze_refused_admission_does_not_create_or_delete_facts(original):
    exchange, spec, store, _, _ = original
    payload = payload_for(store, spec)
    route(original, payload)
    ack(original, payload['delivery_id'])
    before = dict(exchange._released_peers)
    def reject(*args, **kwargs):
        raise DataflowError('BUDGET_EXCEEDED', 'original control owner refused')
    with pytest.raises(DataflowError, match='original control owner refused'):
        exchange.snapshot_ack_summaries(reserve_retained=reject)
    assert exchange._released_peers == before and exchange.snapshot_acks()[0] == 1


def test_zero_row_original_ack_summary_is_retired_by_its_exact_confirmed_projection(original):
    from demiflow.execution.contracts.record_codec import RECORD_FRAMES_MEDIA_TYPE
    exchange, spec, store, producer, consumer = original
    ref = store.put(iter((b'',)), max_bytes=1, media_type=RECORD_FRAMES_MEDIA_TYPE)
    key = identity('empty-delivery')
    block = TransferBlock('demiflow.transfer_block.v1', key, 0, 0, ref, None)
    payload = dict(delivery_id=key, producer_partition='p', target_partition='c', edge_id=spec.edge_id,
        route_epoch=spec.route_epoch, first_route_sequence=None, last_route_sequence=None,
        block=transfer_document(block, bounds=store._bounds))
    route(original, payload)
    work, epoch = consumer.logical_worker_identity[1]
    exchange.acknowledge(key, consumer, work_id=work, assignment_epoch=epoch,
        producer_partition='p', consumed_rows=0, admitted=True, released=True)
    assert key in exchange._released_peers and len(producer.sent) == 1
    captured = exchange.snapshot_ack_summaries(reserve_retained=lambda *a, **k: None)
    exchange.published(0, captured_summaries=captured)
    assert not exchange._released_peers and exchange.snapshot_acks()[0] == 0


def test_peer_credit_reader_release_and_actual_producer_release_remain_distinct(original):
    import gc
    from demiflow.execution.exchange.dataflow_transport import PeerBuffers, read_peer
    from test_d11_transports import endpoint, record

    old, spec, store, producer, consumer = original
    spec = replace(spec, mode='memory_incremental', storage_bytes=0)
    physical = replace(old._physical, exchanges=(spec,))
    exchange = DeliveryExchange(bounds=store._bounds, physical=physical, store=store)
    a = PeerBuffers(bounds=store._bounds, endpoint=endpoint('identity-a'), serve=False)
    b = PeerBuffers(bounds=store._bounds, endpoint=endpoint('identity-b'), serve=False)
    a.bind_peer(b.endpoint, shared_allowed=True)
    b.bind_peer(a.endpoint, shared_allowed=True)
    producer._transport_endpoint = a.endpoint
    producer.logical_worker_identity = ((a.endpoint.allocation_id, a.endpoint.boot_id), producer.logical_worker_identity[1])
    value = record({'value': 1})
    locator = a.put((value,), format='records', row_count=1, encoded_bytes=value.encoded_bytes,
                    carriers=('local_channel',), deadline_ms=500)
    key = identity('real-peer-delivery')
    block = TransferBlock('demiflow.transfer_block.v1', key, 1, value.encoded_bytes, None, locator)
    payload = dict(delivery_id=key, producer_partition='p', target_partition='c', edge_id=spec.edge_id,
                   route_epoch=spec.route_epoch, first_route_sequence=0, last_route_sequence=0,
                   block=transfer_document(block, bounds=store._bounds))
    case = exchange, spec, store, producer, consumer
    try:
        route(case, payload)
        work, epoch = consumer.logical_worker_identity[1]
        exchange.acknowledge(key, consumer, work_id=work, assignment_epoch=epoch, producer_partition='p',
                             consumed_rows=0, admitted=True, released=False)
        assert producer.sent[-1]['phase'] == 'input_admitted'
        assert not exchange.can_cut() and a.retained_bytes > 0
        borrowed = read_peer(locator, bounds=store._bounds, receiver=b.endpoint, transport=b,
                             deadline_ms=500, on_released=lambda: ack(case, key))
        borrowed.close()
        gc.collect()
        assert b.drain_releases() == 1 and producer.sent[-1]['phase'] == 'release_body'
        assert not exchange.can_cut() and a.retained_bytes > 0
        a.release(locator['key'])
        old_work, old_epoch = producer.logical_worker_identity[1]
        producer.logical_worker_identity = (producer.logical_worker_identity[0], (identity('new-work'), 2))
        with pytest.raises(DataflowError):
            exchange.confirm_release(key, producer, work_id=identity('new-work'), assignment_epoch=2,
                                      producer_partition='p')
        exchange.confirm_release(key, producer, work_id=old_work, assignment_epoch=old_epoch,
                                  producer_partition='p')
        assert exchange.can_cut() and exchange.snapshot_acks()[0] == 1
    finally:
        a.close(cancelled=True)
        b.close(cancelled=True)


def test_deferred_eoi_keeps_the_original_receiver_work_snapshot(original):
    exchange, spec, store, _, consumer = original
    payload = payload_for(store, spec)
    route(original, payload)
    eoi = dict(scope='edge', edge_id=spec.edge_id, producer_partition='p', target_partition='c',
               route_epoch=spec.route_epoch, last_route_sequence=0)
    assert tuple(exchange.relay_edge_eoi(eoi, spec, {'c': consumer}, parking=False)) == ()
    original_work, epoch = consumer.logical_worker_identity[1]
    consumer.logical_worker_identity = (consumer.logical_worker_identity[0], (identity('new-consumer-work'), 2))
    exchange.acknowledge(payload['delivery_id'], consumer, work_id=original_work, assignment_epoch=epoch,
        producer_partition='p', consumed_rows=1, admitted=True, released=True)
    assert consumer.sent[-1]['kind'] == 'edge_eoi'
    assert (consumer.sent[-1]['work_id'], consumer.sent[-1]['assignment_epoch']) == (original_work, epoch)


def test_frontier_uses_frozen_whole_work_and_rejects_wrong_direction_before_mutation(original):
    exchange, spec, store, producer, consumer = original
    exchange._admission_plan = exchange._physical.plan_id, 'action'
    payload = payload_for(store, spec)
    route(original, payload, parking=True, target=False)
    cut = identity('candidate-cut')
    before = exchange.parked_snapshot()
    state = {'durable_deliveries': {payload['delivery_id']: payload}, 'closed_inputs': [spec.edge_id]}
    work, epoch = producer.logical_worker_identity[1]
    with pytest.raises(DataflowError, match='direction'):
        exchange.prove_frontier(cut, 'p', state, work_id=work, assignment_epoch=epoch)
    assert exchange.parked_snapshot() == before
    state['closed_inputs'] = []
    with pytest.raises(DataflowError, match='another action'):
        exchange.prove_frontier(cut, 'p', state, work_id=identity('foreign-work'), assignment_epoch=epoch)
    assert exchange.parked_snapshot() == before
    exchange.prove_frontier(cut, 'p', state, work_id=work, assignment_epoch=epoch)
    assert exchange.parked_snapshot()[payload['delivery_id']]['producer_cut'] == cut
    assert len(exchange._parked) == 1  # A tentative frontier is never a publication ACK.
    work, epoch = consumer.logical_worker_identity[1]
    exchange.prove_frontier(cut, 'c', {'finished_ports': [spec.edge_id]},
                            work_id=work, assignment_epoch=epoch)
    assert (spec.edge_id, 'c') in exchange._finished_input_ports


def test_control_facts_share_one_metadata_limit_and_never_install_a_partial_proof(original):
    exchange, spec, store, _, consumer = original
    payload = payload_for(store, spec)
    route(original, payload, parking=True, target=False)
    before = exchange.parked_snapshot()
    exchange._bounds = replace(exchange._bounds, max_state_bytes=exchange._control_metadata())
    with pytest.raises(DataflowError, match='state window'):
        exchange.record_input_satisfied(spec.edge_id, 'c')
    assert not exchange._satisfied_consumers
    with pytest.raises(DataflowError, match='consumer'):
        exchange.record_input_satisfied(spec.edge_id, 'foreign')
    work, epoch = consumer.logical_worker_identity[1]
    with pytest.raises(DataflowError, match='state window'):
        exchange.prove_frontier(identity('candidate'), 'c',
            {'consumed_deliveries': {payload['delivery_id']: spec.channel_id}, 'finished_ports': [spec.edge_id]},
            work_id=work, assignment_epoch=epoch)
    assert exchange.parked_snapshot() == before
    assert not exchange._finished_input_ports and payload['delivery_id'] in exchange._inflight


def test_capture_projects_saved_facts_without_promoting_later_live_ack_or_eoi(original, monkeypatch):
    from demiflow.execution.checkpoint import residency
    exchange, spec, store, producer, consumer = original
    payload = payload_for(store, spec)
    route(original, payload, parking=True)
    ack(original, payload['delivery_id'])
    eoi = dict(scope='edge', edge_id=spec.edge_id, producer_partition='p', target_partition='c',
        route_epoch=spec.route_epoch, last_route_sequence=0)
    tuple(exchange.relay_edge_eoi(eoi, spec, {'c': consumer}, parking=True))
    cut = identity('captured-before-live-ack')
    producer_state = dict(durable_deliveries={payload['delivery_id']: payload})
    consumer_state = dict(consumed_deliveries={})
    for endpoint, partition, state in ((producer, 'p', producer_state), (consumer, 'c', consumer_state)):
        work, epoch = endpoint.logical_worker_identity[1]
        exchange.prove_frontier(cut, partition, state, work_id=work, assignment_epoch=epoch)
    assert exchange._parked[payload['delivery_id']]['consumed']
    assert (spec.edge_id, 'p') in exchange.edge_eoi
    members = tuple(SimpleNamespace(participant_id=compute_participant_id('stage-'+part, part),
                                   cut_id=cut) for part in ('p', 'c'))
    states = {'p': producer_state, 'c': consumer_state}
    monkeypatch.setattr(residency, 'frontier', lambda contribution, partition, *a, **kw: states[partition])
    live = dict(deliveries=exchange.parked_snapshot(), edge_eoi=exchange.edge_eoi,
                satisfied_inputs=exchange.satisfied_inputs)
    captured = residency.captured_residency_inputs(live, members,
        physical=exchange._physical, store=store, prior=None)
    entry = captured['deliveries'][payload['delivery_id']]
    assert entry['producer_cut'] == cut and not entry['consumed'] and entry['consumer_cut'] is None
    assert not captured['edge_eoi']
    assert exchange._parked[payload['delivery_id']]['consumed']  # Live state continues unchanged.
    states['c']['consumed_deliveries'] = {payload['delivery_id']: spec.channel_id}
    states['p']['emitted_eoi'] = [spec.edge_id]
    next_cut = residency.captured_residency_inputs(live, members,
        physical=exchange._physical, store=store, prior=None)
    assert next_cut['deliveries'][payload['delivery_id']]['consumer_cut'] == cut
    assert next_cut['edge_eoi'] == {(spec.edge_id, 'p')}
    states['p']['durable_deliveries'][payload['delivery_id']] = dict(payload, route_epoch=999)
    with pytest.raises(DataflowError, match='producer material'):
        residency.captured_residency_inputs(live, members, physical=exchange._physical, store=store, prior=None)
