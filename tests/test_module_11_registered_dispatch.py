"""Real ledger registration, paused delivery, retry and exact gap projection."""
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.exchange.gap_capture import select_gap_coverage
from test_module_11_delivery_identity import original, payload_for, ack
from test_module_11_whole_inputs import work_for


def coverage(value):
    return dict(kind='edge', through_route=0, blocks=[dict(delivery_id=value['delivery_id'],
        block_id=value['block']['block_id'], row_count=value['block']['row_count'],
        first_route_sequence=value['first_route_sequence'], last_route_sequence=value['last_route_sequence'],
        rows=[[0, value['block']['row_count']]])])


def test_registered_dispatch_retries_same_offer_and_never_duplicates_accepted_input(original):
    exchange, spec, store, producer, consumer = original
    payload = payload_for(store, spec)
    exchange.route(payload, spec, producer, {'c': consumer}, parking=False, bounds=store._bounds, dispatch=False)
    assert not consumer.sent
    work = work_for()
    commands = exchange.dispatch_registered(payload['delivery_id'], receiver=consumer, work=work, assignment_epoch=1)
    assert commands == exchange.dispatch_registered(payload['delivery_id'], receiver=consumer, work=work, assignment_epoch=1)
    assert len(exchange._inflight) == 1 and not consumer.sent
    target, command = commands[0]
    assert target is consumer and command['delivery_id'] == payload['delivery_id']
    with pytest.raises(DataflowError):
        exchange.dispatch_registered(payload['delivery_id'], receiver=consumer, work=work, assignment_epoch=2)
    target.send_business(command)
    ack(original, payload['delivery_id'])
    assert exchange.dispatch_registered(payload['delivery_id'], receiver=consumer, work=work, assignment_epoch=1) == ()


def test_two_gap_segments_reveal_only_original_held_registered_ranges(original):
    exchange, spec, store, producer, consumer = original
    first, second = payload_for(store, spec), payload_for(store, spec, 'two', 1)
    stream = dict(kind='edge', **{k: first[k] for k in
        ('edge_id', 'producer_partition', 'target_partition', 'route_epoch')})
    required = dict(kind='edge', through_route=0, blocks=coverage(first)['blocks'] + coverage(second)['blocks'])
    def query(**changes):
        return exchange.gap_coverage(capture_id=identity('original-capture'), stream=stream,
                                    required=required, bounds=store._bounds, **changes)
    facts = query()
    assert thaw_json(facts['uncovered']) == required and not facts['deliveries']
    exchange.route(first, spec, producer, {'c': consumer}, parking=False, bounds=store._bounds, dispatch=False)
    first_projection = query()
    assert thaw_json(first_projection['available']) == coverage(first)
    assert thaw_json(first_projection['registered']) == coverage(first)
    assert thaw_json(first_projection['uncovered']) == coverage(second)
    exchange.route(second, spec, producer, {'c': consumer}, parking=False, bounds=store._bounds, dispatch=False)
    complete = query()
    assert not complete['uncovered']['blocks'] and len(complete['deliveries']) == 2
    assert thaw_json(first_projection['uncovered']) == coverage(second)  # Frozen earlier view.
    empty = dict(kind='edge', through_route=0, blocks=[])
    selected = select_gap_coverage(complete['available'], required=required,
        processed=coverage(first), pending=empty, bounds=store._bounds)
    assert thaw_json(selected) == coverage(second)
    assert not consumer.sent and exchange.snapshot_acks()[0] == 0
    with pytest.raises(DataflowError):
        exchange.gap_coverage(capture_id=identity('original-capture'), stream=dict(stream, route_epoch=99),
            required=required, bounds=store._bounds)
    with pytest.raises(DataflowError):
        exchange.gap_coverage(capture_id=identity('original-capture'), stream=stream, required=required,
            bounds=replace(store._bounds, max_resident_bytes=1))


def test_finite_register_only_then_dispatch_once_and_ack_original_identity(tmp_path):
    from dataclasses import asdict
    from types import SimpleNamespace
    from test_runtime_v3_artifact_accounting import store_fixture
    from test_finite_boundary_proof import finite_fixture
    from test_module_11_delivery_identity import Endpoint
    from demiflow.execution.exchange.deliveries import DeliveryExchange
    from demiflow.execution.exchange import dataflow_channels as channels
    from demiflow.execution.contracts.dataflow import ProducerCompletion
    with store_fixture(tmp_path) as (_,store,_):
        items, producer=finite_fixture(store)
        bounds, _, _, physical, _, works, _=items
        spec=physical.exchanges[0]
        seal=channels.seal_scope(spec.scope_id,(ProducerCompletion('p',1,'succeeded',3,producer.buffers[0]),),store=store)
        physical=replace(physical,policy=replace(physical.policy,store_id=store.store_id))
        exchange=DeliveryExchange(bounds=bounds,physical=physical,store=store)
        receiver=Endpoint('c');receiver._work_started=False
        keys=tuple(exchange.deliver_finite(spec,seal,{'c':receiver},dispatch=False))
        assert len(keys)==1 and not receiver.sent
        assert tuple(exchange.deliver_finite(spec,seal,{'c':receiver},dispatch=False))==keys
        with pytest.raises(DataflowError):
            exchange.dispatch_registered(keys[0],receiver=receiver,work=works['c'],assignment_epoch=1)
        receiver._work_started=True
        commands=exchange.dispatch_registered(keys[0],receiver=receiver,work=works['c'],assignment_epoch=1)
        assert commands==exchange.dispatch_registered(keys[0],receiver=receiver,work=works['c'],assignment_epoch=1)
        assert commands[0][1]['seal_ref']==asdict(seal) and commands[0][1]['kind']=='finite_input'
        exchange.acknowledge(keys[0],receiver,work_id=works['c'].work_id,assignment_epoch=1)
        assert not exchange.dispatch_registered(keys[0],receiver=receiver,work=works['c'],assignment_epoch=1)
        assert not receiver.sent


def test_ack_keeps_selected_offer_registered_until_actual_capture_install(original):
    from types import MethodType, SimpleNamespace as NS
    from demiflow.execution.hosts.endpoints import _EndpointBase
    exchange, spec, store, producer, consumer = original
    first, second = payload_for(store, spec), payload_for(store, spec, 'selected', 1)
    work = work_for()
    key = identity('pending-material')
    consumer._work_binding = (work.work_id, 1)
    consumer._checkpoint_captures = {key: NS(role='material_only', work_id=work.work_id,
        assignment_epoch=1, gap_binding=dict(
            **{name: second[name] for name in ('edge_id','producer_partition','target_partition','route_epoch')},
            start_range=coverage(second)))}
    consumer._capture_confirmations = {key: dict(installed=False)}
    consumer.input_dispatch_ready = MethodType(_EndpointBase.input_dispatch_ready, consumer)
    exchange.route(first, spec, producer, {'c': consumer}, parking=False, bounds=store._bounds)
    exchange.route(second, spec, producer, {'c': consumer}, parking=False, bounds=store._bounds)
    assert len(consumer.sent) == 1
    # Queue admission of the preceding input must not turn an unrelated
    # capture wait into an unknown send or consume this selected offer.
    queued = dict(schema='demiflow.receiver_admission.v1', phase='queue_accepted', delivery_id=first['delivery_id'], producer_partition='p', revision=1)
    assert exchange.receive_admission(queued, consumer, work_id=work.work_id, assignment_epoch=1) == ()
    entry = exchange._inflight[second['delivery_id']]
    assert entry.queue_state == 'registered' and not entry.admitted
    assert exchange.dispatch_registered(second['delivery_id'], receiver=consumer,
        work=work, assignment_epoch=1) == ()
    assert not exchange.prepare_local_delivery(second['delivery_id'])
    consumer._capture_confirmations[key]['installed'] = True
    pairs = exchange.dispatch_registered(second['delivery_id'], receiver=consumer, work=work, assignment_epoch=1)
    assert len(pairs) == 1 and pairs[0][1]['delivery_id'] == second['delivery_id']
    target, command = pairs[0]
    target.send_business(command)
    queued.update(delivery_id=second['delivery_id'])
    assert exchange.receive_admission(queued, consumer, work_id=work.work_id, assignment_epoch=1) == ()
    assert not exchange.dispatch_registered(second['delivery_id'], receiver=consumer, work=work, assignment_epoch=1)
    assert len(consumer.sent) == 2 and exchange.snapshot_acks()[0] == 0
