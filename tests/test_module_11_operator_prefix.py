"""Cold recovery may revisit a verified prefix during another whole input registration."""
from copy import deepcopy
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow import FiniteScope, ProducerCompletion, TransferBlock
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.operator_routes import confirmed_output_prefix
from demiflow.execution.contracts.operator_runtime import SCHEMA
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.contracts.transport import transfer_document
from demiflow.execution.exchange.dataflow_transport import PeerBuffers
from demiflow.execution.exchange.deliveries import DeliveryExchange
from test_d11_transports import record
from test_finite_boundary_proof import manifest
from test_module_11_delivery_identity import Endpoint
from test_runtime_v3_artifact_accounting import store_fixture
from test_whole_channel_completion import _channel, _physical


@pytest.fixture
def registered(tmp_path, request):
    with store_fixture(tmp_path) as (_, store, _):
        mode = getattr(request, 'param', 'memory_incremental')
        spec = _channel('stream', 'p', 'c', mode=mode)
        if mode == 'memory_incremental':
            spec = replace(spec, routing='rebalance', storage_bytes=0)
        finite = _channel('finite', 'q', 'other', mode='finite_sealed')
        scope = FiniteScope(finite.scope_id, finite.route_epoch, ('q',), 'input_eoi')
        physical = _physical(store, (scope,), spec, finite)
        exchange = DeliveryExchange(bounds=store._bounds, physical=physical, store=store)
        stream = dict(producer_unit_id=identity('owner'), edge_id=spec.edge_id, output_port='main',
                      target_partition='c', route_epoch=spec.route_epoch)
        fact = dict(stream=stream, producer_partition='p', through=8, finished=False, emitted_eoi=False)
        exchange.restore_operator_prefix(fact)
        member = ProducerCompletion('q', finite.route_epoch, 'succeeded', 0, manifest(store, store._bounds, ['other']))
        seal = exchange.record_finite_completion(finite, member, store=store)
        receiver = Endpoint('other')
        key, = exchange.deliver_finite(finite, seal, {'other': receiver}, dispatch=False)
        yield exchange, spec, fact, key, receiver


def test_refresh_of_installed_tail_does_not_touch_delivery_or_reserve_again(registered, monkeypatch):
    exchange, spec, fact, key, receiver = registered
    entry = exchange._inflight[key]
    monkeypatch.setattr(exchange, '_check_control_growth', lambda *_: pytest.fail('unexpected reservation'))
    exchange.restore_operator_prefix(deepcopy(fact))
    assert exchange._target_last == {(spec.edge_id, 'p', 'c'): 7}
    assert not exchange._target_eoi and not exchange.edge_eoi
    assert exchange._inflight == {key: entry} and entry.queue_state == 'registered' and not receiver.sent
    assert exchange.snapshot_acks() == (0, {})


@pytest.mark.parametrize('fault', [
    'rewind', 'advance', 'zero', 'uninstalled', 'producer', 'target', 'epoch', 'finished', 'emitted',
    'eoi', 'closed', 'stopped', 'unknown', 'wrong_mode', 'forged_owner', 'pending_release',
])
def test_refresh_does_not_authorize_a_change_or_ignore_an_unknown_registration(registered, fault):
    exchange, spec, fact, key, _ = registered
    if fault in ('rewind', 'advance', 'zero'):
        fact['through'] = {'rewind': 7, 'advance': 9, 'zero': 0}[fault]
    elif fault == 'uninstalled':
        exchange._target_last.clear()
    elif fault == 'producer':
        fact['producer_partition'] = 'q'
    elif fault == 'target':
        fact['stream']['target_partition'] = 'other'
    elif fault == 'epoch':
        fact['stream']['route_epoch'] += 1
    elif fault in ('finished', 'emitted'):
        fact['finished' if fault == 'finished' else 'emitted_eoi'] = True
    elif fault == 'eoi':
        exchange.restore_target_eoi((dict(scope='edge', edge_id=spec.edge_id, producer_partition='p',
            target_partition='c', route_epoch=spec.route_epoch, last_route_sequence=7),))
    elif fault in ('closed', 'stopped'):
        exchange.record_input_satisfied(spec.edge_id, 'c')
        if fault == 'stopped':
            assert exchange.record_output_stopped(spec, 'p')
    elif fault in ('unknown', 'wrong_mode'):
        entry = exchange._inflight[key]
        entry.offer['edge_id'] = spec.edge_id if fault == 'wrong_mode' else identity('foreign')
        entry.registration = identity(dict(payload=entry.offer, producer=None, receiver=entry.receiver_identity))
    elif fault == 'forged_owner':
        exchange._inflight[key].receiver_identity = Endpoint('rebound').logical_worker_identity
    elif fault == 'pending_release':
        exchange._inflight[key].pending_release = True
    before = deepcopy((exchange._target_last, exchange._target_eoi, exchange.edge_eoi))
    with pytest.raises(DataflowError, match='FENCED'):
        exchange.restore_operator_prefix(fact)
    assert before == (exchange._target_last, exchange._target_eoi, exchange.edge_eoi)
    assert key in exchange._inflight


@pytest.mark.parametrize('registered', ['durable_incremental'], indirect=True)
def test_durable_refresh_does_not_bypass_active_ownership(registered):
    exchange, _, fact, _, _ = registered
    with pytest.raises(DataflowError, match='FENCED'):
        exchange.restore_operator_prefix(fact)


def test_matching_live_tail_with_unreleased_peer_remains_fenced(registered):
    exchange, spec, fact, _, _ = registered
    producer, target = Endpoint('p'), Endpoint('c')
    peer = PeerBuffers(bounds=exchange._bounds, endpoint=producer.binding_snapshot().installed_transport, serve=False)
    try:
        row = record({'value': 9})
        locator = peer.put((row,), format='records', row_count=1, encoded_bytes=row.encoded_bytes,
                           carriers=('local_channel',), deadline_ms=500)
        key = identity('inflight')
        block = TransferBlock('demiflow.transfer_block.v1', key, 1, row.encoded_bytes, None, locator)
        payload = dict(delivery_id=key, edge_id=spec.edge_id, producer_partition='p', target_partition='c',
                       route_epoch=spec.route_epoch, first_route_sequence=8, last_route_sequence=8,
                       block=transfer_document(block, bounds=exchange._bounds))
        exchange.route(payload, spec, producer, {'c': target}, parking=False, bounds=exchange._bounds)
        with pytest.raises(DataflowError, match='FENCED'):
            exchange.restore_operator_prefix(dict(fact, through=9))
        assert key in exchange._inflight and peer.retained_bytes > 0
    finally:
        peer.close(cancelled=True)


def test_recovery_owner_rejects_a_forged_unit_before_projecting_the_prefix():
    from test_operator_checkpoint_contract import manifest as operator_manifest
    from test_runtime_v3_x import make_bounds
    from demiflow.execution.contracts.operator_checkpoint import decode_operator_manifest

    bounds = make_bounds()
    head = decode_operator_manifest(operator_manifest(), bounds=bounds)
    runtime = dict(schema=SCHEMA, output_positions={'main': 80}, metrics=dict(rows_input=80, rows_output=80),
        finished=False, closed_inputs=[], closed_outputs=[], emitted_eoi=[], finished_ports=[], input_eoi=[], input_drained=[])
    stream = head['outputs'][0]['stream']
    assert confirmed_output_prefix(head, runtime, stream, bounds=bounds) == (80, False)
    with pytest.raises(DataflowError, match='original producer'):
        confirmed_output_prefix(head, runtime, dict(stream, producer_unit_id=identity('foreign')), bounds=bounds)
