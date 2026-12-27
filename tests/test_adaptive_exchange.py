"""A live choice may affect one new row, never an already issued stream."""
from contextlib import nullcontext
from dataclasses import replace
import json
from threading import Event
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow import Distribution, ExchangeSpec
from demiflow.execution.contracts.dataflow_codec import decode_wire, encode_wire, validate_dataflow_record
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.operator_routes import validate_operator_output_counts
from demiflow.execution.exchange import dataflow_channels as channels
from demiflow.execution.exchange.dataflow_bridge import to_channel_plan_v1
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner, _OperatorGraphContinuation
from demiflow.execution.worker.delivery_blocks import DeliveryBlocks
from demiflow.execution.worker.operator_output import OperatorOutputBuffer
from test_runtime_v3_d import make_record
from test_runtime_v3_x import make_bounds as bounds


def exchange(*, rows=1, size=65536):
    return ExchangeSpec('route', 'b' * 64, ('a0', 'a1'), ('b0', 'b1'), 'memory_incremental',
        'adaptive', (), None, 0, rows, size, 0, 'shared', 'consumer feedback',
        distribution=Distribution('demiflow.distribution.v1', 'unknown', ('b0', 'b1')))


def test_adaptive_wire_and_unsupported_legacy_paths():
    spec = exchange()
    kwargs = dict(type_name='ExchangeSpec', bounds=bounds())
    raw = encode_wire(spec, **kwargs)
    assert decode_wire(raw, **kwargs) == spec
    for change in (dict(keys=('key',)), dict(mode='finite_sealed'), dict(mode='durable_incremental'),
                   dict(chunk_domain_id='d' * 64)):
        with pytest.raises(DataflowError, match='Adaptive'):
            replace(spec, **change)
        payload = json.loads(raw)['payload']
        payload.update({k: list(v) if isinstance(v, tuple) else v for k, v in change.items()})
        with pytest.raises(DataflowError, match='Adaptive'):
            validate_dataflow_record(payload, **kwargs)
    with pytest.raises(DataflowError, match='Adaptive'):
        replace(spec, distribution=replace(spec.distribution, kind='round_robin'))
    with pytest.raises(DataflowError, match='Adaptive'):
        replace(spec, consumer_partitions=('one',), distribution=None)
    with pytest.raises(DataflowError, match='UNSUPPORTED_CAPABILITY'):
        to_channel_plan_v1(spec)
    services = NS(check_stop=lambda: None, store=None, bounds=bounds())
    opened = channels.open_channels((spec,), services=services)
    with pytest.raises(DataflowError, match='UNSUPPORTED_CAPABILITY'):
        channels.snapshot_channels(opened, cut=object(), store=None)
    with pytest.raises(DataflowError, match='UNSUPPORTED_CAPABILITY'):
        channels.restore_channels((spec,), {}, services=services)


def test_selection_is_required_and_static_routes_cannot_be_overridden():
    record = make_record(1, {'n': 1}, bounds())
    spec, ledger = exchange(), channels.RoutingCounters(values={'route': 8}, route_epoch=0)
    for route, target in (('adaptive', None), ('adaptive', 'outsider'), ('rebalance', 'b1')):
        with pytest.raises(DataflowError):
            channels._route_record_document(record, spec=replace(spec, routing=route), state=ledger,
                bounds=bounds(), producer_partition='a0', selected_target=target)
        assert ledger.current_ordinal('route') == 8
    with pytest.raises(DataflowError, match='selected reader'):
        channels.route_record(record, spec=spec, state=ledger, producer_partition='a0')
    (selected,), _ = channels._route_record_document(record, spec=spec, state=ledger, bounds=bounds(),
        producer_partition='a0', selected_target='b1')
    assert selected.reader_id == 'b1' and selected.record is record
    assert ledger.current_ordinal('route') == 9


def runner_for(spec, *, producer='a0', max_rows=16, limits=None):
    """Use the real routing, pending blocks and checkpoint buffer with a held transport ACK."""
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner.bounds = limits or bounds()
    runner.services = NS(bounds=runner.bounds, check_stop=lambda: None)
    runner.partition = producer
    runner._work_binding = NS(work_id='work'), 1
    runner._peer = NS(endpoint=NS(host_id='host'))
    runner._frame_call = lambda fn, *args, **kwargs: fn(*args, **kwargs)
    runner.e = NS(_channels=channels.open_channels((spec,), services=runner.services),
        _node_specs={'A': None}, _transport_routes={}, _cancel_event=Event(), _frame_workspace=None)
    runner._delivery_blocks = DeliveryBlocks(runner, {})
    runner._closed_outputs = set()
    runner._advance_local_delivery = lambda: False
    runner._direct_collection = runner._checkpoint_window = None
    runner._metrics, runner._dirty_metrics = {'A': {'rows_output': 0}}, set()
    runner._outgoing = {'A': [NS(producer='A', consumer='B', edge_id=spec.edge_id, output_port='out')]}
    runner._exchange = {spec.edge_id: spec}
    runner._adaptive_outputs = {'A': (spec, spec.producer_partitions.index(producer))}
    live = OperatorOutputBuffer(unit_id='a' * 64, bounds=runner.bounds,
        memory_bytes=runner.bounds.max_resident_bytes, max_rows=max_rows, frame_call=runner._frame_call)
    runner._operator_units = {'A': NS(outputs=live, slot=NS(unit_id=live.unit_id, mutation=nullcontext))}
    owner = _OperatorGraphContinuation.__new__(_OperatorGraphContinuation)
    owner.handoff = NS(can_publish=lambda edges: True)
    sent = []

    def send(records, *, target, delivery, first_sequence, last_sequence, **kwargs):
        lease = channels.reserve_credit(spec.channel_id, target, rows=len(records),
            size_bytes=sum(record.encoded_bytes for record in records), operation_id=delivery,
            state=runner.e._channels)
        sent.append((target, first_sequence, last_sequence, lease))

    runner._publish_records = send
    runner.emit = lambda n: runner._route_output_steps('A', make_record(n, {'n': n}, runner.bounds), owner)
    return runner, live, sent


def test_adaptive_full_window_yields_then_hot_reader_can_receive_consecutive_rows():
    runner, live, sent = runner_for(exchange())
    ledger = runner.e._channels
    assert list(runner.emit(0)) == list(runner.emit(1)) == []
    assert [item[0] for item in sent] == ['b0', 'b1']
    for n in range(2, 6):
        current = runner.emit(n)
        assert next(current) == 0
        assert live.next_positions['out'] == ledger.routing.current_ordinal('route') == n
        ledger.release(sent[-1][3])
        assert list(current) == []
        assert sent[-1][:3] == ('b1', n - 1, n - 1)
    assert len(sent) == 6
    assert [row[2].inline['n'] for row in live.rows] == list(range(6))


def test_pending_bytes_flush_before_wait_and_cancelled_readers_are_not_selected():
    record = make_record(1, {'n': 1}, bounds())
    spec = exchange(rows=4, size=record.encoded_bytes + 1)
    runner, live, sent = runner_for(spec)
    ledger = runner.e._channels
    assert list(runner.emit(1)) == list(runner.emit(2)) == []
    assert not sent
    for reader in spec.consumer_partitions:
        assert runner._delivery_blocks.pending_usage(spec.edge_id, reader, 0) == (1, record.encoded_bytes)
    waiting = runner.emit(3)
    assert next(waiting) == 0 and len(sent) == 2
    assert live.next_positions == {'out': 2}
    ledger.cancel_reader('route', 'b1', 'stop')
    ledger.release(sent[0][3])
    assert list(waiting) == []
    assert runner._delivery_blocks.pending_usage(spec.edge_id, 'b0', 0) == (1, record.encoded_bytes)
    ledger.cancel_reader('route', 'b0', 'stop')
    with pytest.raises(DataflowError, match='CANCELLED'):
        next(runner.emit(4))
    assert ledger.routing.current_ordinal('route') == 3


def test_output_save_yield_preserves_target_when_another_reader_becomes_ready():
    runner, live, sent = runner_for(exchange(), max_rows=1)
    assert not list(runner.emit(0))
    current = runner.emit(1)
    assert next(current) == 0
    assert runner.e._channels.routing.current_ordinal('route') == 2 and len(sent) == 1
    frozen = live.capture()
    live.accept(frozen)
    frozen.close()
    runner.e._channels.release(sent[0][3])
    assert list(current) == []
    assert sent[1][:3] == ('b1', 0, 0)
    assert runner.e._channels.routing.current_ordinal('route') == 2


def test_local_ties_and_producer_offsets_do_not_override_backpressure():
    spec = exchange()
    runner, _, sent = runner_for(spec, producer='a1')
    assert list(runner.emit(0)) == [] and sent[0][0] == 'b1'
    local, _, sent = runner_for(spec)
    local.e._transport_routes[('work', 1, spec.edge_id, 'b1', 0)] = (None, NS(host_id='host'), True)
    assert list(local.emit(0)) == [] and sent[0][0] == 'b1'
    assert list(local.emit(1)) == [] and sent[1][0] == 'b0'


def test_oversize_stop_and_lost_feedback_do_not_consume_a_route(monkeypatch):
    runner, _, _ = runner_for(exchange(size=1))
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        next(runner.emit(0))
    assert runner.e._channels.routing.current_ordinal('route') == 0
    runner, _, _ = runner_for(exchange())
    assert list(runner.emit(0)) == list(runner.emit(1)) == []
    from demiflow.execution.worker import dataflow_graph_runner
    clock = NS(now=0)
    monkeypatch.setattr(dataflow_graph_runner, 'time', NS(monotonic=lambda: clock.now))
    waiting = runner.emit(2)
    assert next(waiting) == 0
    clock.now += runner.bounds.timeout_ms / 1000
    with pytest.raises(DataflowError, match='DEADLINE_EXCEEDED'):
        next(waiting)
    stopping = runner.emit(2)
    assert next(stopping) == 0
    runner._closed_outputs.add(exchange().edge_id)
    assert list(stopping) == []
    runner._closed_outputs.clear()
    runner.e._cancel_event.set()
    with pytest.raises(DataflowError, match='CANCELLED'):
        next(runner.emit(2))
    assert runner.e._channels.routing.current_ordinal('route') == 2


def test_saved_adaptive_routes_replay_exact_gaps(tmp_path):
    from demiflow import data
    from demiflow.execution.exchange.operator_replay import OperatorReplay
    from test_checkpoint_plan_storage import prepared
    spec = exchange()
    with prepared(tmp_path, data.range(6)) as (execution, _):
        runner, live, sent = runner_for(spec, limits=execution._bounds)
        for n, ack in enumerate((None, None, 1, 2, 0, 3)):
            if ack is not None:
                runner.e._channels.release(sent[ack][3])
            assert not list(runner.emit(n))
        assert [x[0] for x in sent] == ['b0', 'b1', 'b1', 'b1', 'b0', 'b1']
        frozen = live.capture()
        live.accept(frozen)
        try:
            saved = frozen.persist(store=execution._store, partition_id=runner.partition,
                check_stop=lambda: None, frame_call=lambda fn, *a, **k:
                    fn(*a, resident_bytes=runner.bounds.max_resident_bytes, **k))
        finally:
            frozen.close()
            live.close()
        issued = validate_operator_output_counts(saved, dict(output_positions={'out': 6}, closed_outputs=()),
            edge=runner._outgoing['A'][0], spec=spec, partition=runner.partition, bounds=runner.bounds)
        assert issued == 6 and len(saved) == 2
        for output in saved:
            stream = output['stream']
            target = stream['target_partition']
            represented = [[0, 1]] if target == 'b0' else [[0, 2], [3, 4]]
            replay = OperatorReplay(output['segments'][0], stream=stream, represented=represented,
                store=execution._store, bounds=runner.bounds)
            assert [(row.inline['n'], pos) for row, pos in replay] == ([(4, 1)] if target == 'b0' else [(3, 2)])


def test_asymmetric_counts_and_empty_target_are_valid_but_sparse_streams_are_not():
    spec = exchange()
    output = dict(stream=dict(target_partition='b1', edge_id=spec.edge_id, output_port='out'),
                  coverage=((0, 4),))
    kwargs = dict(runtime={'output_positions': {'out': 4}, 'closed_outputs': ()},
        edge=NS(edge_id=spec.edge_id, output_port='out'), spec=spec, partition='a0', bounds=bounds())
    assert validate_operator_output_counts([output], **kwargs) == 4
    for bad in (((0, 3),), ((0, 2), (3, 4))):
        with pytest.raises(DataflowError, match='CORRUPT_ARTIFACT'):
            validate_operator_output_counts([{**output, 'coverage': bad}], **kwargs)


@pytest.mark.parametrize('parked', [False, True])
@pytest.mark.parametrize('routing', ['forward', 'adaptive', 'rebalance'])
def test_blocked_forward_reader_keeps_source_at_its_checkpoint_boundary(routing, parked):
    # Static sources here have just one reachable reader. Only adaptive
    # dispatch can choose a different live reader without moving the cursor.
    spec = exchange(rows=2, size=2 * bounds().max_row_bytes)
    if routing == 'rebalance':
        spec = replace(spec, routing=routing, consumer_partitions=('b0',),
                       distribution=replace(spec.distribution, kind='single', partitions=('b0',)))
    else:
        spec = replace(spec, routing=routing)
    runner, _, _ = runner_for(spec)
    runner._park_mode, runner._credit_limit = parked, 4
    runner.e._transport = NS(has_capacity=True)
    runner._operator_units['A'] = NS(slot=NS(lock=nullcontext()), ready_for_input=lambda: True,
                                     source_window=NS(can_read=lambda: True))
    ledger = runner.e._channels
    runner._credits = {'active': channels.reserve_credit(spec.channel_id, 'b0', rows=2,
        size_bytes=10, operation_id='a' * 64, state=ledger)}
    assert runner._before_source_read(source='A') == (routing == 'adaptive')
    assert ledger.routing.current_ordinal(spec.channel_id) == 0
    ledger.release(runner._credits.pop('active'))
    assert runner._before_source_read(source='A')
