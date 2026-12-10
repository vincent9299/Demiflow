"""Natural completion retains exact exchange ranges without fabricating a cut."""
from dataclasses import asdict, replace
import json
import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.exchange import dataflow_channels as exchange
from demiflow.execution.exchange.completion_coverage import decode_completion_coverage
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_x import make_record
from test_whole_channel_completion import _channel, _completion, _cut, _physical, _read, _services, _put


def _ranges(spec, producer, consumer, name):
    return dict(stream=dict(kind='edge', edge_id=spec.edge_id, producer_partition=producer,
        target_partition=consumer, route_epoch=spec.route_epoch),
        coverage=dict(kind='edge', through_route=0, blocks=[dict(delivery_id=identity(['delivery', name]),
            block_id=identity(['block', name]), first_route_sequence=0, last_route_sequence=0,
            row_count=1, rows=[[0, 1]])]))


def _fixture(store):
    inbound = _channel('incoming', 'p0', 'p1', mode='memory_incremental')
    outbound = _channel('outgoing', 'p1', 'p2', mode='memory_incremental')
    physical = _physical(store, (), inbound, outbound)
    state = exchange.open_channels(physical.exchanges, services=_services(store))
    state.mark_eoi(inbound.channel_id, 'p0')
    exchange._route_record_document(make_record({'x': 1}), spec=outbound, state=state.routing, bounds=store._bounds)
    frontier = dict(closed_inputs=[], emitted_eoi=[outbound.edge_id], durable_deliveries={},
        consumed_deliveries={}, transport_tails={outbound.edge_id: {'p2': 0}})
    exact = dict(inputs=[_ranges(inbound, 'p0', 'p1', 'in')], outputs=[_ranges(outbound, 'p1', 'p2', 'out')],
                 prefix=dict(inputs=[], outputs=[], output_positions=[]))
    work = _completion(physical, {})
    refs = exchange.snapshot_channels(state, cut=None, store=store, work_id=work.work_id,
                                     frontier=frontier, exact_coverage=exact)
    return physical, _completion(physical, refs), refs, exact


def test_natural_completion_exact_ranges_bind_new_version_without_changing_original(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        physical, completed, refs, exact = _fixture(store)
        original = {key: _read(store, value) for key, value in refs.items()}
        docs = exchange.read_completion_frontiers(completed, physical=physical, store=store, bounds=physical.bounds)
        assert all(ref.media_type == exchange.CHANNEL_COMPLETION_MEDIA_V4 for ref in refs.values())
        assert docs['incoming']['exact_coverage'] == dict(inputs=exact['inputs'], outputs=[], prefix=exact['prefix'])
        assert docs['outgoing']['exact_coverage'] == dict(inputs=[], outputs=exact['outputs'], prefix=exact['prefix'])
        projection = exchange.bind_completion_channels(completed, cut=_cut(completed), physical=physical,
                                                       store=store, bounds=physical.bounds)
        assert all(ref.media_type == exchange.CHANNEL_STATE_MEDIA_V6 for ref in projection.values())
        for channel, ref in projection.items():
            bound = json.loads(_read(store, ref))
            assert bound['exact_coverage'] == docs[channel]['exact_coverage']
            assert exchange.channel_material_refs(bound, media_type=ref.media_type) == ()
        assert original == {key: _read(store, value) for key, value in refs.items()}
        exchange.restore_channels(physical.exchanges, projection, services=_services(store))


@pytest.mark.parametrize('change', ['foreign-target', 'missing-stream', 'changed-route', 'peer', 'overlap'])
def test_exact_completion_rejects_missing_or_foreign_ranges(tmp_path, change):
    with store_fixture(tmp_path) as (_, store, _):
        physical, completed, refs, _exact = _fixture(store)
        doc = json.loads(_read(store, refs['outgoing']))
        values = doc['exact_coverage']['outputs']
        if change == 'foreign-target': values[0]['stream']['target_partition'] = 'stranger'
        if change == 'missing-stream': values.clear()
        if change == 'changed-route': values[0]['stream']['route_epoch'] += 1
        if change == 'peer': values[0]['peer'] = {}
        if change == 'overlap': values[0]['coverage']['blocks'] *= 2
        bad = _put(store, doc, exchange.CHANNEL_COMPLETION_MEDIA_V4)
        channels = dict(completed.channels)
        channels['outgoing'] = dict(kind='whole_frontier', state_ref=asdict(bad))
        with pytest.raises(DataflowError):
            exchange.read_completion_frontiers(replace(completed, channels=channels),
                                              physical=physical, store=store, bounds=physical.bounds)


def test_exact_completion_keeps_original_joint_block_window(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        spec = _channel('one', 'p0', 'p1', mode='memory_incremental')
        item = _ranges(spec, 'p0', 'p1', 'one')
        blocks = item['coverage']['blocks']
        original = blocks[0]
        blocks[:] = [dict(original, delivery_id=identity(['d', i]), block_id=identity(['b', i]),
                         first_route_sequence=i, last_route_sequence=i)
                     for i in range(store._bounds.max_pending_events + 1)]
        with pytest.raises(DataflowError, match='budget|window'):
            decode_completion_coverage(dict(inputs=[item], outputs=[], prefix=dict(inputs=[], outputs=[], output_positions=[])), bounds=store._bounds)


def test_forward_stream_helpers_and_completion_do_not_add_impossible_cross_pairs(tmp_path):
    from demiflow.execution.exchange.streams import exchange_stream_producers, exchange_stream_targets
    from demiflow.execution.exchange.completion_coverage import validate_completion_coverage
    with store_fixture(tmp_path) as (_, store, _):
        spec = replace(_channel('pair', 'p0', 'c0', mode='memory_incremental'),
                       producer_partitions=('p0', 'p1'), consumer_partitions=('c0', 'c1'))
        assert exchange_stream_producers(spec, 'c1') == ('p1',)
        assert exchange_stream_targets(spec, 'p0') == ('c0',)
        value = dict(inputs=[_ranges(spec, 'p1', 'c1', 'real')], outputs=[],
                     prefix=dict(inputs=[], outputs=[], output_positions=[]))
        validate_completion_coverage(value, spec=spec, partition='c1', bounds=store._bounds)
        value['inputs'].append(_ranges(spec, 'p0', 'c1', 'impossible'))
        with pytest.raises(DataflowError, match='sealed stream'):
            validate_completion_coverage(value, spec=spec, partition='c1', bounds=store._bounds)


@pytest.mark.parametrize(('routing', 'ended', 'valid'), [
    ('forward', ('p0',), True), ('forward', ('p2',), False),
    ('rebalance', ('p0',), False), ('rebalance', ('p0', 'p2'), True),
])
def test_completion_requires_exact_reachable_upstream_eoi(tmp_path, routing, ended, valid):
    from demiflow.execution.exchange.streams import exchange_stream_producers
    with store_fixture(tmp_path) as (_, store, _):
        spec = replace(_channel('input-pair', 'p0', 'p1', mode='memory_incremental'),
            routing=routing, producer_partitions=('p0', 'p2'), consumer_partitions=('p1', 'c1'))
        physical = _physical(store, (), spec)
        state = exchange.open_channels(physical.exchanges, services=_services(store))
        for producer in ended:
            state.mark_eoi(spec.channel_id, producer)
        exact = dict(inputs=[], outputs=[], prefix=dict(inputs=[], outputs=[], output_positions=[]))
        for producer in exchange_stream_producers(spec, 'p1'):
            item = _ranges(spec, producer, 'p1', producer)
            item['coverage']['blocks'] = []
            exact['inputs'].append(item)
        from demiflow.execution.contracts.local_boundary import checkpoint_stream_id
        exact['inputs'].sort(key=lambda item: checkpoint_stream_id(item['stream']))
        frontier = dict(closed_inputs=[], emitted_eoi=[], durable_deliveries={}, consumed_deliveries={}, transport_tails={})
        work = _completion(physical, {})
        refs = exchange.snapshot_channels(state, cut=None, store=store, work_id=work.work_id,
            frontier=frontier, exact_coverage=exact)
        completion = _completion(physical, refs)
        if valid:
            assert exchange.read_completion_frontiers(completion, physical=physical, store=store, bounds=store._bounds)
        else:
            with pytest.raises(DataflowError, match='authenticated input EOI'):
                exchange.read_completion_frontiers(completion, physical=physical, store=store, bounds=store._bounds)
