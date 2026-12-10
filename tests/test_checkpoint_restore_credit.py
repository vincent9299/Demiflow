"""Cold connection credit requires exact confirmed output and original bytes."""
from copy import deepcopy
from dataclasses import replace
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.exchange.checkpoint_restore import restore_confirmed_output_credit
from demiflow.execution.exchange.dataflow_state import ChannelSetState, RoutingCounters
from test_d14_boundary_proof import fixture


def case(durable=False):
    bounds, store, graph, physical, cut, works, boundaries = fixture()
    work = works['p']
    boundary = deepcopy(boundaries[work.work_id])
    spec = replace(physical.exchanges[0], mode='durable_incremental' if durable else 'memory_incremental',
                   credit_rows=4, credit_bytes=64)
    state = ChannelSetState((spec,), bounds=bounds)
    state.bind_routing(RoutingCounters(values={spec.channel_id: 3}, route_epoch=spec.route_epoch))
    block = boundary['outputs'][0]['blocks'][0]['block']
    state.reserve(spec.channel_id, 'c', rows=block['row_count'], size_bytes=32,
                  operation_id=block['delivery_id'])
    contribution = SimpleNamespace(schema='demiflow.dataflow_cut_contribution.v5',
        local_boundary_ref=object(), work_id=work.work_id, cut_id=cut.cut_id)
    frontier = {'durable_deliveries': {}}
    if durable:
        from demiflow.execution.contracts.dataflow import TransferBlock
        from demiflow.execution.contracts.transport import transfer_document
        from demiflow.execution.contracts.record_codec import RECORD_FRAMES_MEDIA_TYPE
        ref = store.put(iter((b'original sealed frame',)), max_bytes=21, media_type=RECORD_FRAMES_MEDIA_TYPE)
        frontier['durable_deliveries'][block['delivery_id']] = dict(
            delivery_id=block['delivery_id'], edge_id=spec.edge_id, producer_partition='p',
            target_partition='c', route_epoch=spec.route_epoch, first_route_sequence=0, last_route_sequence=2,
            block=transfer_document(TransferBlock('demiflow.transfer_block.v1', block['block_id'], 2, 32, ref, None)))
    return state, dict(contribution=contribution, boundary=boundary, work=work, outputs=(spec,), frontier=frontier)


def test_reader_credit_is_stable_across_workspaces_without_expanding_resident_grant():
    from demiflow.execution.exchange.dataflow_channels import _validate_completion_state

    original, args = case()
    spec, = args['outputs']
    narrow = replace(original.bounds, max_resident_bytes=32)
    state = ChannelSetState((spec,), bounds=narrow)
    state.bind_routing(RoutingCounters(values={}, route_epoch=spec.route_epoch))
    doc = state.snapshot_document(spec.channel_id)
    doc.update(buffer_segment=None, seal_ref=None)  # This channel has no buffered body or EOI seal.
    assert doc['readers']['c']['bytes_left'] == spec.credit_bytes == 64
    _validate_completion_state(doc, spec, original.bounds)
    _validate_completion_state(doc, spec, narrow)
    # A larger logical connection ceiling is no extra physical allocation.
    with pytest.raises(DataflowError, match='can never be admitted'):
        state.reserve(spec.channel_id, 'c', rows=1, size_bytes=33, operation_id='a' * 64)
    first = state.reserve(spec.channel_id, 'c', rows=1, size_bytes=24, operation_id='a' * 64)
    with pytest.raises(DataflowError, match='credit window exhausted'):
        state.reserve(spec.channel_id, 'c', rows=1, size_bytes=16, operation_id='b' * 64)
    state.release(first)
    assert state.snapshot_document(spec.channel_id)['readers']['c']['bytes_left'] == 64


@pytest.mark.parametrize('durable', [False, True])
def test_only_original_saved_connection_credit_is_rebuilt_and_route_tail_stays(durable):
    state, args = case(durable)
    before = state.snapshot_document('channel')
    retired = restore_confirmed_output_credit(state, **args)
    after = state.snapshot_document('channel')
    assert retired == frozenset(args['frontier']['durable_deliveries'])
    assert not after['leases'] and after['lease_bytes'] == 0
    assert after['routing_ordinal'] == before['routing_ordinal'] == 3
    assert after['sequence_next'] == before['sequence_next']
    assert after['readers']['c']['rows_left'] == before['readers']['c']['rows_left'] + 2
    assert after['readers']['c']['bytes_left'] == before['readers']['c']['bytes_left'] + 32


@pytest.mark.parametrize('change', ['delivery', 'missing', 'partial', 'target', 'bytes', 'wrong_work', 'legacy'])
def test_forged_or_missing_custody_never_partially_releases_saved_credit(change):
    state, args = case(durable=True)
    block = args['boundary']['outputs'][0]['blocks'][0]['block']
    if change == 'delivery': block['delivery_id'] = 'f' * 64
    elif change == 'missing': args['boundary']['outputs'][0]['blocks'] = []
    elif change == 'partial': block['rows'] = [[0, 1]]
    elif change == 'target': args['boundary']['outputs'][0]['blocks'][0]['stream']['target_partition'] = 'other'
    elif change == 'bytes':
        next(iter(args['frontier']['durable_deliveries'].values()))['block']['encoded_bytes'] = 31
    elif change == 'wrong_work': args['contribution'].work_id = 'f' * 64
    else: args['contribution'].schema = 'demiflow.dataflow_cut_contribution.v4'
    before = state.snapshot_document('channel')
    with pytest.raises(DataflowError):
        restore_confirmed_output_credit(state, **args)
    assert state.snapshot_document('channel') == before
