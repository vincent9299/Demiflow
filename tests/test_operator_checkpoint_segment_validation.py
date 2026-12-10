"""One segment validation preserves exact identity, route mapping and bounds."""
from dataclasses import replace
import hashlib

import pytest

from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.operator_checkpoint import (
    SEGMENT_SCHEMA, SEGMENT_MEDIA, DIRECT_SEGMENT_SCHEMA, DIRECT_SEGMENT_MEDIA,
    operator_segment_id, validate_operator_segment_selection,
)
from demiflow.execution.contracts.recovery_contract import document
from test_runtime_v3_c import bounds


def case(direct=True, dense=True):
    body = dict(schema=DIRECT_SEGMENT_SCHEMA if direct else SEGMENT_SCHEMA,
        producer_unit_id='a'*64, output_port='out', positions=[10, 15, 22],
        records_ref=dict(store_id='store', key='雪/"key', digest='b'*64, size_bytes=19,
            media_type='application/x-demiflow-records-v3' if direct
            else 'application/x-demiflow-terminal-segments.v1'))
    raw = document(body)
    descriptor = dict(segment_id=hashlib.sha256(raw).hexdigest(), selection=[[0, 1], [2, 3]],
        coverage=[[100, 102]] if dense else [[10, 11], [22, 23]],
        material=dict(store_id='store', key='segment', digest=hashlib.sha256(raw).hexdigest(),
            size_bytes=len(raw), media_type=DIRECT_SEGMENT_MEDIA if direct else SEGMENT_MEDIA))
    if dense:
        descriptor['route_start'] = 100
    return body, descriptor


@pytest.mark.parametrize('direct', [False, True])
@pytest.mark.parametrize('dense', [False, True])
@pytest.mark.parametrize('encoded', [False, True])
def test_original_segment_identity_and_sparse_selection_are_preserved(direct, dense, encoded):
    body, descriptor = case(direct, dense)
    value = document(body) if encoded else body
    assert operator_segment_id(value, bounds=bounds()) == descriptor['segment_id']
    result = validate_operator_segment_selection(value, descriptor, bounds=bounds())
    assert thaw_json(result) == body
    body['positions'][0] = 9
    descriptor['selection'][0][1] = 2
    assert result['positions'] == (10, 15, 22)


@pytest.mark.parametrize('change', ['identity', 'position', 'range', 'coverage', 'unknown'])
def test_segment_and_selection_corruption_cannot_pass_combined_validation(change):
    body, descriptor = case(dense=False)
    if change == 'identity':
        descriptor['segment_id'] = 'c'*64
    elif change == 'position':
        body['positions'][0] = 9
    elif change == 'range':
        descriptor['selection'] = [[0, 1], [3, 4]]
    elif change == 'coverage':
        descriptor['coverage'] = [[10, 11], [23, 24]]
    else:
        body['extra'] = False
    with pytest.raises(DataflowError):
        validate_operator_segment_selection(document(body), descriptor, bounds=bounds())


def test_segment_keeps_original_pending_limit_before_route_validation():
    body, descriptor = case()
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        validate_operator_segment_selection(document(body), descriptor,
            bounds=replace(bounds(), max_pending_events=2))


def inline_case():
    from demiflow.execution.contracts.operator_checkpoint import INLINE_SEGMENT_SCHEMA, INLINE_DESCRIPTOR_SCHEMA
    body, descriptor = case()
    body['schema'] = INLINE_SEGMENT_SCHEMA
    del body['positions']
    body['position_range'] = [2**62, 2**62 + 3]
    descriptor.update(schema=INLINE_DESCRIPTOR_SCHEMA, position_range=list(body['position_range']),
        segment_id=operator_segment_id(body, bounds=bounds()), material=dict(body['records_ref']))
    stream = dict(producer_unit_id=body['producer_unit_id'], edge_id='edge', output_port='out',
                  target_partition='p0', route_epoch=0)
    return body, descriptor, stream


def test_inline_positions_preserve_sparse_routing_without_expanding_the_ordinal_space():
    from demiflow.execution.contracts.operator_checkpoint import inline_operator_segment, operator_segment_positions
    body, descriptor, stream = inline_case()
    decoded = inline_operator_segment(descriptor, stream, bounds=bounds())
    assert thaw_json(decoded) == body
    positions = operator_segment_positions(decoded)
    assert type(positions) is range and tuple(positions) == (2**62, 2**62 + 1, 2**62 + 2)
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        inline_operator_segment(descriptor, stream, bounds=replace(bounds(), max_pending_events=2))


@pytest.mark.parametrize('change', ['position', 'count', 'producer', 'port', 'body', 'selection', 'route'])
def test_inline_descriptor_cannot_change_original_positions_producer_or_material(change):
    from demiflow.execution.contracts.operator_checkpoint import inline_operator_segment
    _, descriptor, stream = inline_case()
    if change == 'position':
        descriptor['position_range'] = [2**62 + 1, 2**62 + 4]
    elif change == 'count':
        descriptor['position_range'][1] += 1
    elif change == 'producer':
        stream['producer_unit_id'] = 'c' * 64
    elif change == 'port':
        stream['output_port'] = 'other'
    elif change == 'body':
        descriptor['material']['digest'] = 'c' * 64
    elif change == 'selection':
        descriptor['selection'] = [[0, 1], [3, 4]]
    else:
        descriptor['route_start'] += 1
    with pytest.raises(DataflowError):
        inline_operator_segment(descriptor, stream, bounds=bounds())
