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
