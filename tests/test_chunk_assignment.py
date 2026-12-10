"""Versioned chunk deployment projections do not unlock execution gates."""
import json
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow_codec import encode_wire, decode_wire_document
from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_runtime_v3_c import make, bounds
from test_chunk_contract import policy
from test_chunk_physical_candidate import stage, edge


def assignment():
    first = stage('source', 'd' * 64)
    second = stage('map', 'e' * 64)
    p = policy(occurrences=('d' * 64, 'e' * 64))
    boundary = edge(first, second, chunk_domain_id=p.domain_id)
    value = make('WorkerAssignment', schema='demiflow.dataflow_assignment.v9',
        stages=(first,), outputs=(boundary,), chunk_policies={p.domain_id: p}, bounds=bounds(),
        track_input_progress=True, capture_cohort=('source-0',),
        diagnostics=(('callback_timing', .5),), diagnostic_buffer_bytes=65536)
    return value, p


def test_assignment_v9_preserves_all_original_current_attempt_controls():
    value, p = assignment()
    doc = json.loads(encode_wire(value, type_name='WorkerAssignment', bounds=bounds()))
    assert doc['schema'] == 'demiflow.runtime_wire.v6'
    result = decode_wire_document(doc, type_name='WorkerAssignment', bounds=bounds())
    assert result == value and result.chunk_policies[p.domain_id] == p
    assert result.track_input_progress is True
    assert result.capture_cohort == ('source-0',)
    assert result.diagnostics == (('callback_timing', .5),)
    for version in (3, 4, 5):
        with pytest.raises(DataflowError):
            decode_wire_document(dict(doc, schema=f'demiflow.runtime_wire.v{version}'),
                                 type_name='WorkerAssignment', bounds=bounds())
    for version in (5, 6, 7, 8):
        old = dict(doc, payload=dict(doc['payload'], schema=f'demiflow.dataflow_assignment.v{version}'))
        with pytest.raises(DataflowError):
            decode_wire_document(old, type_name='WorkerAssignment', bounds=bounds())
    unknown = json.loads(json.dumps(doc))
    unknown['payload']['chunk_policies'][p.domain_id]['unknown'] = 1
    with pytest.raises(DataflowError, match='closed'):
        decode_wire_document(unknown, type_name='WorkerAssignment', bounds=bounds())


def test_assignment_v9_refuses_foreign_domain_or_unmarked_boundary():
    value, p = assignment()
    with pytest.raises(DataflowError, match='typed domain'):
        replace(value, chunk_policies={'f' * 64: p})
    with pytest.raises(DataflowError, match='typed domain'):
        replace(value, chunk_policies={p.domain_id: {}})
    with pytest.raises(DataflowError, match='undeclared ordinary'):
        replace(value, outputs=(replace(value.outputs[0], chunk_domain_id=None),))
    with pytest.raises(DataflowError, match='typed domain'):
        replace(value, outputs=(replace(value.outputs[0], chunk_domain_id='f' * 64),))
    with pytest.raises(DataflowError, match='original typed domain'):
        replace(value, chunk_policies={p.domain_id: replace(p, occurrences=('f' * 64,))})


def test_old_assignment_v8_bytes_do_not_gain_chunk_defaults():
    value = make('WorkerAssignment', schema='demiflow.dataflow_assignment.v8')
    document = json.loads(encode_wire(value, type_name='WorkerAssignment', bounds=bounds()))
    assert document['schema'] == 'demiflow.runtime_wire.v5'
    assert document['payload']['chunk_policies'] is None
    assert decode_wire_document(document, type_name='WorkerAssignment', bounds=bounds()) == value
    del document['payload']['track_input_progress']
    with pytest.raises(DataflowError):
        decode_wire_document(document, type_name='WorkerAssignment', bounds=bounds())
