"""Whole-call facts use the limits the real callback adapters enforce."""
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.kernels.dataflow import invocation_output_bound, invoke_unary, invoke_batch
from test_runtime_v3_k import services, spec, rec, InputPort


def test_scalar_bound_does_not_claim_an_unenforced_smaller_output_limit():
    svc = services()
    declaration = replace(spec('MapOp', {'occurrence_id': 'map'},
        inputs=[InputPort('main', 'incremental')]), output_bound_bytes=1)
    row = rec({'n': 1})
    actual = tuple(invoke_unary(declaration, row, instance=lambda value: {'n': 'longer'}, services=svc))
    assert len(actual) == 1 and actual[0].encoded_bytes > declaration.output_bound_bytes
    assert invocation_output_bound(declaration, bounds=svc.bounds) == (1, svc.bounds.max_row_bytes)


@pytest.mark.parametrize('batch', (False, True))
def test_cumulative_many_bound_matches_real_pre_yield_row_enforcement(batch):
    svc = services(bounds=replace(services().bounds, max_output_rows=2))
    declaration = replace(spec('MapBatchesOp' if batch else 'FlatMapOp',
        {'occurrence_id': 'many', 'batch_format': 'default'},
        inputs=[InputPort('main', 'incremental')]), output_bound_bytes=4096)
    members = (rec({'n': 1}), rec({'n': 2}, sequence=1)) if batch else rec({'n': 1})
    count = 2 if batch else 1
    assert invocation_output_bound(declaration, bounds=svc.bounds, input_rows=count) == (2, 4096)
    callback = lambda value: [{'result': 1}, {'result': 2}, {'result': 3}]
    output = (invoke_batch(declaration, members, instance=callback, services=svc) if batch else
              invoke_unary(declaration, members, instance=callback, services=svc))
    assert next(output).inline['result'] == 1
    assert next(output).inline['result'] == 2
    with pytest.raises(DataflowError, match='output row budget exceeded'):
        next(output)


def test_unbounded_many_and_finite_streaming_do_not_gain_a_whole_call_proof():
    svc = services()
    declaration = spec('FlatMapOp', {'occurrence_id': 'many'},
                       inputs=[InputPort('main', 'incremental')])
    with pytest.raises(DataflowError, match='max_output_rows'):
        replace(svc.bounds, max_output_rows=0)  # Public Bounds already rejects an unbounded row count.
    assert invocation_output_bound(replace(declaration, output_bound_bytes=0), bounds=svc.bounds) is None
    finite = replace(declaration, kind='join', inputs=(InputPort('main', 'finite_complete'),))
    assert invocation_output_bound(finite, bounds=svc.bounds) is None
