"""Original business iterators close within their original invocation scope."""
import pytest

from demiflow.execution.kernels.dataflow import invoke_unary
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.row_scope import current_row_scope
from test_runtime_v3_k import rec, services, spec


@pytest.mark.parametrize('kind', ['MapOp', 'BoundMapOp'])
@pytest.mark.parametrize('finish', ['complete', 'close', 'invalid_output', 'iteration_failure'])
def test_streaming_callback_closes_original_iterator(kind, finish):
    events = []
    class Rows:
        def __init__(self):
            self.index = 0
        def __iter__(self):
            return self
        def __next__(self):
            scope = current_row_scope()
            assert scope is not None
            events.append(('next', scope))
            self.index += 1
            if self.index == 1:
                return {'value': 1}
            if finish == 'invalid_output':
                return object()
            if finish == 'iteration_failure':
                raise ValueError('business iteration failed')
            raise StopIteration
        def close(self):
            events.append(('close', current_row_scope()))
    rows = Rows()  # Keep the original alive so GC cannot substitute for close.
    record = rec({'input': 1})
    output = invoke_unary(spec(kind, {'streaming_map': True}), record,
                          instance=lambda row: rows, services=services())
    assert next(output).inline['value'] == 1
    if finish == 'close':
        output.close()
    elif finish == 'invalid_output':
        with pytest.raises(DataflowError, match='async map must return row'):
            list(output)
    elif finish == 'iteration_failure':
        with pytest.raises(ValueError, match='business iteration failed'):
            list(output)
    else:
        assert list(output) == []
    assert [name for name, _ in events].count('close') == 1
    assert events[-1][1] is events[0][1]
    assert events[-1][1].record_ids == (record.record_id,)
    assert current_row_scope() is None
