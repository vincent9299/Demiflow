"""Logical wide rows and coexisting native publication buffers have separate caps."""
import pyarrow as pa
import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.outputs.write_schema import complete_overwrite


def test_wide_overwrite_row_can_pad_nullable_fields_inside_original_workspace():
    block = pa.record_batch({'payload': [b'x' * 2048]})
    schema = pa.schema([('payload', pa.binary()), ('note', pa.int64())])
    result = complete_overwrite(block, schema, dict(max_batch_bytes=1024,
        max_row_bytes=4096, memory_bytes=8192))
    assert result.nbytes > 1024
    assert result.to_pylist() == [{'payload': b'x' * 2048, 'note': None}]


def test_small_overwrite_slice_retains_large_parent_before_nullable_allocation(monkeypatch):
    block = pa.record_batch({'payload': [b'x' * 2048] * 32}).slice(0, 1)
    schema = pa.schema([('payload', pa.binary()), ('note', pa.int64())])
    calls = []
    monkeypatch.setattr(pa, 'nulls', lambda *a, **kw: calls.append((a, kw)))
    with pytest.raises(DataflowError, match='workspace'):
        complete_overwrite(block, schema, dict(max_batch_bytes=1024,
            max_row_bytes=4096, memory_bytes=8192))
    assert not calls
