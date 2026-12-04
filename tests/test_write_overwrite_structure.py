"""Overwrite keeps the bound target structure without changing graph rows."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import csv
import json

import lance
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.lance.model import LanceWriteSpec


@pytest.mark.parametrize('kind', ['lance', 'parquet', 'json', 'csv'])
def test_overwrite_keeps_old_nullable_fields_and_new_columns(tmp_path, kind):
    path = tmp_path / ('target.' + kind)
    old_schema = pa.schema([('id', pa.int64()), pa.field('kept', pa.string(), metadata={b'unit': b'original'})],
                           metadata={b'source': b'original'})
    old = pa.Table.from_pylist([{'id': 0, 'kept': 'old'}], schema=old_schema)
    if kind == 'lance':
        lance.write_dataset(old, str(path))
        target = LanceWriteSpec(str(path), mode='overwrite', schema=pa.schema([('id', pa.int64()), ('added', pa.int64())]))
    elif kind == 'parquet':
        pq.write_table(old, path)
        target = data.FileWriteTarget(kind, str(path))
    else:
        path.write_text('{"id":0,"kept":"old"}\n' if kind == 'json' else 'id,kept\n0,old\n')
        target = data.FileWriteTarget(kind, str(path))
    with RunContext.start(tmp_path / 'run'), _local_execution(workers=3, worker_mode='thread'):
        graph = data.from_items([{'id': 1, 'added': 2}]).write(target, mode='overwrite')
        assert graph.take_all(max_rows=1, max_bytes=65536) == [{'id': 1, 'added': 2}]
    if kind in ('lance', 'parquet'):
        written = lance.dataset(str(path)).to_table() if kind == 'lance' else pq.read_table(path)
        assert written.to_pylist() == [{'id': 1, 'kept': None, 'added': 2}]
        assert written.schema.metadata == old_schema.metadata
        assert written.schema.field('kept') == old_schema.field('kept')
    elif kind == 'json':
        assert json.loads(path.read_text()) == {'id': 1, 'kept': None, 'added': 2}
    else:
        with path.open() as stream:
            assert list(csv.DictReader(stream)) == [{'id': '1', 'kept': '', 'added': '2'}]


def test_json_overwrite_discovers_fields_beyond_first_record(tmp_path):
    path = tmp_path / 'target.jsonl'
    path.write_text('{"id":0}\n{"id":1,"later":"present"}\n')
    with RunContext.start(tmp_path / 'run'), _local_execution(workers=3, worker_mode='thread'):
        data.range(1).write(data.FileWriteTarget('json', str(path)), mode='overwrite').run()
    assert json.loads(path.read_text()) == {'id': 0, 'later': None}


@pytest.mark.parametrize('bad', ['missing_required', 'changed_type', 'nonnullable_addition'])
def test_known_incompatible_lance_schema_rejects_before_business(tmp_path, bad):
    path, calls = tmp_path / 'target.lance', tmp_path / 'calls'
    original = pa.schema([pa.field('id', pa.int64(), nullable=False)])
    lance.write_dataset(pa.Table.from_pylist([{'id': 7}], schema=original), str(path))
    offered = {'missing_required': pa.schema([('new', pa.int64())]),
               'changed_type': pa.schema([('id', pa.string())]),
               'nonnullable_addition': pa.schema([('id', pa.int64()), pa.field('new', pa.int64(), nullable=False)])}[bad]
    def business(row):
        calls.write_text('called')
        return row
    with pytest.raises(DataflowError), RunContext.start(tmp_path / 'run'), _local_execution(workers=3, worker_mode='thread'):
        data.range(1).map(business).write(LanceWriteSpec(str(path), mode='overwrite', schema=offered), mode='overwrite').run()
    assert not calls.exists()
    assert lance.dataset(str(path)).version == 1
    assert lance.dataset(str(path)).to_table().to_pylist() == [{'id': 7}]


def test_null_padding_rejects_before_any_array_allocation(monkeypatch):
    from demiflow.execution.outputs.write_schema import complete_overwrite
    block = pa.record_batch({'id': [1]})
    target = pa.schema([('id', pa.int64()), ('huge', pa.list_(pa.int64(), 1000000))])
    calls = []
    monkeypatch.setattr(pa, 'nulls', lambda *a, **kw: calls.append((a, kw)))
    with pytest.raises(DataflowError, match='workspace'):
        complete_overwrite(block, target, {'max_batch_bytes': 1024, 'memory_bytes': 4096})
    assert not calls
