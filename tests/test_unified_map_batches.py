"""Public batch declarations retain one callback, state and recovery protocol."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import asyncio
import importlib.util
import sys

import pyarrow as pa
import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.run_context import RunContext


async def async_expand(rows):
    await asyncio.sleep(.001)
    return [{'id': row['id'], 'copy': copy} for row in rows for copy in range(2)]


def dynamic_batch(rows):
    return async_expand(rows)


@pytest.mark.parametrize('worker_mode', ['thread', 'process'])
@pytest.mark.parametrize('function', [async_expand, dynamic_batch])
def test_sync_returned_awaitable_and_async_batches_use_the_same_window(tmp_path, worker_mode, function):
    with RunContext.start(tmp_path / 'run'), _local_execution(worker_mode=worker_mode, workers=1):
        result = data.range(5).map_batches(function, batch_size=2, batch_format='rows',
            concurrency=2, node_concurrency=2, queue_depth=2).take_all(max_rows=10, max_bytes=65536)
    assert sorted((row['id'], row['copy']) for row in result) == [(i, copy) for i in range(5) for copy in range(2)]


class BatchOwner:
    def __init__(self, *, offset):
        self.ordinal, self.offset = 0, offset

    def __call__(self, rows, extra):
        self.ordinal += 1
        return [{'ordinal': self.ordinal, 'members': [r['id'] for r in rows], 'value': self.offset + extra}]


def test_fixed_original_batches_keep_stage_owner_arguments_and_tail(tmp_path):
    with RunContext.start(tmp_path / 'run'):
        result = data.range(5).map_batches(BatchOwner, batch_size=2, batch_format='rows',
            fn_constructor_kwargs={'offset': 3}, fn_args=(4,)).take_all(max_rows=3, max_bytes=65536)
    assert result == [{'ordinal': 1, 'members': [0, 1], 'value': 7},
                      {'ordinal': 2, 'members': [2, 3], 'value': 7},
                      {'ordinal': 3, 'members': [4], 'value': 7}]


@pytest.mark.parametrize('batch_format', ['numpy', 'pyarrow', 'pandas', 'rows'])
def test_batch_result_none_and_explicit_catch_have_one_empty_result_meaning(tmp_path, batch_format):
    def empty(batch):
        return None
    def rejected(batch):
        raise LookupError('business batch')
    with RunContext.start(tmp_path / 'run'):
        source = data.from_arrow(pa.table({'id': [0, 1]}))
        assert source.map_batches(empty, batch_size=2, batch_format=batch_format).take_all(max_rows=4, max_bytes=65536) == []
        assert source.map_batches(rejected, batch_size=2, batch_format=batch_format,
            catch=(LookupError,)).take_all(max_rows=4, max_bytes=65536) == []


def test_unequal_output_columns_still_fail_the_original_batch_contract(tmp_path):
    with pytest.raises(DataflowError, match='equal lengths'):
        with RunContext.start(tmp_path / 'run'):
            data.range(2).map_batches(lambda batch: {'x': [1], 'y': [1, 2]}, batch_size=2).run()


def test_batch_policy_rejects_shapes_and_unsupported_actual_sender_before_execution(tmp_path):
    source = data.range(1)
    for arguments in ({'batch_size': True}, {'zero_copy_batch': 1}, {'batch_semantics': 'maybe'},
                      {'queue_depth': 0}, {'flush_interval': float('inf')}, {'flush_interval': 1e308}, {'hard_timeout': -1},
                      {'catch': (KeyboardInterrupt,)}, {'request_policy': {'adaptive': True}}):
        with pytest.raises((ValueError, TypeError, DataflowError)):
            source.map_batches(lambda batch: batch, **arguments)
    with pytest.raises(DataflowError, match='controlled actual-send'):
        with RunContext.start(tmp_path / 'run'):
            source.map_batches(lambda batch: batch, request_policy='shared-service').run()


@pytest.mark.parametrize('batch_format', ['rows', 'default'])
def test_checked_batch_static_contract_executes_same_shape_and_catch(tmp_path, monkeypatch, batch_format):
    import lance
    from demiflow.data.flow_contract import arrow_fields
    from demiflow.execution.pipeline.checked import CheckedExecution
    from demiflow.forge.flow_check import FlowChecker
    from demiflow.forge.platform import discover_catalog
    from demiflow.forge.runs.manager import DEFAULT_LIMITS
    uri = str(tmp_path / 'input.lance')
    table = pa.table({'x': [1, 2]}, schema=pa.schema([pa.field('x', pa.int64(), nullable=False)]))
    lance.write_dataset(table, uri)
    name = 'unified_batches_program'
    path = tmp_path / (name + '.py')
    signature = ('rows: list[Row]) -> list[Row]:\n    return [{"x": row["x"] + 1} for row in rows]\n'
                 if batch_format == 'rows' else
                 'rows: Columns) -> list[Row]:\n    return [{"x": int(value) + 1} for value in rows["x"]]\n')
    path.write_text('from typing import TypedDict\nfrom demiflow import data\n'
        'class Row(TypedDict):\n    x: int\nclass Columns(TypedDict):\n    x: list[int]\n'
        'async def transform(' + signature +
        'def run(*, source):\n    return data.read_lance(source, version=1).map_batches(transform, '
        'batch_size=2, batch_format="' + batch_format + '", catch=(ValueError,)).take_all(max_rows=8,max_bytes=65536)\n')
    report = FlowChecker(tmp_path, discover_catalog(['demiflow.data']), {'input': {'uri': uri, 'version': 1,
        'fields': arrow_fields(table.schema)}}, []).inspect(path.name + ':run', {'source': uri})
    if batch_format != 'rows':
        assert report['status'] == 'incomplete', report['diagnostics']
        assert any('array/table callback types are unknown' in item['detail'] for item in report['diagnostics'])
        return
    assert report['status'] == 'checked', report['diagnostics']
    spec = importlib.util.spec_from_file_location(name, path)
    program = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, name, program)
    spec.loader.exec_module(program)
    checked = CheckedExecution(**{key: report[key] for key in ('nodes', 'edges', 'actions', 'operators')},
        source_root=tmp_path, limits=DEFAULT_LIMITS, record=lambda *args: None, check_stop=lambda: None)
    with RunContext.start(tmp_path / 'run'), checked.bind_context():
        assert program.run(source=uri) == [{'x': 2}, {'x': 3}]


async def delayed_batch(rows):
    await asyncio.sleep(.1)
    return rows


def must_not_invoke_batch(rows):
    raise AssertionError('No business invocation was admissible')


def test_async_batch_timeout_drains_original_call_and_empty_input_does_not_invoke(tmp_path):
    with RunContext.start(tmp_path / 'run'):
        assert data.range(3).map_batches(delayed_batch, batch_size=2, batch_format='rows',
            hard_timeout=.005, catch=(TimeoutError,)).take_all(max_rows=3, max_bytes=65536) == []
        assert data.from_items([]).map_batches(must_not_invoke_batch, batch_size=2,
            batch_format='rows').take_all(max_rows=1, max_bytes=65536) == []


def test_over_budget_fixed_batch_is_rejected_before_call_without_splitting(tmp_path):
    with pytest.raises(DataflowError, match='declared business batch exceeds'):
        with RunContext.start(tmp_path / 'run', limits={'max_row_bytes': 65536, 'max_batch_bytes': 65536}):
            data.from_items([{'value': 'x' * 40000}, {'value': 'y' * 40000}]).map_batches(
                must_not_invoke_batch, batch_size=2, batch_format='rows').run()


@pytest.mark.parametrize('name', ['map_async', 'batch_map', 'add_column'])
def test_old_batch_and_column_entry_cannot_start_business(name):
    from demiflow.data import plan
    from demiflow.planning.dataflow_registry import operator_registry
    assert not hasattr(data.range(1), name)
    retired_kind = {'map_async': 'AsyncMapOp', 'batch_map': 'BatchMapOp', 'add_column': 'AddColumnOp'}[name]
    assert not hasattr(plan, retired_kind) and retired_kind not in operator_registry()


def test_batch_returned_columns_replace_special_column_configuration(tmp_path):
    with RunContext.start(tmp_path / 'run'):
        result = data.range(3).map_batches(lambda rows: [dict(row, twice=row['id']*2)
            for row in rows for _ in range(2)], batch_size=2, batch_format='rows').take_all(
                max_rows=6, max_bytes=65536)
    assert result == [{'id': i, 'twice': i*2} for i in range(3) for _ in range(2)]
