from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import asyncio
import os

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.seal.sealed_plans import load_sealed_plan


def test_async_map_uses_the_normal_process_kernel_and_preserves_one_row(tmp_path):
    async def transform(row):
        await asyncio.sleep(0)
        return {'value': row['id'] + 1, 'pid': os.getpid()}

    with RunContext.start(tmp_path / 'run') as run, _local_execution(workers=1, worker_mode='process'):
        rows = data.range(5).map(transform, concurrency=2).take_all(max_rows=5, max_bytes=256 << 10)
        graph = load_sealed_plan(run.directory, 'action-1')['graph']
        kernels = [node.kernel for node in graph.nodes if node.kind == 'transform']
        assert [kernel.kind for kernel in kernels] == ['MapOp']
        assert kernels[0].configuration['row_result'] == 'mapping'
    assert sorted(row['value'] for row in rows) == [1, 2, 3, 4, 5]
    assert all(row['pid'] != os.getpid() for row in rows)


def test_async_bound_map_returns_complete_row_or_explicit_projection():
    async def transform(value):
        await asyncio.sleep(0)
        return {'calculated': value + 1}

    with _local_execution(workers=1, worker_mode='process'):
        rows = data.range(3)
        assert rows.map(transform, inputs={'value': 'id'}).take(3) == [
            {'calculated': 1}, {'calculated': 2}, {'calculated': 3},
        ]
        assert rows.map(transform, inputs={'value': 'id'}, outputs={'calculated': 'value'}).take(3) == [
            {'id': 0, 'value': 1}, {'id': 1, 'value': 2}, {'id': 2, 'value': 3},
        ]


@pytest.mark.parametrize('result', [None, [{'id': 1}]])
def test_map_rejects_empty_or_expanding_values_even_with_stream_options(result):
    with pytest.raises(DataflowError, match='map callable must return a mapping row'), (
        _local_execution(workers=1, worker_mode='thread')
    ):
        data.range(1).map(lambda row: result, concurrency=1).take(1)


def test_async_thread_and_unbounded_synchronous_timeout_fail_during_declaration():
    async def transform(row):
        return row

    with pytest.raises(TypeError, match='synchronous callable'):
        data.range(1).map(transform, execution='thread')
    with pytest.raises(ValueError, match='asynchronous inline callable'):
        data.range(1).map(lambda row: row, hard_timeout=1)
