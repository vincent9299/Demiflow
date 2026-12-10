"""A019 · formatted take bounds the preview and shapes the batch."""
from demiflow.data.dataset import Dataset

from demiflow import data
from demiflow.execution.executors.local import LocalDatasetExecutor
from _runtime_v3_executor_scope import observed_source


def _plain():
    return data.from_items([{"id": i} for i in range(5)]).map(lambda r: r)


def _stream():
    return data.from_items([{"id": i} for i in range(5)]).map(
        lambda r: r, execution="thread", concurrency=2)


def test_plain_take_batch_returns_prefix():
    ex = LocalDatasetExecutor()
    ds = _plain()
    batch = Dataset(ds._source, ds._plan, ex).take(3, format='pyarrow')
    assert [r["id"] for r in batch.to_pylist()] == [0, 1, 2]


def test_streaming_take_batch_returns_prefix():
    ex = LocalDatasetExecutor()
    ds = _stream()
    batch = Dataset(ds._source, ds._plan, ex).take(2, format='pyarrow')
    assert sorted(r["id"] for r in batch.to_pylist()) == [0, 1]


def test_formatted_take_zero_returns_without_source_read(tmp_path):
    ex = LocalDatasetExecutor()
    ds = _plain()
    source, marker = observed_source(tmp_path)
    assert Dataset(source, ds._plan, ex).take(0, format='pyarrow').num_rows == 0
    assert not marker.exists()
