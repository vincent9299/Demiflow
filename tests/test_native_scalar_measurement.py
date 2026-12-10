"""Native scalar measurement preserves exact codec bytes and structure limits."""
from datetime import date, datetime, time, timedelta
from decimal import Decimal

import pyarrow as pa
import pytest

from demiflow.execution.contracts import buffer_layout, record_codec as codec
from demiflow.execution.contracts.dataflow import Record
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.arrow_output import _native_batch_records
from test_runtime_v3_s import make_bounds


def batches():
    return (
        pa.record_batch({'id': [1, None, -32], 'text': ['汉"\t\x00', None, ''],
                         'bytes': [b'abc', b'\x91' * 80, None]}),
        pa.record_batch({'decimal': pa.array([Decimal('1.20'), None, Decimal('-3.40')],
                                             type=pa.decimal128(8, 2)), 'float': [1.2, -0.0, None]}),
        pa.record_batch({'date': [date(2020, 1, 1), None, date(2020, 2, 1)],
                         'time': [time(1, 2), None, time(2, 3)],
                         'timestamp': [datetime(2020, 1, 1), None, datetime(2021, 1, 1)],
                         'duration': [timedelta(seconds=1), None, timedelta(days=2)]}),
        pa.record_batch({'nested': pa.array([{'word': 'a', 'values': [1, None, 3]},
                                            None, {'word': '汉', 'values': []}]),
                         'xs': pa.array([[{'v': 1}], None, [{'v': 2}, {'v': None}]])}),
        pa.record_batch({'large': pa.array(['abc', None, '汉'], type=pa.large_string()),
                         'fixed': pa.array([b'ab', None, b'cd'], type=pa.binary(2)),
                         'list': pa.array([[1, 2], None, []], type=pa.large_list(pa.int32()))}),
    )


@pytest.mark.parametrize('number', range(5))
@pytest.mark.parametrize('sliced', [False, True])
def test_native_scalar_sizes_match_original_encoding_without_temporary_batch(number, sliced, monkeypatch):
    batch = batches()[number]
    if sliced:
        batch = batch.slice(1, 2)
    bounds = make_bounds(max_resident_bytes=8 << 20, max_row_bytes=65536)
    records = _native_batch_records(batch, owner=batch, bounds=bounds, admit=lambda _: None,
        make_record=lambda i, row, size: Record(str(i) * 64, {}, None, row, size, i))
    if records is None:
        # Sliced structs retain their existing typed-row fallback.
        assert sliced and number == 3
        return
    expected = [len(codec._encode_payload(dict(record.inline), max_bytes=bounds.max_row_bytes))
                for record in records]
    def no_batch(*args, **kwargs):
        pytest.fail('scalar measurement constructed an intermediate Arrow batch')
    monkeypatch.setattr(pa, 'record_batch', no_batch)
    for record, size in zip(records, expected):
        assert buffer_layout.native_row_shape(record.inline, bounds.max_row_bytes)[0] == size
        with pytest.raises(DataflowError) as error:
            buffer_layout.native_row_shape(record.inline, size - 1)
        assert error.value.code == 'BUDGET_EXCEEDED'


def test_mapped_fields_share_original_structure_budget(monkeypatch):
    batch = pa.record_batch({'items': [[1, 2]], 'tail': [3]})
    monkeypatch.setattr(codec, '_MAX_NODES', 4)
    assert codec._mapped_value_size(batch.column(0)[0], 65536) > 0
    with pytest.raises(DataflowError, match='depth/node budget'):
        codec.mapped_row_bytes(batch, 0, 65536)
    monkeypatch.setattr(codec, '_MAX_NODES', 65536)
    monkeypatch.setattr(codec, '_MAX_DEPTH', 1)
    with pytest.raises(DataflowError, match='depth/node budget'):
        codec._mapped_value_size(batch.column(0)[0], 65536)
