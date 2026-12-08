"""Fixed-width decoding keeps original row cursors, limits and native parents."""
from decimal import Decimal
import datetime

import lance
import pyarrow as pa
import pytest

from demiflow.data.sources import LanceSource
from demiflow.lance.model import LanceScanSpec
from demiflow.execution.contracts.dataflow import BufferRowRef
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.buffer_layout import layout_bytes
from demiflow.execution.sources import snapshots, arrow_payload
from demiflow.execution.sources.source_readers import capture_source_state, persist_source_state
from test_module_05_native_followthrough import fixture, register_opening, _close_source_openings
from test_runtime_v3_s import make_bounds
from test_operator_checkpoint_execution import operator_store_capability


def opened(tmp_path, table, *, batch_size=256, native_rows=None, **query):
    uri = str(tmp_path / 'source.lance')
    lance.write_dataset(table, uri)
    plan = LanceSource(LanceScanSpec(uri, version=1, batch_size=batch_size, **query))
    bounds = make_bounds(max_nodes=65536, max_row_bytes=4096, max_batch_bytes=8192)
    snapshot, split, services = fixture(plan, bounds=bounds)
    if native_rows is not None:
        services.constants = {'native_limits': {'batch_rows': native_rows}}
    reader = snapshots.open_source_reader(snapshot, split, cursor=None, services=services,
                                         register_opening=register_opening)
    return reader, snapshot, split, services


def observed_batches(monkeypatch):
    original, batches = arrow_payload.native_source_rows, []
    def record(batch, **kwargs):
        batches.append((batch.num_rows, batch.get_total_buffer_size()))
        return original(batch, **kwargs)
    monkeypatch.setattr(arrow_payload, 'native_source_rows', record)
    return batches


@pytest.mark.parametrize(('kind', 'values'), [
    (pa.int64(), [None, -4, 2**62]),
    (pa.bool_(), [None, True, False]),
    (pa.float64(), [None, -0.0, 0.125]),
    (pa.decimal128(10, 2), [None, Decimal('-2.50'), Decimal('4.25')]),
    (pa.timestamp('us'), [None, datetime.datetime(2026, 1, 1), datetime.datetime(2026, 2, 3)]),
    (pa.binary(128), [None, b'a' * 128, b'b' * 128]),
])
def test_fixed_scan_keeps_values_and_byte_bounded_parent(tmp_path, monkeypatch, kind, values):
    table = pa.table({'id': range(33), 'value': pa.array(values * 11, type=kind)})
    batches = observed_batches(monkeypatch)
    reader, _, _, services = opened(tmp_path, table)
    rows, layouts = [], []
    try:
        while True:
            poll = reader.next_record()
            if poll.status == 'eoi':
                break
            assert type(poll.record.inline) is BufferRowRef
            rows.append(dict(poll.record.inline))
            layouts.append(len(layout_bytes(poll.record.inline.block.layout)))
            reader.acknowledge_output()
    finally:
        reader.close()
    assert rows == table.to_pylist()
    assert max(count for count, _ in batches) > 2
    assert max(size for _, size in batches) <= services.bounds.max_batch_bytes
    assert max(layouts) <= 8192


@pytest.mark.parametrize(('batch_size', 'native_rows', 'expected_max'), [(1, None, 1), (7, None, 7), (256, 3, 3)])
def test_fixed_scan_retains_query_and_native_row_ceilings(
        tmp_path, monkeypatch, batch_size, native_rows, expected_max):
    batches = observed_batches(monkeypatch)
    reader, _, _, _ = opened(tmp_path, pa.table({'id': range(17)}),
                            batch_size=batch_size, native_rows=native_rows)
    actual = []
    try:
        while True:
            poll = reader.next_record()
            if poll.status == 'eoi':
                break
            actual.append(dict(poll.record.inline))
            reader.acknowledge_output()
    finally:
        reader.close()
    assert actual == [{'id': i} for i in range(17)]
    assert max(count for count, _ in batches) == expected_max


@pytest.mark.parametrize(('columns', 'projection', 'widened'), [
    ((), (), False), (('id',), (), True), ((), (('id', 'id + 1'),), False),
])
def test_only_fixed_physical_projection_changes_scan_batching(tmp_path, monkeypatch, columns, projection, widened):
    table = pa.table({'id': range(17), 'text': ['original'] * 17})
    batches = observed_batches(monkeypatch)
    reader, _, _, _ = opened(tmp_path, table, columns=columns, projection=projection)
    actual = []
    try:
        while True:
            poll = reader.next_record()
            if poll.status == 'eoi':
                break
            actual.append(dict(poll.record.inline))
            reader.acknowledge_output()
    finally:
        reader.close()
    expected = ([{'id': i + 1} for i in range(17)] if projection else
                table.select(columns).to_pylist() if columns else table.to_pylist())
    assert actual == expected
    assert (max(count for count, _ in batches) > 2) is widened


def test_pending_row_and_confirmed_prefix_restore_inside_wider_batch(tmp_path, monkeypatch):
    table = pa.table({'id': range(40), 'value': [None if i % 3 == 0 else i for i in range(40)]})
    batches = observed_batches(monkeypatch)
    reader, snapshot, split, services = opened(tmp_path, table)
    first = []
    for index in range(3):
        first.append(reader.next_record().record)
        if index < 2:
            reader.acknowledge_output()
    assert batches[0][0] > 3
    before = services.store.puts
    capture = capture_source_state(reader, bounds=services.bounds)
    assert services.store.puts == before  # capture stays in memory
    cursor, building, ready = persist_source_state(capture, store=services.store, bounds=services.bounds)
    assert building is None and ready == ()
    assert cursor.offset['row_offset'] == 3 and cursor.next_sequence == 3
    assert not cursor.end_of_input
    reader.close()
    restored = snapshots.open_source_reader(snapshot, split, cursor=cursor, services=services,
                                            register_opening=register_opening)
    tail = []
    try:
        while True:
            poll = restored.next_record()
            if poll.status == 'eoi':
                break
            tail.append(poll.record)
            restored.acknowledge_output()
    finally:
        restored.close()
    assert [dict(record.inline) for record in tail] == table.slice(2).to_pylist()
    assert tail[0].record_id == first[-1].record_id
    assert [record.sequence for record in tail] == list(range(2, 40))


def test_fixed_filter_and_limit_keep_the_original_selected_rows(tmp_path, monkeypatch):
    batches = observed_batches(monkeypatch)
    reader, _, _, _ = opened(tmp_path, pa.table({'id': range(40)}), filter='id >= 7', limit=19)
    actual = []
    try:
        while True:
            poll = reader.next_record()
            if poll.status == 'eoi':
                break
            actual.append(dict(poll.record.inline))
            reader.acknowledge_output()
    finally:
        reader.close()
    assert actual == [{'id': i} for i in range(7, 26)]
    assert max(count for count, _ in batches) > 2


def test_wider_decoder_still_checks_complete_physical_parent(tmp_path, monkeypatch):
    from demiflow.lance import read
    reader, _, _, _ = opened(tmp_path, pa.table({'id': [1, 2]}))
    parent = pa.record_batch({'id': range(2048)})
    monkeypatch.setattr(read, '_iter_scan', lambda *a, **k: iter((parent.slice(0, 1),)))
    try:
        with pytest.raises(DataflowError, match='decoded backing'):
            reader.next_record()
        assert reader._next_sequence == 0
    finally:
        reader.close()


@pytest.mark.parametrize('default_resources', [False, True])
def test_wider_fixed_scan_cold_recovery_reuses_paid_results(
        tmp_path, monkeypatch, operator_store_capability, default_resources):
    from test_operator_checkpoint_file_sources import test_native_file_cold_resume_reuses_confirmed_paid_rows
    test_native_file_cold_resume_reuses_confirmed_paid_rows(
        tmp_path, monkeypatch, None, 'lance', default_resources, fixed_width=True)
