"""The existing native transport carries original terminal Arrow row identities."""
import pyarrow as pa

from demiflow.execution.outputs.arrow_rows import pack_result
from demiflow.execution.worker.arrow_output import native_arrow_records
from demiflow.execution.contracts.dataflow import BufferRowRef, thaw_record_value
from demiflow.execution.contracts.record_codec import _encode_payload
from demiflow.execution.contracts.recovery_contract import identity
from test_runtime_v3_c import bounds, aref


def test_native_arrow_output_preserves_original_packed_positions_and_backing():
    batch = pa.record_batch([pa.array([1, None, 3]), pa.array(['a', 'b', 'c'])], names=['k', 'body'])
    positions = pa.record_batch([pa.array([0, 0, 1]), pa.array([2, 3, 0]), pa.array([2, 3, 9])],
        names=['fragment_id', 'row_offset', 'row_id'])
    limits = bounds(max_row_bytes=65536, max_batch_bytes=2 << 20)
    packed = pack_result(batch, positions, source_id='source', split_id='split', version=4,
        occurrence='operator', sequence=8, bounds=limits)
    admitted = []
    rows = native_arrow_records(packed, schema_ref=aref(), bounds=limits, admit=admitted.append)
    assert admitted and len(rows) == 3
    for index, record in enumerate(rows):
        assert type(record.inline) is BufferRowRef and record.inline.block.owner is packed
        value = batch.slice(index, 1).to_pylist()[0]
        assert thaw_record_value(record.inline) == value
        position = positions.slice(index, 1).to_pylist()[0] | {'version': 4}
        assert record.source_position == position and record.sequence == 8 + index
        assert record.record_id == identity(['operator', identity(['source', 'split', position])])
        assert record.encoded_bytes == len(_encode_payload(value, max_bytes=limits.max_row_bytes))
    original = {buf.address for column in batch.columns for buf in column.buffers() if buf is not None}
    views = {pa.py_buffer(view).address for view in rows[0].inline.block.buffers}
    assert original <= views


def test_real_fixed_key_output_uses_original_native_delivery(tmp_path, monkeypatch):
    from test_runtime_v3_exclude_keys import test_fixed_native_key_exclusion_admits_wide_reads_only_for_survivors
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    publish = WorkerGraphRunner._publish_records
    seen = []
    def observed(runner, records, **options):
        if options['spec'] is None and any(type(record.inline) is BufferRowRef for record in records):
            seen.append(tuple(record.record_id for record in records))
        return publish(runner, records, **options)
    monkeypatch.setattr(WorkerGraphRunner, '_publish_records', observed)
    test_fixed_native_key_exclusion_admits_wide_reads_only_for_survivors(tmp_path, monkeypatch)
    assert seen
