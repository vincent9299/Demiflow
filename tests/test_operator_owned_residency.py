"""Repeated frame admission cannot rescan unchanged kernel-owned data or hide task mutations."""
import pytest
from demiflow import data
from demiflow.execution.contracts import record_codec
from demiflow.execution.contracts.dataflow import thaw_record_value
from record_consumer_fixtures import compiled_kernel
from test_runtime_v3_record_frame_budget import _record


def test_pending_fixed_batch_holds_original_bytes_until_real_flush(tmp_path, monkeypatch):
    dataset = data.from_items([]).map_batches(lambda rows: rows, batch_size=4)
    with compiled_kernel(tmp_path, dataset) as (kernel, runtime, node):
        first, second = _record({'value': 'one'}), _record({'value': 'two'})
        assert list(kernel.push('main', first)) == []
        expected = record_codec.retained_record_bytes(first, runtime.bounds)
        with monkeypatch.context() as patch:
            patch.setattr(record_codec, 'retained_record_bytes', lambda *a: pytest.fail('unchanged batch rescanned'))
            assert [kernel.retained_resident_bytes for _ in range(20)] == [expected] * 20
        assert list(kernel.push('main', second)) == []
        expected += record_codec.retained_record_bytes(second, runtime.bounds)
        assert kernel.retained_resident_bytes == expected
        image = kernel.snapshot()
        # Restored state rebuilds its local projection; no checkpoint counter is trusted.
        from demiflow.execution.kernels.operator import IMAGE_MEDIA_TYPE
        ref = runtime.store.put([image], max_bytes=len(image), media_type=IMAGE_MEDIA_TYPE)
        kernel.restore(ref)
        # Deserialization may compact Python shells; measure the restored
        # objects, never require the old process's allocation shape.
        expected = sum(record_codec.retained_record_bytes(r, runtime.bounds) for r in kernel._batch)
        assert kernel.retained_resident_bytes == expected
        rows = [thaw_record_value(r.inline) for r in kernel.finish('main')]
        assert rows == [{'value': 'one'}, {'value': 'two'}]
        assert kernel.retained_resident_bytes == 0


def test_group_measurement_changes_only_with_owned_mutation(tmp_path, monkeypatch):
    dataset = data.from_items([]).group_batches('key', max_rows=4, flush_interval=60,
                                               chunk_bytes=8192, buffer_bytes=16384)
    with compiled_kernel(tmp_path, dataset) as (kernel, runtime, node):
        for row in ({'key': 'a', 'value': 'one'}, {'key': 'b', 'value': 'two'}):
            assert list(kernel.push('main', _record(row))) == []
        expected = record_codec.metadata_bytes((kernel._groups, kernel._group_materials,
                                                kernel._group_base, kernel._group_bytes))
        assert kernel.retained_resident_bytes == expected
        with monkeypatch.context() as patch:
            patch.setattr(record_codec, 'metadata_bytes', lambda *a: pytest.fail('unchanged groups rescanned'))
            assert [kernel.retained_resident_bytes for _ in range(20)] == [expected] * 20
        assert list(kernel.push('main', _record({'key': 'a', 'value': 'three'}))) == []
        expected = record_codec.metadata_bytes((kernel._groups, kernel._group_materials,
                                                kernel._group_base, kernel._group_bytes))
        assert kernel.retained_resident_bytes == expected
        image = kernel.snapshot()
        from demiflow.execution.kernels.operator import IMAGE_MEDIA_TYPE
        ref = runtime.store.put([image], max_bytes=len(image), media_type=IMAGE_MEDIA_TYPE)
        kernel.restore(ref)
        expected = record_codec.metadata_bytes((kernel._groups, kernel._group_materials,
                                                kernel._group_base, kernel._group_bytes))
        assert kernel.retained_resident_bytes == expected
        result = [thaw_record_value(r.inline) for r in kernel.finish('main')]
        assert sorted(r['value'] for group in result for r in group['items']) == ['one', 'three', 'two']
        assert kernel.retained_resident_bytes == 0


def test_arbitrary_task_state_is_still_measured_every_read(tmp_path, monkeypatch):
    with compiled_kernel(tmp_path, data.from_items([]).map(lambda row: row)) as (kernel, runtime, node):
        mutable = {'bytes': 100}
        monkeypatch.setattr(kernel, '_measured_task', True)
        monkeypatch.setattr(kernel, '_task_state_bytes', lambda: mutable['bytes'])
        assert kernel.retained_resident_bytes == 100
        mutable['bytes'] = 700
        assert kernel.retained_resident_bytes == 700
