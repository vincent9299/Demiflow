"""Frozen control provenance composes with block metadata without public coercion."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
from dataclasses import replace
from types import MappingProxyType
import hashlib

import lance
import pyarrow as pa
import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow import Record, BlockPartition, thaw_record_value
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.dataflow import clone_record
from demiflow.execution.pipeline.run_context import RunContext
from _worker_event_fixtures import emit, events
from demiflow.lance import LanceWriteSpec
from record_consumer_fixtures import compiled_kernel


def record(position):
    return Record(record_id=hashlib.sha256(b'record').hexdigest(), source_position=position,
        inline={'business_tuple': (b'bytes', [1, 2]), 'negative_zero': -0.0},
        payload_ref=None, encoded_bytes=64, sequence=4)


def test_clone_thaws_only_validated_control_json_preserving_payload_types():
    original = record({'array': [1, {'nested': [2, 3]}],
        'dataflow_task': {'group': 'original-task', 'ordinal': 2}})
    block = BlockPartition(hashlib.sha256(b'block').hexdigest(), 1, 3)
    changed = clone_record(original, block_partition=block)
    assert changed.record_id == original.record_id and changed.sequence == 4
    assert changed.block_partition == block and original.block_partition is None
    from demiflow.execution.contracts.dataflow_codec import _thaw_json
    assert _thaw_json(changed.source_position) == {'array': [1, {'nested': [2, 3]}],
        'dataflow_task': {'group': 'original-task', 'ordinal': 2}}
    assert type(thaw_record_value(changed.inline)['business_tuple']) is tuple
    assert thaw_record_value(changed.inline) == thaw_record_value(original.inline)
    with pytest.raises(TypeError):
        changed.source_position['dataflow_task']['ordinal'] = 9


@pytest.mark.parametrize('bad', [(1, 2), b'raw', object(), MappingProxyType({'nested': 1})])
def test_public_constructor_and_external_clone_overrides_remain_strict(bad):
    with pytest.raises(DataflowError, match='finite Json'):
        record({'external': bad})
    with pytest.raises(DataflowError, match='finite Json'):
        clone_record(record({'valid': [1]}), source_position={'external': bad})
    with pytest.raises(DataflowError, match='validated Record'):
        clone_record({'not': 'a Record'})


def test_output_record_preserves_nested_json_array_positions():
    from demiflow.execution.kernels.dataflow import _output_record
    from test_runtime_v3_k import services
    original = record({'original': {'coordinates': [2, 4]}})
    result = _output_record(original.record_id, original.source_position,
        {'i': 1}, original.sequence, services())
    assert result.source_position == original.source_position


def test_actual_task_block_batch_sink_and_same_run_recovery(tmp_path):
    path = str(tmp_path / 'calls')
    output = tmp_path / 'result.lance'
    schema = pa.schema([('id', pa.int64()), ('value', pa.int64())])
    def before(row):
        emit(path, 'before', row=row['id'])
        return row
    def after(row):
        emit(path, 'after', row=row['id'])
        return {'id': row['id'], 'value': row['id'] + 10}
    def batch(table):
        emit(path, 'batch', rows=table.num_rows)
        assert table.schema.equals(schema)
        return table
    def build():
        return (data.range(7).map(before).repartition(num_blocks=3)
            .map(after).map_batches(batch, batch_size=2, batch_format='pyarrow'))
    class Interrupted(Exception):
        pass
    with pytest.raises(Interrupted):
        with RunContext.start(tmp_path / 'run') as run, _local_execution(batch_rows=3):
            ref = run.ref
            build().write(LanceWriteSpec(str(output), schema=schema, mode='create'), mode='create').run()
            commits = run.journal.execution_commits('action-1')
            assert commits[-1]['status'] == 'acked'
            raise Interrupted()
    before_events = events(path)
    assert sorted(event['row'] for event in before_events if event['event'] == 'before') == list(range(7))
    assert sorted(event['row'] for event in before_events if event['event'] == 'after') == list(range(7))
    with RunContext.resume(ref) as run, _local_execution(batch_rows=3):
        build().write(LanceWriteSpec(str(output), schema=schema, mode='create'), mode='create').run()
        assert run.journal.execution_commits('action-1') == commits
    assert events(path) == before_events
    dataset = lance.dataset(str(output))
    assert dataset.version == 1 and dataset.schema.equals(schema)
    assert sorted(dataset.to_table().to_pylist(), key=lambda row: row['id']) == [
        {'id': i, 'value': i + 10} for i in range(7)]


def test_native_cached_forwarding_keeps_provenance_but_clears_changed_row_schema(tmp_path):
    import time
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.execution.operator_bindings.dataflow_model_factory import CacheFactory
    calls = tmp_path / 'calls'
    def compute(number):
        assert number == 0.0
        with calls.open('a') as stream:
            stream.write('computed\n')
        return {'answer': 7, 'nested': [1, 2]}
    dataset = data.from_items([]).map(compute, inputs={'number':'negative_zero'}, execution='inline',
        cache={'cache_dir':tmp_path/'cache', 'version':'original-v1'})
    original = record({'coordinates': [1, 2], 'dataflow_task': {'group': 'g', 'ordinal': 3}})
    block = BlockPartition(hashlib.sha256(b'block').hexdigest(), 0, 2)
    original = clone_record(original, block_partition=block,
        schema_ref=ArtifactRef('a' * 64, 1, 'test-store', 'a' * 64, 'application/x-arrow'))
    with compiled_kernel(tmp_path, dataset) as (kernel, runtime, node):
        assert runtime.programs[node.occurrence_id].value.target is CacheFactory
        def invoke(record):
            output = list(kernel.push('main', record))
            deadline = time.monotonic() + 5
            while not output and time.monotonic() < deadline:
                output.extend(kernel.poll())
                time.sleep(.001)
            assert len(output) == 1
            return output[0]
        first = invoke(original)
        from demiflow.execution.contracts import state_codec
        def state():
            return state_codec.loads(kernel.snapshot(), max_bytes=runtime.bounds.max_state_bytes,
                                     occurrence=node.occurrence_id)['state']
        original_state = state()
        for output in (first, invoke(original)):
            assert output.source_position == original.source_position
            assert output.block_partition == original.block_partition
            assert output.record_id == original.record_id and output.sequence == original.sequence
            assert output.schema_ref is None
            assert thaw_record_value(output.inline) == {'answer': 7, 'nested': [1, 2]}
        # Detached consumer values cannot mutate the stored raw cached answer.
        thaw_record_value(first.inline)['nested'].append(99)
        assert thaw_record_value(invoke(original).inline)['nested'] == [1, 2]
        assert state() == original_state
    assert calls.read_text().splitlines() == ['computed']


def test_cached_typed_row_without_json_key_selection_refuses_before_business(tmp_path):
    calls = tmp_path / 'calls'
    def forbidden(row):
        calls.write_text('called')
        return row
    dataset = data.from_items([]).map(forbidden, execution='inline',
        cache={'cache_dir':tmp_path/'cache', 'version':'original-v1'})
    with compiled_kernel(tmp_path, dataset) as (kernel, runtime, node):
        with pytest.raises(TypeError, match='bytes.*JSON serializable'):
            list(kernel.push('main', record({'source':'original'})))
    assert not calls.exists()
