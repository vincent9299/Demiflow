"""Cumulative invocation limits survive multiple asynchronous output saves."""
import json
from dataclasses import replace
from pathlib import Path

import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import frozen_payload_memory_bound, _typed_shape
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
from test_operator_checkpoint_execution import operator_store_capability
from test_operator_checkpoint_output import buffer, stream
from test_runtime_v3_d import make_record
from test_runtime_v3_x import make_bounds


def test_expanding_window_uses_both_original_limits_and_refuses_unbounded_bytes():
    from demiflow.execution.kernels.operator_image_budget import expanding_invocation_output
    from test_runtime_v3_c import make
    spec = make('KernelSpec', kind='FlatMapOp', output_bound_bytes=1800)
    bounds = replace(make_bounds(), max_output_rows=200000)
    assert expanding_invocation_output(spec, bounds=bounds) == (100, 1800)
    assert expanding_invocation_output(spec, bounds=replace(bounds, max_output_rows=7)) == (7, 1800)
    with pytest.raises(DataflowError, match='original cumulative output byte bound'):
        expanding_invocation_output(replace(spec, output_bound_bytes=0), bounds=bounds)


def test_payload_full_buffer_preserves_positions_until_original_save_acceptance():
    bounds = make_bounds()
    live = buffer(bounds, max_rows=8)
    record = make_record(7, {'v': 'escaped \\" value'}, bounds)
    live.limits = dict(output_streams=1, output_payload_bytes=2 * record.encoded_bytes)
    try:
        live.append(record, streams=[stream('p0')])
        live.append(record, streams=[stream('p0')])
        with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
            live.append(record, streams=[stream('p0')])
        assert live.next_positions == {'out': 2}
        assert len(live.rows) == 2 and live.needs_save
        frozen = live.capture()
        live.accept(frozen)
        try:
            assert live.payload_bytes == 0
            from demiflow.execution.contracts.operator_checkpoint import operator_stream_id
            route = stream('p0')
            assert live.append(record, streams=[route]) == (2, ((operator_stream_id(route), 2),))
        finally:
            frozen.close()
    finally:
        live.close()


@pytest.mark.parametrize('sizes', [(18,) * 64, (18, 1024, 4096), (18, 16300, 18)])
def test_bundle_counts_every_shell_but_pools_only_encoded_payload(sizes):
    from demiflow.execution.contracts.buffer_layout import frozen_row_layout_bound
    bounds = make_bounds()
    values = [frozen_payload_memory_bound(size) for size in sizes]
    combined = frozen_payload_memory_bound(sum(sizes), record_count=len(sizes))
    assert all(bound >= sum(value[index] for value in values) for index, bound in enumerate(combined))
    metadata = dict(record_id='f' * 64, source_position={'index': 2**63 - 1}, sequence=2**63 - 1,
        encoded_bytes=2**63 - 1, schema_ref=None, block_partition=None, material_refs=[])
    layouts = [frozen_row_layout_bound(size, record_metadata=metadata, backing_bytes=size, bounds=bounds)
               for size in sizes]
    layout = frozen_row_layout_bound(sum(sizes), record_count=len(sizes), record_metadata=metadata,
        backing_bytes=sum(sizes), bounds=bounds)
    for field in ('encoded_bytes', 'metadata_bytes', 'backing_bytes'):
        assert getattr(layout, field) >= sum(getattr(item, field) for item in layouts)


def test_frame_pool_keeps_per_row_provenance_and_never_discounts_saturated_lines():
    from demiflow.execution.contracts.record_codec import frame_storage_bound, line_limit
    from demiflow.execution.worker.checkpoint_budget import checkpoint_output_frame_bytes
    bounds = replace(make_bounds(), max_row_bytes=16384)
    sizes = (18, 43, 94, 500)
    row = frame_storage_bound(1, bounds.max_row_bytes, bounds=bounds,
        metadata_bytes=2048, outer_metadata_bytes=200)
    projected = checkpoint_output_frame_bytes(row_frame_bytes=row, rows=len(sizes),
        payload_bytes=sum(sizes), bounds=bounds)
    assert projected == sum(frame_storage_bound(1, size, bounds=bounds,
        metadata_bytes=2048, outer_metadata_bytes=200) for size in sizes)
    assert checkpoint_output_frame_bytes(row_frame_bytes=line_limit(bounds), rows=len(sizes),
        payload_bytes=sum(sizes), bounds=bounds) == len(sizes) * line_limit(bounds)


@pytest.mark.parametrize('worker_mode', ['thread', 'process'])
def test_expanding_iterator_cold_resume_keeps_confirmed_original_results(
        tmp_path, monkeypatch, operator_store_capability, worker_mode):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    from demiflow.execution.contracts.operator_checkpoint_spec import PAYLOAD_SCHEMA
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    audit = str(tmp_path / 'calls.jsonl')
    def expand(row):
        import secrets
        salt = secrets.randbelow(10)
        with open(audit, 'a') as output:
            output.write(json.dumps([row['id'], salt]) + '\n')
        for child in range(320):
            yield {'v': child + salt}
    # The entire invocation is legal, while exceeding the former 8*32 rows.
    assert sum(_typed_shape({'v': child + 9}, 16384, need='encoded')[0]
               for child in range(320)) < 16384
    original, confirmed = dataflow.DataflowExecution._pump_once, []
    def interrupt(execution, **kwargs):
        result = original(execution, **kwargs)
        with execution._action.context.journal._connection() as db:
            heads = db.execute("SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL "
                "AND (json_extract(head,'$.state_refs.kernel') IS NOT NULL OR json_extract(head,'$.kernel') IS NOT NULL) "
                "AND json_extract(head,'$.inputs[0].completed[0][1]')>0 "
                "AND json_extract(head,'$.completion') IS NULL").fetchall()
        if heads:
            confirmed.extend(json.loads(head)['inputs'][0]['completed'] for head, in heads)
            raise RuntimeError('interrupt after complete expanding invocation')
        return result
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
    execution = ExecutionConfig(workers=1, partitions=1, worker_mode=worker_mode)
    with pytest.raises(RuntimeError, match='interrupt after complete expanding invocation'):
        with RunContext.start(tmp_path / 'run', limits={
                'memory_bytes': 1536 << 20, 'max_scratch_bytes': 512 << 20,
                'max_state_bytes': 1 << 20, 'max_control_bytes': 16 << 20,
                'max_row_bytes': 16384, 'max_batch_bytes': 32768, 'timeout_s': 60,
                'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192},
                execution=execution) as run:
            reference = run.ref
            data.range(3).flat_map(expand, concurrency=1).take_all(max_rows=1000, max_bytes=1 << 20)
    assert confirmed
    before = [json.loads(line) for line in Path(audit).read_text().splitlines()]
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', original)
    with RunContext.resume(reference, execution=execution):
        result = data.range(3).flat_map(expand, concurrency=1).take_all(max_rows=1000, max_bytes=1 << 20)
    after = [json.loads(line) for line in Path(audit).read_text().splitlines()]
    assert len(result) == 960
    for start, end in confirmed[0]:
        for parent in range(start, end):
            original_call, = [call for call in before if call[0] == parent]
            assert [call for call in after if call[0] == parent] == [original_call]
            assert result[parent * 320:(parent + 1) * 320] == [
                {'v': child + original_call[1]} for child in range(320)]
    sealed = load_execution_plan(tmp_path / 'run', 'action-1', purpose='confirmed_results')
    spec = sealed['physical'].operator_checkpoint
    assert spec['schema'] == PAYLOAD_SCHEMA
    assert all(unit['limits']['row_payload_bytes'] == 0 for unit in spec['units'].values())
    unit = next(spec['units'][node.occurrence_id] for node in sealed['graph'].nodes
                if node.kernel.kind == 'FlatMapOp')
    assert unit['limits']['output_segments'] > 8
    assert unit['limits']['output_payload_bytes'] == 16384
