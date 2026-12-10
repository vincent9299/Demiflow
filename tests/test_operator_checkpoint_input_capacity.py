"""Local credit relies on full producer holdings, never a native slice size."""
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.operator_checkpoint_spec import operator_input_capacity
from test_runtime_v3_w import kernel


def test_input_bound_preserves_output_state_and_concurrency_and_does_not_grant_memory():
    original = replace(kernel(state='auto_json'), configuration=dict(
        codec_min_bytes=3 << 20, call_input_min_bytes=1 << 20,
        call_output_min_bytes=1 << 20, concurrency=4, node_concurrency=4))
    actual = operator_input_capacity(original, {'input_resident_bytes': 65536})
    assert actual.configuration['call_input_min_bytes'] == 65536
    assert actual.configuration['codec_min_bytes'] == (2 << 20) + 65536
    assert actual.profile == original.profile and actual.state == original.state
    for name in ('call_output_min_bytes', 'concurrency', 'node_concurrency'):
        assert actual.configuration[name] == original.configuration[name]
    assert original.configuration['call_input_min_bytes'] == 1 << 20
    assert operator_input_capacity(original, {}) is original
    assert operator_input_capacity(original, {'input_resident_bytes': 0}) is original
    for invalid in (-1, True, (1 << 20) + 1):
        with pytest.raises(DataflowError, match='original default call credit'):
            operator_input_capacity(original, {'input_resident_bytes': invalid})
    with pytest.raises(DataflowError, match='original default call credit'):
        operator_input_capacity(kernel(), {'input_resident_bytes': 65536})


def test_small_native_row_cannot_cross_output_window_with_a_large_retained_parent():
    from demiflow.execution.contracts.dataflow import BufferRowRef, describe_buffer_block, clone_record
    from demiflow.execution.worker.operator_output import OperatorOutputBuffer
    from test_runtime_v3_k import rec
    from test_runtime_v3_x import make_bounds
    from test_operator_checkpoint_output import stream
    bounds = make_bounds()
    tiny, large = rec({'body': b'x'}), rec({'body': b'y' * 30000}, sequence=1)
    block = describe_buffer_block((tiny, large), bounds=bounds)
    record = clone_record(tiny, inline=BufferRowRef(block, 0))
    assert record.encoded_bytes < 4096 < block.resident_bytes
    output = OperatorOutputBuffer(unit_id='a' * 64, bounds=bounds, memory_bytes=4096,
        max_rows=1, frame_call=lambda function, *args, **kwargs: function(*args, **kwargs))
    try:
        with pytest.raises(DataflowError, match='independent save window'):
            output.append(record, streams=[stream('p0')])
        assert not output.rows and not output.next_positions and not output.holding.blocks
    finally:
        output.close()


def test_limit_small_business_window_passes_original_large_native_parent_without_codec(monkeypatch):
    from types import SimpleNamespace
    from demiflow.data.plan import LimitOp
    from demiflow.planning.dataflow_budget import codec_window, default_profile
    from demiflow.execution.contracts.dataflow import BufferRowRef, describe_buffer_block, clone_record
    from demiflow.execution.kernels import dataflow
    from demiflow.execution.kernels.operator_image_budget import operator_image_memory
    from test_runtime_v3_k import rec, spec, InputPort
    from test_runtime_v3_x import make_bounds
    bounds = make_bounds()
    operation = LimitOp(1)
    declaration = spec('LimitOp', {'limit': 1}, [InputPort('main', 'incremental')],
        profile=default_profile(operation, bounds=bounds))
    window = codec_window(declaration, operation, bounds)
    assert window.minimum == 65536
    image = operator_image_memory(declaration, occurrence_id='f' * 128, partition_id='f' * 128,
        bounds=bounds, record_bytes=bounds.max_row_bytes, record_memory_bytes=bounds.max_resident_bytes)
    assert image.workspace_bytes < window.minimum
    small, large = rec({'body': b'x'}), rec({'body': b'y' * 300000}, sequence=1)
    block = describe_buffer_block((small, large), bounds=bounds)
    record = clone_record(small, inline=BufferRowRef(block, 0))
    assert block.resident_bytes > window.minimum
    def forbidden(*args, **kwargs):
        raise AssertionError('Limit copied or decoded its original input')
    monkeypatch.setattr(dataflow, '_materialize_row', forbidden)
    monkeypatch.setattr(dataflow, '_output_record', forbidden)
    result = list(dataflow.invoke_unary(declaration, record, instance=None,
        services=SimpleNamespace(check_stop=lambda: None)))
    assert len(result) == 1 and result[0] is record


def test_range_floor_covers_maximum_scalar_and_preserves_other_source_and_sealed_grants():
    from demiflow.planning.dataflow_budget import codec_window, default_profile
    from demiflow.execution.contracts.record_codec import _typed_shape, admit_row_copies
    from test_runtime_v3_k import spec
    from test_runtime_v3_x import make_bounds
    bounds = make_bounds()
    original = spec('range', {'count': 2**63 - 1}, [],
        profile=default_profile(None, bounds=bounds))
    window = codec_window(original, None, bounds)
    assert window.minimum == 65536
    row = {'id': 2**63 - 2}
    admit_row_copies(row, bounds, resident_bytes=window.minimum)
    assert 2 * _typed_shape(row, bounds.max_row_bytes)[1] < window.minimum
    unknown = replace(original, kind='items', configuration={})
    assert codec_window(unknown, None, bounds).minimum > window.minimum
    sealed = replace(original, configuration={**original.configuration, 'codec_min_bytes': 1 << 20})
    assert codec_window(sealed, None, bounds).minimum == 1 << 20
    explicit = replace(original, profile=replace(original.profile,
        requests={**original.profile.requests, 'memory_bytes': 128 << 20}))
    assert codec_window(explicit, None, bounds) is None
