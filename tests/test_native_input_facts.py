"""Only an actual non-materializing kernel grants the shared-input proof."""
from dataclasses import replace
from types import SimpleNamespace

import numpy as np
import pytest

from demiflow.data.plan import LimitOp, SelectColumnsOp
from demiflow.execution.compiler_support.dataflow_native import native_input_workspace_bound
from demiflow.execution.contracts.buffer_layout import FrozenRowLayoutBound
from demiflow.execution.contracts.dataflow import (
    Record, describe_buffer_block, restore_buffer_block, thaw_json,
)
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.kernels.dataflow import invoke_unary
from demiflow.planning.dataflow_compile import compile_kernel_spec
from demiflow.planning.dataflow_policy import resolve_runtime_policy


BOUNDS = resolve_runtime_policy({}, {}, provider='local')[1]
LAYOUT = FrozenRowLayoutBound(4096, 8192, 1 << 20)


def compiled(operation):
    return compile_kernel_spec(operation, program_ref=None, bounds=BOUNDS)


def test_limit_preserves_original_native_record_owner_without_payload_access(monkeypatch):
    spec = compiled(LimitOp(1))
    assert spec.configuration['execution_contract']['native_input'] == 'preserve_backing'
    assert native_input_workspace_bound(spec, LAYOUT, bounds=BOUNDS) == 0
    original = Record('a' * 64, {'source': 's', 'position': 0}, None,
                      {'array': np.arange(128)}, 2048, 0)
    block = describe_buffer_block((original,), bounds=BOUNDS)
    owner = object()
    native, = restore_buffer_block(block.layout, block.buffers, owner=owner, bounds=BOUNDS)
    from demiflow.execution.kernels import dataflow
    def forbidden(*args, **kwargs):
        raise AssertionError('native input was materialized')
    monkeypatch.setattr(dataflow, '_materialize_row', forbidden)
    monkeypatch.setattr(dataflow, '_measured_input', forbidden)
    stopped = []
    result, = invoke_unary(spec, native, instance=None,
                          services=SimpleNamespace(check_stop=lambda: stopped.append(True)))
    assert stopped and result is native and result.inline.block.owner is owner


def test_materializing_projection_has_no_view_proof_and_cannot_forge_one():
    projection = compiled(SelectColumnsOp(('array',)))
    assert native_input_workspace_bound(projection, LAYOUT, bounds=BOUNDS) is None
    config = thaw_json(projection.configuration)
    config['execution_contract']['native_input'] = 'preserve_backing'
    with pytest.raises(DataflowError, match='native input'):
        replace(projection, configuration=config)


def test_absent_historical_fact_and_invalid_layout_grant_no_discount():
    spec = compiled(LimitOp(1))
    config = thaw_json(spec.configuration)
    config['execution_contract'].pop('native_input')
    assert native_input_workspace_bound(replace(spec, configuration=config), LAYOUT, bounds=BOUNDS) is None
    for invalid in (None, replace(LAYOUT, backing_bytes=True), replace(LAYOUT, metadata_bytes=-1)):
        with pytest.raises(DataflowError, match='finite layout bound'):
            native_input_workspace_bound(spec, invalid, bounds=BOUNDS)
