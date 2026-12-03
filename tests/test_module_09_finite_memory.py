"""Finite-input windows divide the original grant, including recovery owners."""
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow import InputPort
from test_runtime_v3_k import spec as make_spec
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.kernels.operator import finite_spool_windows
from demiflow.planning.dataflow_policy import resolve_runtime_policy


def test_all_ports_and_recovery_owners_share_one_original_finite_memory_grant():
    bounds = resolve_runtime_policy({}, {}, provider='local')[1]
    spec = make_spec('join', {}, inputs=(
        InputPort('left', 'finite_complete', 'none', None), InputPort('right', 'finite_complete', 'none', None)))
    original = 64 * 1024
    result = finite_spool_windows(spec, bounds=bounds, memory_bytes=original)
    assert 0 < result['port_bytes'] < original
    assert (2 * result['port_bytes'] + result['recovery_input_bytes'] + result['recovery_output_bytes']
            + result['codec_bytes'] + result['execution_bytes']) <= original
    with pytest.raises(TypeError):
        result['port_bytes'] = original
    narrow = finite_spool_windows(spec, bounds=replace(bounds, max_resident_bytes=1024), memory_bytes=original)
    assert all(narrow[name] < result[name] for name in result)


def test_finite_window_rejects_unusable_or_non_original_grant_before_allocation():
    bounds = resolve_runtime_policy({}, {}, provider='local')[1]
    spec = make_spec('RepartitionOp', {}, inputs=(InputPort('main', 'finite_complete', 'none', None),))
    for value in (True, 0, -1, 2**63):
        with pytest.raises(DataflowError, match='INVALID_CONTRACT'):
            finite_spool_windows(spec, bounds=bounds, memory_bytes=value)
    with pytest.raises(DataflowError, match='RESOURCE_INFEASIBLE'):
        finite_spool_windows(spec, bounds=bounds, memory_bytes=2)
