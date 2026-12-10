"""The action facade consumes provenance authenticated by the original run."""
from pathlib import Path
from types import SimpleNamespace

import pytest

import demiflow
from demiflow.execution.executors.dataflow_api import action_execution_inputs
from demiflow.execution.executors.local import LocalDatasetExecutor
from demiflow.execution.pipeline.run_context import ExecutionConfig


@pytest.mark.parametrize('inherited', [False, True])
def test_native_configuration_preserves_run_authenticated_provenance(inherited):
    assert Path(demiflow.__file__).resolve().is_relative_to(Path(__file__).resolve().parents[1])
    configuration = ExecutionConfig(native_resources={'max_row_bytes': 65536})
    run = SimpleNamespace(execution=configuration, native_resources_inherited=inherited,
                          limits={}, explicit_limits=frozenset(), worker_host_ref=None)
    inputs = action_execution_inputs(LocalDatasetExecutor(), run)
    assert inputs.native_resources == dict(configuration.native_resources)
    assert inputs.native_resources_inherited is inherited
    with pytest.raises(TypeError, match='native_resources_inherited'):
        ExecutionConfig(native_resources={'max_row_bytes': 65536}, native_resources_inherited=True)
