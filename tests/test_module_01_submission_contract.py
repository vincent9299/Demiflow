"""Submission facts stay identical across passive and admitted action views."""
import json
from pathlib import Path
from types import SimpleNamespace

import demiflow
import pyarrow as pa
import pytest

from demiflow import data
from demiflow.data.runtime_contract import RuntimeContractError
from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileAction, CompileInputs
from demiflow.execution.contracts.dataflow import ActionRequest
from demiflow.execution.contracts.dataflow_codec import encode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.managed_native import submission_contract, validate_native_submission
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.lance.model import LanceWriteSpec
from demiflow.planning.dataflow_compile import lower_action
from demiflow.planning.dataflow_policy import DEFAULT_LIMITS, resolve_runtime_policy


@pytest.fixture
def original(tmp_path, monkeypatch):
    assert Path(demiflow.__file__).resolve().is_relative_to(Path(__file__).resolve().parents[1])
    monkeypatch.setenv('DEMIFLOW_RESOURCE_ROOT', str(tmp_path / 'capacity'))
    target = tmp_path / 'uncreated.lance'
    dataset = data.range(2).write(LanceWriteSpec(str(target), mode='create',
        schema=pa.schema([('id', pa.int64())])), mode='create')
    request = CompileAction(kind='run', source=dataset._source, plan=dataset._plan,
                            arguments={}, action_id='action-1')
    policy, bounds = resolve_runtime_policy({}, DEFAULT_LIMITS, provider='local')
    compiled = lower_action(request, bounds=bounds, inputs=CompileInputs())
    return request, compiled, bounds, policy, target


def test_passive_projection_and_validation_preserve_graph_without_runtime(original, monkeypatch):
    request, compiled, bounds, policy, target = original
    monkeypatch.setattr(RunContext, '__enter__', lambda *a: pytest.fail('passive projection entered a run'))
    result = submission_contract(request, compiled, bounds=bounds, provider=policy.provider)
    assert result['action_id'] == 'action-1'
    assert result['graph'] == json.loads(encode_wire(compiled.graph, type_name='DataflowGraph', bounds=bounds))
    assert result['outputs'][0]['uri'] == str(target)
    validate_native_submission(result, limits=DEFAULT_LIMITS)
    changed = {**result, 'outputs': [{**result['outputs'][0], 'uri': str(target.parent / 'other.lance')}]}
    with pytest.raises(RuntimeContractError, match='differs'):
        validate_native_submission(changed, limits=DEFAULT_LIMITS)
    assert not target.exists() and not list(target.parent.rglob('run.sqlite'))


def test_runtime_projection_uses_original_host_and_same_action_bytes(original, tmp_path):
    passive, compiled, bounds, policy, target = original
    expected = submission_contract(passive, compiled, bounds=bounds, provider=policy.provider)
    with RunContext.start(tmp_path / 'runtime') as run:
        with run.action({'kind': 'run'}) as action:
            request = ActionRequest(kind=passive.kind, source=passive.source, plan=passive.plan,
                arguments=passive.arguments, sink=None, programs=(), worker_host_ref=run.worker_host, action=action)
            assert request.worker_host_ref is run.worker_host
            actual = submission_contract(request, compiled, bounds=bounds,
                                         provider=request.worker_host_ref.provider)
            assert json.dumps(actual, separators=(',', ':')) == json.dumps(expected, separators=(',', ':'))
            action.complete({'projection_only': True})
    assert not target.exists()


def test_projection_requires_explicit_provider_and_exact_carrier(original):
    request, compiled, bounds, _, _ = original
    with pytest.raises(TypeError, match='provider'):
        submission_contract(request, compiled, bounds=bounds)
    for provider in ('native_remote', 'ray_core', None):
        with pytest.raises(DataflowError, match='ordinary Local consumer'):
            submission_contract(request, compiled, bounds=bounds, provider=provider)
    forged = SimpleNamespace(kind=request.kind, action_id=request.action_id, provider='local')
    with pytest.raises(DataflowError, match='ActionRequest or CompileAction'):
        submission_contract(forged, compiled, bounds=bounds, provider='local')
