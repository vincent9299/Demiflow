"""M01's passive configuration boundary; 02 compilation is an explicit seam."""
from contextlib import contextmanager
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.executors import plan_capture
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.pipeline.local_kernel import current_dataset_executor
from demiflow.execution.pipeline.managed_native import capture_managed_pipeline, capture_pipeline
from demiflow.execution.pipeline.run_context import RunContext, current_run
from demiflow.planning.dataflow_policy import DEFAULT_LIMITS


@pytest.fixture
def passive_only(monkeypatch, tmp_path):
    from demiflow.execution.executors.local import LocalDatasetExecutor
    from demiflow.execution.pipeline import run_context

    def unexpected(*args, **kwargs):
        pytest.fail('Passive capture allocated a run, lease or runtime executor')
    monkeypatch.setattr(RunContext, '__enter__', unexpected)
    monkeypatch.setattr(LocalDatasetExecutor, '__init__', unexpected)
    monkeypatch.setattr(run_context, '_open_runtime_lease', unexpected)
    monkeypatch.chdir(tmp_path)
    yield
    assert current_run() is None and current_dataset_executor() is None
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize('inherited', [False, True])
def test_managed_capture_hands_frozen_configuration_to_original_compile_scope(
        monkeypatch, passive_only, inherited):
    limits, explicit = dict(DEFAULT_LIMITS), []
    native = {'batch_rows': 8} if inherited else None
    token, closed, callbacks = object(), [], []
    callback = callbacks.append
    argument = object()
    arguments = {'original': argument}

    @contextmanager
    def capture_scope(on_compiled, *, limits, explicit_limits, submission,
                      execution, inherited_native_resources=None):
        assert on_compiled is callback
        assert limits is expected_limits and explicit_limits is explicit
        assert submission is True and type(execution) is ExecutionConfig
        assert (execution.workers, execution.partitions, execution.worker_mode) == (4, 1, 'thread')
        assert execution.batch_rows == execution.block_size == limits['batch_rows']
        assert execution.memory_bytes == limits['memory_bytes']
        if inherited:
            native['batch_rows'] = 16
            assert execution.native_resources == (('batch_rows', 8),)
            assert inherited_native_resources is execution.native_resources
        else:
            assert execution.native_resources is None and inherited_native_resources is None
        try:
            yield SimpleNamespace(result=token)
        finally:
            closed.append(True)

    def entry(*, original):
        assert original is argument
        assert current_run() is None and current_dataset_executor() is None
        raise plan_capture._Captured()

    expected_limits = limits
    monkeypatch.setattr(plan_capture, 'capture_scope', capture_scope)
    assert capture_managed_pipeline(entry, arguments, limits=limits,
        explicit_limits=explicit, inherited_native_resources=native,
        on_compiled=callback) is token
    assert closed == [True] and callbacks == []


@pytest.mark.parametrize('configuration', [object(), ExecutionConfig(memory_bytes=DEFAULT_LIMITS['memory_bytes'] * 2)])
def test_invalid_capture_configuration_fails_before_entry_or_provider(monkeypatch, passive_only, configuration):
    def unexpected(*args, **kwargs):
        pytest.fail('Invalid configuration reached compilation or business code')
    monkeypatch.setattr(plan_capture, 'capture_scope', unexpected)
    with pytest.raises((TypeError, ValueError)):
        capture_pipeline(unexpected, {}, execution=configuration)


def test_capture_rejects_inherited_values_from_another_configuration(monkeypatch, passive_only):
    def unexpected(*args, **kwargs):
        pytest.fail('Mismatched inherited limits reached compilation')
    monkeypatch.setattr(plan_capture, 'capture_scope', unexpected)
    with pytest.raises(ValueError, match='must match'):
        capture_pipeline(unexpected, {}, execution=ExecutionConfig(native_resources={'batch_rows': 8}),
                         _inherited_native_resources={'batch_rows': 16})


def test_capture_preserves_business_error_and_closes_original_scope(monkeypatch, passive_only):
    failure, closed = RuntimeError('original entry failed'), []
    configuration = ExecutionConfig(partitions=300, memory_bytes=1)

    @contextmanager
    def capture_scope(on_compiled, *, limits, explicit_limits, submission, execution):
        assert execution is configuration
        try:
            yield SimpleNamespace(result=None)
        finally:
            closed.append(True)
    def entry():
        raise failure
    monkeypatch.setattr(plan_capture, 'capture_scope', capture_scope)
    with pytest.raises(RuntimeError) as raised:
        capture_pipeline(entry, {}, execution=configuration)
    assert raised.value is failure and closed == [True]


def test_capture_does_not_drop_configuration_when_provider_contract_is_old(monkeypatch, passive_only):
    def old_scope(on_compiled, *, limits, explicit_limits, submission):
        pytest.fail('An old compile contract silently ignored execution settings')
    def entry():
        pytest.fail('Business entry ran without its execution declaration')
    monkeypatch.setattr(plan_capture, 'capture_scope', old_scope)
    with pytest.raises(TypeError, match='execution'):
        capture_pipeline(entry, {}, execution=ExecutionConfig(worker_mode='thread'))


def test_unconfigured_capture_uses_existing_scope_and_rejects_no_action(passive_only):
    with pytest.raises(DataflowError, match='did not reach a Dataset action'):
        capture_pipeline(lambda: None, {})
    assert plan_capture.current_capture() is None
