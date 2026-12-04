"""DI03 keeps one frozen configuration through real passive compilation."""
from pathlib import Path

import pytest

import demiflow
from demiflow import data
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.executors.base import _execution_configuration
from demiflow.execution.executors.dataflow_api import action_execution_inputs
from demiflow.execution.executors.local import LocalDatasetExecutor
from demiflow.execution.executors.plan_capture import CompileContext, capture_scope, current_capture
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.pipeline.managed_native import capture_pipeline, capture_managed_pipeline
from demiflow.execution.pipeline.run_context import RunContext, current_run
from demiflow.planning.dataflow_policy import DEFAULT_LIMITS, execution_limits


@pytest.fixture(autouse=True)
def bound_tree():
    assert Path(demiflow.__file__).resolve().is_relative_to(Path(__file__).resolve().parents[1])


def forbidden(*args, **kwargs):
    raise AssertionError('passive capture acquired execution or called business code')


@pytest.fixture
def passive_only(monkeypatch):
    from demiflow.execution.action_driver import dataflow as driver, services
    from demiflow.execution.executors import dataflow_api
    from demiflow.execution.sources import snapshots
    for name in ('start', 'resume', 'attach', '__enter__'):
        monkeypatch.setattr(RunContext, name, forbidden)
    monkeypatch.setattr(services, 'resolve_action_runtime', forbidden)
    monkeypatch.setattr(driver, 'snapshot_source', forbidden)
    monkeypatch.setattr(snapshots, 'snapshot_source', forbidden)
    monkeypatch.setattr(driver.DataflowExecution, 'start', forbidden)
    monkeypatch.setattr(dataflow_api, 'execute_action', forbidden)


def configured(**changes):
    return ExecutionConfig(**dict(dict(workers=2, partitions=3, worker_mode='thread',
        batch_rows=7, block_size=5, memory_bytes=16*1024**2,
        native_resources={'max_row_bytes': 65536}, node_groups={'group': 3}), **changes))


@pytest.mark.parametrize('inherited', [False, True])
def test_context_keeps_original_config_and_readonly_provenance(inherited):
    config = configured()
    context = CompileContext(execution=config,
        inherited_native_resources=config.native_resources if inherited else None)
    assert context.execution is config
    assert context.native_resources_inherited is inherited
    assert context.limits == execution_limits()
    assert context.ref is None and context.fence is None
    with pytest.raises(AttributeError):
        context.execution = ExecutionConfig()
    with pytest.raises(AttributeError):
        context.native_resources_inherited = not inherited
    with pytest.raises(TypeError):
        context.execution.node_groups['group'] = 9


@pytest.mark.parametrize('options,error', [
    ({'execution': {}}, TypeError),
    ({'inherited_native_resources': (('max_row_bytes', 65536),)}, ValueError),
    ({'execution': configured(), 'inherited_native_resources': (('max_row_bytes', 32768),)}, ValueError),
    ({'execution': ExecutionConfig(memory_bytes=DEFAULT_LIMITS['memory_bytes']+1)}, ValueError),
    ({'execution': ExecutionConfig(batch_rows=DEFAULT_LIMITS['batch_rows']+1)}, ValueError),
    ({'execution': configured(), 'limits': {'memory_bytes': 8*1024**2}}, ValueError),
    ({'execution': ExecutionConfig(native_resources={'max_row_bytes': DEFAULT_LIMITS['max_row_bytes']+1})}, ValueError),
    ({'unknown_config': True}, TypeError),
])
def test_invalid_capture_config_fails_before_entry_and_restores_scope(options, error):
    entered = []
    with pytest.raises(error):
        with capture_scope(**options):
            entered.append(True)
    assert not entered and current_capture() is None


@pytest.mark.parametrize('inherited', [False, True])
def test_projection_preserves_values_limits_and_provenance_without_legacy_reads(inherited):
    class Port(LocalDatasetExecutor):
        @property
        def _local_kernel(self):
            forbidden()
    port = Port(workers=4, block_size=256)
    config = configured()
    context = CompileContext(limits={'batch_rows': 32}, explicit_limits=('batch_rows',),
        execution=config, inherited_native_resources=config.native_resources if inherited else None)
    values = action_execution_inputs(port, context)
    assert (values.workers, values.partitions, values.default_partitions, values.batch_rows,
            values.block_size, values.memory_bytes, values.worker_mode) == (2, 3, 3, 7, 5, 16*1024**2, 'thread')
    assert values.native_resources == dict(config.native_resources)
    assert values.native_resources_inherited is inherited and values.worker_mode_explicit
    assert values.limits['batch_rows'] == 7 and 'batch_rows' in values.explicit_limits
    assert context.limits['batch_rows'] == 32 and config.batch_rows == 7
    assert _execution_configuration(port, context) is config
    fallback = action_execution_inputs(port, CompileContext())
    assert fallback.workers == 4 and fallback.block_size == 256
    assert fallback.native_resources_inherited is False and fallback.worker_mode_explicit is False
    unbound = action_execution_inputs(port)
    assert unbound.workers == 4 and unbound.limits is None


@pytest.mark.parametrize('inherited', [False, True])
def test_real_upstream_capture_delivers_config_defaults_groups_and_schema(passive_only, monkeypatch, inherited):
    from demiflow.planning import dataflow_compile
    from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileAction
    from demiflow.planning.dataflow_configuration import _SCHEMA_ONLY
    config = configured()
    lower = dataflow_compile.lower_action
    calls, events, observed = [], [], []
    def record(request, **options):
        calls.append((request, options))
        return lower(request, **options)
    monkeypatch.setattr(dataflow_compile, 'lower_action', record)
    def entry():
        assert current_run() is None
        assert current_capture().context.execution is config
        assert current_capture().context.native_resources_inherited is inherited
        declared = data.range(8).map_batches(forbidden, concurrency_group='group')
        declared.schema()
        events.append('schema')
        declared.random_shuffle().take(1)
        events.append('after action')
    captured = capture_pipeline(entry, {}, execution=config,
        _inherited_native_resources=config.native_resources if inherited else None,
        on_compiled=observed.append)
    assert events == ['schema'] and len(observed) == 1
    assert captured.kind == 'take' and captured.policy.max_active_workers == 2
    assert captured.policy.worker_mode == 'thread'
    assert captured.policy.native_limits['max_row_bytes'] == 65536
    assert captured.entry_completed is False and current_capture() is None and current_run() is None
    assert len(calls) == 2
    assert calls[0][0] is None and calls[0][1]['_configuration_purpose'] == _SCHEMA_ONLY
    assert type(calls[1][0]) is CompileAction
    for _, options in calls:
        inputs = options['inputs']
        assert inputs.node_groups == config.node_groups
        assert (inputs.defaults.batch_rows, inputs.defaults.block_size, inputs.defaults.partitions) == (7, 5, 3)
    assert any(n.kernel.configuration.get('concurrency_group') == 'group'
               for n in captured.compiled.graph.nodes)


def test_real_managed_capture_preserves_inherited_native_limits(passive_only):
    config = configured()
    captured = capture_managed_pipeline(lambda: data.range(3).take(1), {},
        limits=DEFAULT_LIMITS, inherited_native_resources=config.native_resources)
    assert captured.kind == 'take' and captured.submission['action_id'] == 'action-1'
    assert captured.policy.native_limits['max_row_bytes'] == 65536
    assert current_capture() is None and current_run() is None


@pytest.mark.parametrize('stage', ['entry', 'callback', 'compiler'])
def test_real_capture_restores_scope_after_each_failure(passive_only, stage):
    failure = RuntimeError('original failure')
    def entry():
        if stage == 'entry':
            raise failure
        data.range(2).map(forbidden, concurrency_group='missing' if stage == 'compiler' else 'group').run()
    def callback(*args):
        if stage == 'callback':
            raise failure
    with pytest.raises(DataflowError if stage == 'compiler' else RuntimeError) as caught:
        capture_pipeline(entry, {}, execution=configured(), on_compiled=callback)
    if stage != 'compiler':
        assert caught.value is failure
    assert current_capture() is None and current_run() is None
    assert capture_pipeline(lambda: data.range(1).take(1), {}, execution=configured()).kind == 'take'


def test_real_upstream_rejects_mismatch_before_entry(passive_only):
    entered = []
    with pytest.raises(ValueError, match='Inherited native resources'):
        capture_pipeline(lambda: entered.append(True), {}, execution=configured(),
                         _inherited_native_resources=(('max_row_bytes', 32768),))
    assert not entered and current_capture() is None


def test_schema_uses_port_configuration_when_capture_has_none(passive_only, monkeypatch):
    from demiflow.data.api import DataAPI
    from demiflow.planning import dataflow_compile
    port = LocalDatasetExecutor(workers=2, block_size=5)
    # This is the canonical field normally supplied by the original RunContext.
    port._execution_config = configured()
    lower = dataflow_compile.lower_action
    seen = []
    def record(request, **options):
        seen.append(options['inputs'])
        return lower(request, **options)
    monkeypatch.setattr(dataflow_compile, 'lower_action', record)
    with capture_scope():
        DataAPI(port).range(2).map(forbidden, concurrency_group='group').schema()
    assert seen[0].node_groups == {'group': 3}
    assert seen[0].defaults.batch_rows == 7
    assert seen[0].defaults.partitions == 3
    captured = capture_pipeline(lambda: DataAPI(port).range(2).map(
        forbidden, concurrency_group='group').take(1), {})
    assert captured.kind == 'take' and seen[-1].node_groups == {'group': 3}
    assert seen[-1].defaults.partitions == 3


def test_local_port_rejects_retired_configuration_object():
    with pytest.raises(TypeError, match='local_kernel'):
        LocalDatasetExecutor(local_kernel=object())
    port = LocalDatasetExecutor(workers=2, block_size=5)
    assert not hasattr(port, '_local_kernel')
    assert port.execution_config.workers == 2 and port.execution_config.block_size == 5
    port.close()
    assert port._local_kernel_closed
