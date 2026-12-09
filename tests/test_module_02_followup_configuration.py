"""Original configuration handoffs and real recovery/account/run closure.

Observers call their original implementation. No recovery, physical compiler,
worker, source inventory, terminal or budget result is substituted here.
"""
from contextlib import nullcontext
from pathlib import Path
import tempfile

import pytest

import demiflow
from demiflow import data
from demiflow.execution.executors.local import LocalDatasetExecutor
from demiflow.execution.executors.plan_capture import current_capture
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.pipeline.local_kernel import dataset_executor_scope
from demiflow.execution.pipeline.managed_native import capture_pipeline
from demiflow.execution.pipeline.run_context import RunContext, current_run
from test_module_02_capture_configuration import configured, passive_only


@pytest.fixture(autouse=True)
def private_runtime(tmp_path, monkeypatch):
    assert Path(demiflow.__file__).resolve().is_relative_to(Path(__file__).resolve().parents[1])
    monkeypatch.setenv('DEMIFLOW_RESOURCE_ROOT', str(tmp_path / 'capacity'))
    monkeypatch.delenv('DEMIFLOW_RESOURCE_ENVELOPE', raising=False)
    monkeypatch.setattr(tempfile, 'gettempdir', lambda: str(tmp_path))


@pytest.mark.parametrize('inherited', [False, True])
def test_real_passive_aggregate_keeps_config_and_original_batch_bound(
        monkeypatch, passive_only, inherited):
    from demiflow.execution.action_driver import services
    from demiflow.execution.scheduler.control_budget import ControlBudget
    from demiflow.planning import dataflow_compile

    config, seen = configured(), []
    select, lower = services.select_worker_mode, dataflow_compile.lower_action

    def no_account(*args, **kwargs):
        pytest.fail('passive compilation created a control account')

    def select_mode(source, plan, execution, **options):
        context = current_capture().context
        assert context.execution is config and current_run() is None
        assert context.native_resources_inherited is inherited
        assert execution.native_resources_inherited is inherited
        seen.append('03')
        return select(source, plan, execution, **options)

    def lower_original(request, **options):
        assert current_capture().context.execution is config
        inputs = options['inputs']
        assert inputs.aggregate_batch_rows == 5
        assert inputs.node_groups == config.node_groups
        assert (inputs.defaults.batch_rows, inputs.defaults.block_size,
                inputs.defaults.partitions) == (7, 5, 3)
        result = lower(request, **options)
        seen.append('04')
        return result

    monkeypatch.setattr(ControlBudget, '__init__', no_account)
    monkeypatch.setattr(services, 'select_worker_mode', select_mode)
    monkeypatch.setattr(dataflow_compile, 'lower_action', lower_original)
    captured = capture_pipeline(lambda: data.range(7).count().take_all(max_rows=1, max_bytes=65536),
        {}, execution=config, _inherited_native_resources=config.native_resources if inherited else None)
    assert captured.kind == 'take_all' and seen == ['03', '04']
    assert current_capture() is None and current_run() is None


@pytest.fixture
def observe_original_handoffs(monkeypatch):
    from demiflow.execution.action_driver import dataflow as driver
    from demiflow.execution.compiler_support import dataflow_compile_inputs as inputs_owner
    from demiflow.execution.executors import dataflow_api
    from demiflow.execution.hosts import execution_recovery
    from demiflow.execution.scheduler import driver_control

    seen = {'accounts': [], 'recoveries': [], 'requests': [], 'compiled': []}
    prepare = driver_control.prepare_control_budget
    recover = execution_recovery.recover_execution_resources
    execute = dataflow_api.run_dataset_action
    compile_inputs = inputs_owner.compile_inputs
    physical = driver.compile_physical_dataflow

    def prepare_original(existing, **options):
        budget = prepare(existing, **options)
        if seen['accounts']:
            assert budget is seen['accounts'][0], 'run replaced its original cleanup account'
        seen['accounts'].append(budget)
        return budget

    def recover_original(*args, **options):
        # Call the real provider first: missing arguments remain its real error.
        available = seen['accounts'][-1].available() if seen['accounts'] else None
        result = recover(*args, **options)
        assert available is not None and 0 < options['max_bytes'] <= available
        assert options['file_slots'] is not None and options['control_memory'] is not None
        seen['recoveries'].append(options)
        return result

    def execute_original(request):
        run = current_run()
        assert run is request.action.context and seen['recoveries']
        seen['requests'].append(request)
        return execute(request)

    def compile_original(request, **options):
        result = compile_inputs(request, **options)
        execution = request.execution
        assert result.aggregate_batch_rows == min(execution.limits['batch_rows'],
            execution.batch_rows or execution.limits['batch_rows'],
            execution.block_size or execution.limits['batch_rows'])
        assert result.node_groups == request.action.context.execution.node_groups
        return result

    def place_original(*args, **options):
        run = seen['requests'][-1].action.context
        assert options.get('execution') is run.execution, '03 lost the original frozen ExecutionConfig'
        result = physical(*args, **options)
        assert type(run.execution) is ExecutionConfig
        seen['compiled'].append(result)
        return result

    monkeypatch.setattr(driver_control, 'prepare_control_budget', prepare_original)
    monkeypatch.setattr(execution_recovery, 'recover_execution_resources', recover_original)
    monkeypatch.setattr(dataflow_api, 'run_dataset_action', execute_original)
    monkeypatch.setattr(inputs_owner, 'compile_inputs', compile_original)
    monkeypatch.setattr(driver, 'compile_physical_dataflow', place_original)
    return seen


def fail_business(row):
    raise ValueError('M02 original business failure')


@pytest.mark.parametrize('explicit', [False, True])
def test_original_default_run_keeps_a_configuration_without_caller_injection(
        tmp_path, explicit, observe_original_handoffs):
    seen = observe_original_handoffs
    scope = RunContext.start(tmp_path / 'run') if explicit else nullcontext()
    with scope:
        assert data.range(7).take_all(max_rows=7, max_bytes=65536) == [{'id': i} for i in range(7)]
    assert len(seen['requests']) == 1 and seen['compiled']
    run = seen['requests'][0].action.context
    assert type(run.execution) is ExecutionConfig and not run.active
    assert current_run() is None and not any(seen['accounts'][0].usage().values())


@pytest.mark.parametrize('explicit', [False, True])
@pytest.mark.parametrize('kind', ['iter_rows', 'iter_batches'])
def test_unstarted_public_iterator_closes_without_action_or_business_rebind(
        tmp_path, explicit, kind, observe_original_handoffs):
    seen = observe_original_handoffs
    port = LocalDatasetExecutor(workers=1, block_size=2, resource_root=tmp_path / 'capacity')
    scope = (RunContext.start(tmp_path / 'run', execution=port.execution_config)
             if explicit else dataset_executor_scope(port))
    try:
        with scope:
            source = data.range(7)
            values = source.iter_rows() if kind == 'iter_rows' else source.iter_batches(
                batch_size=2, batch_format='pyarrow')
            values.close()
            values.close()
        assert not seen['requests'] and not seen['compiled']
        if explicit:
            assert len(seen['recoveries']) == len(seen['accounts']) == 1
            assert not scope.active and not any(seen['accounts'][0].usage().values())
        else:
            assert not seen['recoveries'] and not seen['accounts']
        assert current_run() is None
    finally:
        port.close()


@pytest.mark.parametrize('explicit', [False, True])
@pytest.mark.parametrize('kind,early', [('iter_rows', False), ('iter_rows', True),
    ('iter_batches', False), ('iter_batches', True), ('business_failure', False)])
def test_real_run_preserves_config_accounts_and_closes(
        tmp_path, explicit, kind, early, observe_original_handoffs, monkeypatch):
    from threading import Thread
    started = []
    start = Thread.start
    def start_original(thread):
        started.append(thread.name)
        return start(thread)
    monkeypatch.setattr(Thread, 'start', start_original)
    seen = observe_original_handoffs
    port = LocalDatasetExecutor(workers=1, block_size=2, resource_root=tmp_path / 'capacity')
    config = (ExecutionConfig(worker_mode='thread', workers=1, partitions=1,
                              batch_rows=2, block_size=2, resource_root=tmp_path / 'capacity')
              if explicit else port.execution_config)
    scope = RunContext.start(tmp_path / 'run', execution=config) if explicit else dataset_executor_scope(port)
    failure = (pytest.raises(Exception, match='M02 original business failure')
               if kind == 'business_failure' else nullcontext())
    try:
        with failure, scope:
            source = data.range(7)
            if kind == 'business_failure':
                source.map(fail_business).take_all(max_rows=7, max_bytes=65536)
            else:
                values = source.iter_rows() if kind == 'iter_rows' else source.iter_batches(
                    batch_size=2, batch_format='pyarrow')
                try:
                    if early:
                        first = next(values)
                        assert first == {'id': 0} if kind == 'iter_rows' else first.to_pylist() == [{'id': 0}, {'id': 1}]
                    else:
                        rows = list(values) if kind == 'iter_rows' else [row for batch in values for row in batch.to_pylist()]
                        assert rows == [{'id': i} for i in range(7)]
                finally:
                    values.close()
        assert len(seen['requests']) == 1 and seen['compiled']
        run = seen['requests'][0].action.context
        assert run.execution is config and not run.active
        if not explicit and kind != 'business_failure':
            assert 'demiflow-owned-writer-drain' not in started
        assert current_run() is None
        assert len(seen['accounts']) >= 2, 'business execution never rebound the original cleanup account'
        assert not any(seen['accounts'][0].usage().values())
    finally:
        port.close()
