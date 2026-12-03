"""Original executor configuration and admitted-run borrowing, without new owners."""
from dataclasses import FrozenInstanceError, replace
from pathlib import Path

import pytest

import demiflow
from demiflow import data
from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from demiflow.execution.executors.local import LocalDatasetExecutor
from demiflow.execution.executors.ray import RayDatasetExecutor
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.pipeline.local_kernel import LocalKernelOptions, current_dataset_executor
from demiflow.execution.pipeline.run_context import RunContext


@pytest.fixture(autouse=True)
def bound_tree():
    assert Path(demiflow.__file__).resolve().is_relative_to(Path(__file__).resolve().parents[1])


def test_unbound_config_is_frozen_original_local_configuration(tmp_path):
    options = LocalKernelOptions(workers=2, worker_mode='thread', partitions=3,
                                 batch_rows=7, memory_bytes=16 * 1024**2,
                                 native_resources={'max_row_bytes': 65536})
    executor = LocalDatasetExecutor(workers=2, block_size=5, local_kernel=options,
                                    resource_root=tmp_path/'unopened')
    config = executor.execution_config
    assert type(config) is ExecutionConfig and executor.execution_config is config
    assert (config.workers, config.partitions, config.batch_rows, config.block_size,
            config.worker_mode, config.memory_bytes) == (2, 3, 7, 5, 'thread', 16 * 1024**2)
    assert dict(config.native_resources)['max_row_bytes'] == 65536
    assert config.resource_root == tmp_path/'unopened'
    assert not config.resource_root.exists() and config.worker_host_ref is None
    with pytest.raises(FrozenInstanceError):
        config.workers = 3
    with pytest.raises(AttributeError):
        executor.execution_config = config
    with pytest.raises(AttributeError):
        executor.execution_binding = ('forged',)


def test_implicit_worker_mode_and_ray_do_not_invent_admission():
    options = LocalKernelOptions(worker_mode_explicit=False)
    assert LocalDatasetExecutor(local_kernel=options).execution_config.worker_mode is None
    executor = RayDatasetExecutor(workers=2, native_resources={'max_row_bytes': 65536})
    assert executor.execution_binding is None
    assert executor.execution_config.workers == 2
    assert executor.execution_config.worker_host_ref is None
    assert dict(executor.execution_config.native_resources)['max_row_bytes'] == 65536


def borrow(executor, run, **overrides):
    arguments = dict(execution_binding=run.execution_binding, execution=run.execution)
    arguments.update(overrides)
    return executor.borrow_declaration_scope(run.ref, **arguments)


def test_same_binding_borrows_restore_original_only_on_last_return(tmp_path):
    executor = LocalDatasetExecutor(resource_root=tmp_path)
    with RunContext.start(tmp_path/'run', execution=executor.execution_config) as run:
        outer, inner = borrow(executor, run), borrow(executor, run)
        outer.__enter__()
        inner.__enter__()
        assert executor.execution_binding == run.execution_binding
        outer.__exit__(None, None, None)
        assert executor.execution_binding == run.execution_binding
        with pytest.raises(ValueError, match='borrowed'):
            executor.bind_declaration_scope(run.ref, execution_binding=run.execution_binding)
        inner.__exit__(None, None, None)
        assert executor.execution_binding is None
        assert not executor._local_kernel_closed
    assert executor.execution_binding is None and not executor._local_kernel_closed


def test_exception_restores_binding_and_conflicts_never_change_it(tmp_path):
    executor = LocalDatasetExecutor(resource_root=tmp_path)
    with RunContext.start(tmp_path/'run', execution=executor.execution_config) as run:
        with pytest.raises(RuntimeError, match='body'):
            with borrow(executor, run):
                with pytest.raises(RecoveryContractError):
                    with borrow(executor, run, execution_binding=(*run.execution_binding[:3], 'forged')):
                        pytest.fail('forged binding entered')
                with pytest.raises(RecoveryContractError):
                    with borrow(executor, run, execution=replace(run.execution, workers=1)):
                        pytest.fail('different configuration entered')
                assert executor.execution_binding == run.execution_binding
                raise RuntimeError('body')
        assert executor.execution_binding is None


@pytest.mark.parametrize('configured', [False, True])
def test_owned_port_keeps_original_run_binding_after_borrow(tmp_path, configured):
    configuration = ExecutionConfig(workers=2) if configured else None
    with RunContext.start(tmp_path/'run', execution=configuration) as run:
        executor = LocalDatasetExecutor()
        assert executor.execution_config is run.execution
        with borrow(executor, run):
            assert executor.execution_binding == run.execution_binding
        assert executor.execution_binding == run.execution_binding
    with RunContext.start(tmp_path/'other', execution=configuration) as other:
        with pytest.raises(RecoveryContractError):
            with borrow(executor, other):
                pytest.fail('old run borrowed by another run')


def test_published_result_read_does_not_borrow_its_producing_run_port(tmp_path, monkeypatch):
    from demiflow.execution.executors import dataflow_api

    with RunContext.start(tmp_path/'run', execution=ExecutionConfig(worker_mode='thread')) as run:
        materialized = data.from_items([{'id': 1}]).materialize()
        original_binding = run.execution_binding
    original = dataflow_api.make_action_request
    def make(executor, *args, **kwargs):
        assert executor is materialized._executor
        assert executor.execution_binding == original_binding
        assert current_dataset_executor() is not executor
        return original(executor, *args, **kwargs)
    monkeypatch.setattr(dataflow_api, 'make_action_request', make)
    try:
        assert materialized.take_all(max_rows=2, max_bytes=65536) == [{'id': 1}]
    finally:
        materialized.release()


@pytest.mark.parametrize('kind', ['take', 'take_all', 'iter_rows', 'iter_batches', 'materialize', 'run'])
def test_each_action_selects_actual_port_for_original_run_admission(tmp_path, monkeypatch, kind):
    from demiflow.execution.executors import dataflow_api

    selected = []
    original = dataflow_api.make_action_request
    def make(executor, *args, **kwargs):
        assert current_dataset_executor() is executor
        selected.append(executor)
        request = original(executor, *args, **kwargs)
        assert request.worker_host_ref is request.action.context.worker_host
        assert request.worker_host_ref.execution_binding == request.action.context.execution_binding
        assert not hasattr(request, 'provider') and not hasattr(request.execution, 'worker_host_ref')
        return request
    monkeypatch.setattr(dataflow_api, 'make_action_request', make)
    # Current baseline M01 opens an implicit run without the canonical config;
    # the exact canonical-config producer/consumer seam is tested after merge.
    dataset = data.range(1)
    if kind == 'take':
        assert dataset.take(1) == [{'id': 0}]
    elif kind == 'take_all':
        assert dataset.take_all(max_rows=2, max_bytes=65536) == [{'id': 0}]
    elif kind == 'iter_rows':
        assert list(dataset.iter_rows()) == [{'id': 0}]
    elif kind == 'iter_batches':
        assert len(list(dataset.iter_batches(batch_size=1, batch_format='pyarrow'))) == 1
    elif kind == 'materialize':
        result = dataset.materialize()
        result.release()
    else:
        dataset.run()
    assert selected == [dataset._executor]
    assert current_dataset_executor() is None
