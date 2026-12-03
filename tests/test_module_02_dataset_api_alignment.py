"""Dataset declarations and delivery retain strict values and one action lifetime."""
from pathlib import Path
from types import SimpleNamespace

import pytest

import demiflow
from demiflow import data
from demiflow.data.plan import MapStreamOptions
from demiflow.execution.executors import dataflow_api
from demiflow.execution.executors.local import LocalDatasetExecutor
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext


@pytest.fixture(autouse=True)
def bound_tree():
    assert Path(demiflow.__file__).resolve().is_relative_to(Path(__file__).resolve().parents[1])


@pytest.mark.parametrize('value', [True, False, '2', 2.5, 2.0, -1, None])
def test_range_rejects_coercion_before_any_action(value):
    with pytest.raises(ValueError, match='non-negative integer'):
        data.range(value)


@pytest.mark.parametrize('field', ['workers', 'block_size'])
@pytest.mark.parametrize('value', [True, False, '2', 2.5, 2.0, 0, -1, None])
def test_local_executor_rejects_coercion(field, value):
    with pytest.raises(ValueError, match=field + ' must be a positive integer'):
        LocalDatasetExecutor(**{field: value})


def test_thread_timeout_is_rejected_by_passive_options():
    with pytest.raises(ValueError, match='asynchronous inline'):
        MapStreamOptions(execution='thread', hard_timeout=1)


def _faulting_delivery(monkeypatch, *, kind='iter_rows', construction_failure=False,
                      pull_failure=False, cleanup_failure=False):
    from demiflow.execution.action_driver import services
    from demiflow.execution.contracts.dataflow import DELIVERY_LIMIT
    from demiflow.execution.journal import run_telemetry
    from demiflow.execution.outputs import terminals

    events = []
    original = ValueError('original delivery failure')

    class Delivery:
        def __init__(self):
            self.values = iter([{'id': 1}, {'id': 2}])

        def __iter__(self):
            return self

        def __next__(self):
            if pull_failure:
                raise original
            return next(self.values)

        def close(self):
            events.append('delivery')
            if cleanup_failure:
                raise RuntimeError('delivery close failure')

    delivery = Delivery()  # Strong references exclude GC-based cleanup.

    def close():
        events.append('handle')
        if cleanup_failure:
            raise RuntimeError('handle close failure')

    handle = SimpleNamespace(close=close, _execution=object())
    request = SimpleNamespace(kind=kind, arguments={DELIVERY_LIMIT: 1} if kind == 'take' else {}, observe=None)

    def execute(actual_request, **kwargs):
        assert actual_request is request
        events.append('execute')
        return handle

    def deliver(actual_request, actual_handle, **kwargs):
        assert actual_request is request and actual_handle is handle
        if construction_failure:
            raise original
        return delivery

    def record(actual_request, execution):
        assert actual_request is request and execution is handle._execution
        events.append('metadata')
        if cleanup_failure:
            raise RuntimeError('metadata failure')

    monkeypatch.setattr(services, 'resolve_action_runtime', lambda request: (None, None))
    monkeypatch.setattr(dataflow_api, 'execute_action', execute)
    monkeypatch.setattr(terminals, 'deliver_action_result', deliver)
    monkeypatch.setattr(run_telemetry, 'record_execution_metadata', record)
    return request, events, original


@pytest.mark.parametrize('kind', ['iter_rows', 'iter_batches', 'take'])
@pytest.mark.parametrize('exit_mode', ['unstarted', 'early', 'exhausted'])
def test_same_action_closes_before_metadata_even_without_first_yield(monkeypatch, kind, exit_mode):
    request, events, _ = _faulting_delivery(monkeypatch, kind=kind)
    iterator = dataflow_api._run_dataset_action(request)
    if exit_mode == 'early':
        assert next(iterator) == {'id': 1}
    elif exit_mode == 'exhausted':
        assert list(iterator) == [{'id': 1}, {'id': 2}]
    iterator.close()
    iterator.close()
    assert list(iterator) == []
    assert events == ['execute', 'delivery', 'handle', 'metadata']


@pytest.mark.parametrize('construction_failure', [False, True])
def test_primary_failure_survives_all_cleanup_failures(monkeypatch, construction_failure):
    request, events, original = _faulting_delivery(monkeypatch,
        construction_failure=construction_failure, pull_failure=True, cleanup_failure=True)
    with pytest.raises(ValueError) as caught:
        next(dataflow_api._run_dataset_action(request))
    assert caught.value is original
    assert events == ['execute'] + ([] if construction_failure else ['delivery']) + ['handle', 'metadata']
    assert any('handle close failure' in note for note in original.__notes__)
    assert any('metadata failure' in note for note in original.__notes__)


def test_explicit_close_reports_cleanup_failure_and_attempts_every_exit(monkeypatch):
    request, events, _ = _faulting_delivery(monkeypatch, cleanup_failure=True)
    iterator = dataflow_api._run_dataset_action(request)
    with pytest.raises(RuntimeError, match='delivery close failure') as caught:
        iterator.close()
    assert events == ['execute', 'delivery', 'handle', 'metadata']
    assert any('handle close failure' in note for note in caught.value.__notes__)
    assert any('metadata failure' in note for note in caught.value.__notes__)


@pytest.mark.parametrize('failed_steps', [('delivery',), ('action',), ('metadata',),
                                         ('delivery', 'action', 'metadata')])
@pytest.mark.parametrize('pull_failure', [False, True])
def test_close_retries_only_failed_cleanup_without_reopening_reads(monkeypatch, failed_steps, pull_failure):
    from demiflow.execution.journal import run_telemetry

    calls = dict(delivery=0, action=0, metadata=0, reads=0)
    original = ValueError('original pull failure')

    def finish(step):
        calls[step] += 1
        if step in failed_steps and calls[step] == 1:
            raise RuntimeError(step + ' close failure')

    class Delivery:
        def __next__(self):
            calls['reads'] += 1
            raise original

        def close(self):
            finish('delivery')

    request = SimpleNamespace(observe=None)
    handle = SimpleNamespace(close=lambda: finish('action'), _execution=object())

    def record(actual_request, execution):
        assert actual_request is request and execution is handle._execution
        finish('metadata')

    monkeypatch.setattr(run_telemetry, 'record_execution_metadata', record)
    iterator = dataflow_api._ActionDeliveryIterator(Delivery(), request, handle)
    if pull_failure:
        with pytest.raises(ValueError) as caught:
            next(iterator)
        assert caught.value is original
        assert all(any(step + ' close failure' in note for note in original.__notes__)
                   for step in failed_steps)
    else:
        with pytest.raises(RuntimeError, match=failed_steps[0] + ' close failure'):
            iterator.close()
    with pytest.raises(StopIteration):
        next(iterator)
    iterator.close()
    iterator.close()
    assert calls == {**{step: 2 if step in failed_steps else 1
                       for step in ('delivery', 'action', 'metadata')},
                     'reads': int(pull_failure)}


@pytest.mark.parametrize('batches', [False, True])
@pytest.mark.parametrize('early', [False, True])
def test_public_iterator_reuses_one_real_action_and_closes_before_metadata(tmp_path, monkeypatch, batches, early):
    from demiflow.execution.journal import run_telemetry

    handles, records = [], []
    execute, record = dataflow_api.execute_action, run_telemetry.record_execution_metadata

    def track(request, **kwargs):
        handle = execute(request, **kwargs)
        handles.append(handle)
        return handle

    def metadata(request, execution):
        assert execution is handles[0]._execution
        records.append(execution)
        return record(request, execution)

    monkeypatch.setattr(dataflow_api, 'execute_action', track)
    monkeypatch.setattr(run_telemetry, 'record_execution_metadata', metadata)
    with RunContext.start(tmp_path/'run', execution=ExecutionConfig(worker_mode='thread')) as run:
        dataset = data.range(5)
        iterator = (dataset.iter_batches(batch_size=2, batch_format='pyarrow')
                    if batches else dataset.iter_rows())
        assert run.position == 0
        if early:
            next(iterator)
            iterator.close()
        else:
            values = list(iterator)
            rows = [row for batch in values for row in batch.to_pylist()] if batches else values
            assert rows == [{'id': i} for i in range(5)]
        assert run.position == 1 and len(handles) == len(records) == 1
        assert run.journal.execution_action('action-2') is None
        assert not run._bound_iterators


@pytest.mark.parametrize('batches', [False, True])
def test_observer_start_failure_still_closes_real_action(tmp_path, monkeypatch, batches):
    from demiflow.execution.journal import run_telemetry
    from demiflow.observability import ActionObserver

    closed, records = [], []
    execute, record = dataflow_api.execute_action, run_telemetry.record_execution_metadata

    def track(request, **kwargs):
        handle = execute(request, **kwargs)
        close = handle.close
        def tracked_close():
            closed.append(handle)
            close()
        handle.close = tracked_close
        return handle

    def metadata(request, execution):
        assert closed and closed[-1]._execution is execution
        records.append(execution)
        return record(request, execution)

    def fail_start(self):
        raise ValueError('observation startup failure')

    monkeypatch.setattr(dataflow_api, 'execute_action', track)
    monkeypatch.setattr(run_telemetry, 'record_execution_metadata', metadata)
    monkeypatch.setattr(ActionObserver, 'start', fail_start)
    with pytest.raises(ValueError, match='observation startup failure'):
        with RunContext.start(tmp_path/'run', execution=ExecutionConfig(worker_mode='thread')) as run:
            iterator = (data.range(5).iter_batches(batch_size=2, batch_format='pyarrow')
                        if batches else data.range(5).iter_rows())
            next(iterator)
    assert run.position == 1 and len(records) == 1 and closed
    assert not run._bound_iterators


@pytest.mark.parametrize('row_count', [None, 0, 3])
def test_materialize_completion_preserves_known_or_unknown_count(tmp_path, monkeypatch, row_count):
    from demiflow import observability
    from demiflow.execution.outputs.dataflow_handles import StoredMaterializedHandle

    completed = []
    original = dataflow_api.run_dataset_action
    def unknown(request):
        handle = original(request)
        monkeypatch.setattr(StoredMaterializedHandle, 'row_count', property(lambda self: row_count))
        return handle

    def event(logger, name, **fields):
        if name == 'demiflow.dataset.action_completed':
            completed.append(fields)

    monkeypatch.setattr(dataflow_api, 'run_dataset_action', unknown)
    monkeypatch.setattr(observability, 'log_event', event)
    with RunContext.start(tmp_path/'run', execution=ExecutionConfig(worker_mode='thread')):
        materialized = data.range(3).materialize()
        try:
            assert materialized._source.row_count == row_count
            assert len(completed) == 1 and completed[0]['rows'] == row_count
        finally:
            materialized.release()
