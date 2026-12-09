"""M01-DI03 / M03-X-explicit-compile-context, 2026-12-04 contracts.

TEST DOUBLES ONLY: 01 checked scope, 03 runtime/handle, 12 delivery and 15
metadata are replaced at their existing ports. Dataset, config selection,
ActionRequest, observation, both M02 iterators and 01 bind_iteration are real.
No journal, physical grant, checkpoint, source ACK or physical result proof is created.
Scripted completion is attached to the original checked action association.
These results are module contract evidence, never physical integration evidence.
The handle exposes only the public execution association from
M03-X-D16-owner-ports-5; M02 must not require the provider's private layout.
"""
import asyncio
from collections import Counter
from contextlib import contextmanager, nullcontext
from pathlib import Path
from types import SimpleNamespace
import threading

import pytest

import demiflow
from demiflow import data
from demiflow.execution.contracts.dataflow import ActionRequest, WorkerHostRef
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RunRef
from demiflow.execution.executors import dataflow_api
from demiflow.execution.pipeline import checked, run_context
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.pipeline.local_kernel import current_dataset_executor
from demiflow.planning.dataflow_policy import execution_limits, resolve_runtime_policy


class ContractRuntime:
    """Finite scripted provider obligations; no substitute M02 implementation."""

    def __init__(self, tmp_path):
        self.directory = tmp_path / 'never-created-run'
        self.events, self.requests, self.runs, self.consumed = [], [], [], []
        self.attempts, self.released = Counter(), Counter()
        self.blocked = set()
        self.read_error = self.start_error = self.delivery_error = None
        self.expected_config = None
        self.active_scopes = 0
        self.reads = 0
        self.handle = self.delivery = None

    def run(self, configuration=None, *, attempt=1, inherited=False):
        config = configuration if configuration is not None else ExecutionConfig()
        binding = ('test-run', attempt, 'test-fence', 'a' * 64)
        host = WorkerHostRef('local', None, binding, object())
        value = SimpleNamespace(execution=config, native_resources_inherited=inherited,
            execution_binding=binding, ref=RunRef(str(self.directory), 'test-run'),
            worker_host=host, limits=execution_limits(), explicit_limits=frozenset(),
            active=True, check_stop=lambda: None)
        self.runs.append(value)
        return value

    @contextmanager
    def scope(self, configuration=None, *, attempt=1, inherited=False):
        run = self.run(configuration, attempt=attempt, inherited=inherited)
        with run_context.run_scope(run):
            try:
                yield run
            finally:
                run.active = False

    @contextmanager
    def checked_action(self, kind, source, plan, spec=None, *, arguments=None):
        selected = current_dataset_executor()
        assert selected is not None
        scope = (nullcontext(run_context.current_run()) if run_context.current_run() is not None
                 else self.scope(selected.execution_config))
        with scope as run:
            action = SimpleNamespace(context=run, action_id='test-action', record={'result': None})
            consumption = SimpleNamespace(source=source, plan=plan, execution=action,
                consumed=lambda *, rows: self.consumed.append(rows),
                value=lambda rows: self.consumed.append(len(rows)))
            with run_context.action_scope(action):
                self.active_scopes += 1
                self.events.append('scope-enter')
                try:
                    yield consumption
                except BaseException as error:
                    self.events.append(('scope-error', error))
                    raise
                finally:
                    self.active_scopes -= 1
                    self.events.append('scope-exit')

    def resolve(self, request):
        assert type(request) is ActionRequest
        config = request.action.context.execution
        if self.expected_config is not None:
            assert config is self.expected_config
        assert request.action is run_context.current_action()
        assert request.worker_host_ref is request.action.context.worker_host
        assert request.worker_host_ref.execution_binding == request.action.context.execution_binding
        actual = request.execution
        for name in ('workers', 'partitions', 'batch_rows', 'block_size', 'memory_bytes', 'worker_mode'):
            assert getattr(actual, name) == getattr(config, name)
        assert actual.native_resources == (dict(config.native_resources) if config.native_resources is not None else None)
        assert actual.native_resources_inherited == request.action.context.native_resources_inherited
        assert actual.limits['batch_rows'] == min(request.action.context.limits['batch_rows'],
                                                 config.batch_rows or request.action.context.limits['batch_rows'])
        return resolve_runtime_policy({}, request.action.context.limits, provider='local')

    def finish(self, step):
        assert self.active_scopes == 1, 'M02 exited the borrowed action before cleanup'
        self.attempts[step] += 1
        if step in self.blocked:
            raise TimeoutError(step + ' outcome pending')
        if step == 'handle' and self.delivery is not None and not self.released['delivery']:
            raise RuntimeError('original terminal still borrows its parent')
        self.released[step] += 1
        self.events.append(step)
        if step == 'handle' and self.read_error is None and self.delivery_error is None:
            self.requests[-1].action.record['result'] = {'done': True}

    def execute(self, request, *, policy, bounds, after_prepare=None):
        self.requests.append(request)
        assert self.active_scopes == 1 and policy is not None and bounds is not None
        if self.start_error is not None:
            raise self.start_error
        self.handle = SimpleNamespace(close=lambda: self.finish('handle'), execution=object())
        return self.handle

    def deliver(self, request, handle, *, bounds):
        assert handle is self.handle and request is self.requests[-1]
        if self.delivery_error is not None:
            raise self.delivery_error
        rows = [{'id': i} for i in range(7)]
        if request.kind in ('take', 'take_all'):
            if request.kind == 'take':
                rows = rows[:request.arguments['limit']]
            else:
                assert request.arguments['max_rows'] == 7 and request.arguments['max_bytes'] == 65536
            return rows
        runtime = self

        class Delivery:
            def __init__(self):
                self.position = 0

            def __iter__(self):
                return self

            def __next__(self):
                runtime.reads += 1
                if runtime.read_error is not None and self.position:
                    raise runtime.read_error
                if self.position == len(rows):
                    raise StopIteration
                if request.kind == 'iter_rows':
                    value = rows[self.position]
                    self.position += 1
                    return value
                import pyarrow as pa
                assert dict(request.arguments) == dict(batch_size=2, batch_format='pyarrow',
                    drop_last=False, prefetch_batches=0)
                value = pa.Table.from_pylist(rows[self.position:self.position + 2])
                self.position += len(value)
                return value

            def close(self):
                runtime.finish('delivery')

        self.delivery = Delivery()
        return self.delivery

    def metadata(self, request, execution):
        assert request is self.requests[-1] and execution is self.handle.execution
        self.finish('metadata')
        return dict(source_name='test-provider', rows_output=7, run_ref=request.action.context.ref)


@pytest.fixture
def contract_runtime(tmp_path, monkeypatch):
    from demiflow.execution.action_driver import services
    from demiflow.execution.outputs import terminals
    from demiflow.execution.journal import run_telemetry
    assert Path(demiflow.__file__).resolve().is_relative_to(Path(__file__).resolve().parents[1])
    runtime = ContractRuntime(tmp_path)
    monkeypatch.setattr(checked, 'action', runtime.checked_action)
    monkeypatch.setattr(services, 'resolve_action_runtime', runtime.resolve)
    monkeypatch.setattr(dataflow_api, 'execute_action', runtime.execute)
    monkeypatch.setattr(terminals, 'deliver_action_result', runtime.deliver)
    monkeypatch.setattr(run_telemetry, 'record_execution_metadata', runtime.metadata)
    yield runtime
    assert runtime.active_scopes == 0
    assert not runtime.directory.exists(), 'a contract double created runtime history'


def iterator(kind):
    source = data.range(7)
    return (source.iter_rows() if kind == 'iter_rows' else source.iter_batches(
        batch_size=2, batch_format='pyarrow', prefetch_batches=0))


@pytest.mark.parametrize('explicit', [False, True])
@pytest.mark.parametrize('kind', ['iter_rows', 'iter_batches'])
@pytest.mark.parametrize('early', [False, True])
def test_original_public_delivery_config_and_successful_cleanup(contract_runtime, explicit, kind, early):
    runtime = contract_runtime
    config = ExecutionConfig(workers=2, partitions=3, batch_rows=7, block_size=5,
        worker_mode='thread', native_resources={'max_row_bytes': 65536}, node_groups={'group': 3})
    runtime.expected_config = config if explicit else None
    with runtime.scope(config, inherited=True) if explicit else nullcontext():
        values = iterator(kind)
        assert runtime.requests == []
        if early:
            next(values)
        else:
            output = list(values)
            assert (output if kind == 'iter_rows' else [row for batch in output for row in batch.to_pylist()]) == [{'id': i} for i in range(7)]
        values.close()
        values.close()
        assert runtime.consumed == ([1 if kind == 'iter_rows' else 2] if early else [7])
    assert len(runtime.requests) == 1
    assert runtime.released == dict(delivery=1, handle=1, metadata=1)
    assert runtime.events.count('scope-exit') == 1


@pytest.mark.parametrize('kind', ['iter_rows', 'iter_batches'])
@pytest.mark.parametrize('step', ['delivery', 'handle', 'metadata'])
def test_unknown_cleanup_retries_same_objects_without_read_or_new_action(contract_runtime, kind, step):
    runtime = contract_runtime
    values = iterator(kind)
    next(values)
    original_request, original_handle = runtime.requests[0], runtime.handle
    runtime.blocked.add(step)
    for _ in range(2):
        with pytest.raises(TimeoutError, match=step):
            values.close()
        assert list(values) == [] and runtime.reads == 1
        assert runtime.active_scopes == 1 and not runtime.consumed
    before = dict(runtime.released)
    runtime.blocked.clear()
    errors = []

    def close_from_another_thread():
        try:
            values.close()
        except BaseException as error:
            errors.append(error)

    closer = threading.Thread(target=close_from_another_thread)
    closer.start(); closer.join(5)
    assert not closer.is_alive() and not errors
    values.close()
    assert runtime.requests == [original_request] and runtime.handle is original_handle
    assert runtime.released == dict(delivery=1, handle=1, metadata=1)
    assert all(runtime.released[name] == count for name, count in before.items())
    assert runtime.consumed == [1 if kind == 'iter_rows' else 2]


@pytest.mark.parametrize('kind', ['iter_rows', 'iter_batches'])
@pytest.mark.parametrize('error_type', [ValueError, TimeoutError, asyncio.CancelledError])
def test_read_failure_timeout_or_cancellation_preserves_error_and_holds(contract_runtime, kind, error_type):
    runtime = contract_runtime
    values = iterator(kind)
    next(values)
    failure = runtime.read_error = error_type('original delivery failure')
    runtime.blocked.add('delivery')
    try:
        with pytest.raises(error_type) as caught:
            next(values)
        assert caught.value is failure and any('pending' in note for note in failure.__notes__)
        assert runtime.active_scopes == 1 and not runtime.consumed
        assert not runtime.released['delivery'] and not runtime.released['handle']
        with pytest.raises(TimeoutError):
            values.close()
    finally:
        runtime.blocked.clear()
        values.close()
    assert ('scope-error', failure) in runtime.events
    assert not runtime.consumed and len(runtime.requests) == 1 and runtime.reads == 2
    assert runtime.released == dict(delivery=1, handle=1, metadata=1)


@pytest.mark.parametrize('stage', ['start', 'delivery'])
@pytest.mark.parametrize('error_type', [ValueError, TimeoutError, asyncio.CancelledError])
def test_initial_failure_does_not_notify_consumption_or_reopen(contract_runtime, stage, error_type):
    runtime = contract_runtime
    failure = error_type('original setup failure')
    setattr(runtime, stage + '_error', failure)
    values = iterator('iter_rows')
    with pytest.raises(error_type) as caught:
        next(values)
    assert caught.value is failure
    values.close()
    assert list(values) == [] and not runtime.consumed and len(runtime.requests) == 1
    assert runtime.released == ({} if stage == 'start' else dict(handle=1, metadata=1))


@pytest.mark.parametrize('explicit', [False, True])
@pytest.mark.parametrize('kind', ['iter_rows', 'iter_batches'])
def test_unstarted_close_does_not_acquire_any_action(contract_runtime, explicit, kind):
    runtime = contract_runtime
    with runtime.scope() if explicit else nullcontext():
        values = iterator(kind)
        values.close(); values.close()
        assert list(values) == []
    assert not runtime.requests and not runtime.events and not runtime.consumed


def test_prior_attempt_port_rejects_late_use_and_keeps_new_attempt_untouched(contract_runtime):
    runtime = contract_runtime
    config = ExecutionConfig(workers=1)
    with runtime.scope(config, attempt=1):
        previous = data.range(7)
    with runtime.scope(config, attempt=2):
        with pytest.raises(DataflowError, match='another or closed run'):
            previous.take_all(max_rows=7, max_bytes=65536)
        assert not runtime.requests
        assert data.range(7).take_all(max_rows=7, max_bytes=65536) == [{'id': i} for i in range(7)]
    assert len(runtime.requests) == 1
    assert runtime.requests[0].worker_host_ref.execution_binding[1] == 2
    assert runtime.consumed == [7]


@pytest.mark.parametrize('kind', ['take', 'take_all'])
def test_default_noniterating_request_keeps_arguments_and_config(contract_runtime, kind):
    runtime = contract_runtime
    source = data.range(7)
    result = source.take(2) if kind == 'take' else source.take_all(max_rows=7, max_bytes=65536)
    assert result == [{'id': i} for i in range(2 if kind == 'take' else 7)]
    request, = runtime.requests
    assert request.action.context.execution is source._executor.execution_config
    assert request.kind == kind and runtime.released == dict(handle=1, metadata=1)
    assert runtime.consumed == [len(result)]


@pytest.mark.parametrize('kind', ['iter_rows', 'iter_batches'])
def test_real_terminal_handle_public_association_survives_cleanup_retry(
        contract_runtime, monkeypatch, kind):
    """Real 02/12 handoff; 03 execution and 15 metadata remain contract doubles."""
    from demiflow.execution.outputs.dataflow_handles import RuntimeActionHandle
    runtime = contract_runtime
    calls = Counter()
    association = []
    original_property = RuntimeActionHandle.execution

    def read_execution(handle):
        execution = original_property.__get__(handle)
        association.append(execution)
        return execution

    monkeypatch.setattr(RuntimeActionHandle, 'execution', property(read_execution))

    def execute(request, *, policy, bounds):
        runtime.requests.append(request)
        subscription = SimpleNamespace(close=lambda: calls.update(['subscription']))
        execution = SimpleNamespace(request=request, subscribe_terminal=lambda: subscription,
            cancel=lambda reason: calls.update(['cancel']), close=lambda: runtime.finish('handle'))
        runtime.handle = RuntimeActionHandle(execution, bounds=bounds)
        return runtime.handle

    monkeypatch.setattr(dataflow_api, 'execute_action', execute)
    values = iterator(kind)
    next(values)
    runtime.blocked.add('handle')
    try:
        with pytest.raises(TimeoutError, match='handle'):
            values.close()
        assert runtime.active_scopes == 1 and not runtime.consumed
        # M02 reads the public property; the metadata provider sees that same
        # association. A successful metadata step must not repeat on retry.
        assert len(association) == 2 and association[0] is association[1]
        with pytest.raises(AttributeError):
            runtime.handle.execution = object()
    finally:
        runtime.blocked.clear()
        values.close()
    assert len(association) == 2 and len(runtime.requests) == 1
    assert calls == dict(cancel=1, subscription=1)
    assert runtime.released == dict(delivery=1, handle=1, metadata=1)
    assert runtime.consumed == [1 if kind == 'iter_rows' else 2]
