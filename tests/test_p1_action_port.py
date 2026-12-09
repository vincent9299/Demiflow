"""P1 lifecycle regression seams, separate from physical engine acceptance."""
from contextlib import contextmanager
from types import SimpleNamespace

import pytest

from demiflow.data import execution_contract as contracts
from demiflow.data.dataset import Dataset, MaterializedDataset
from demiflow.data.datasink import Datasink, FileWriteTarget
from demiflow.data.plan import LogicalPlan
from demiflow.data.sources import ItemsSource
from demiflow.execution.pipeline import checked
from demiflow.execution.executors import dataflow_api
from demiflow.execution.executors import dataset_runtime


@pytest.fixture
def boundary(monkeypatch):
    original_source, bound_source = ItemsSource([{'x': 1}]), ItemsSource([{'x': 2}])
    original_plan, bound_plan = LogicalPlan(), LogicalPlan()
    state = SimpleNamespace(events=[], checks=[], requests=[], observers=[], result=None,
                            original_source=original_source, bound_source=bound_source,
                            original_plan=original_plan, bound_plan=bound_plan,
                            receipt_error=None, schema=None, stream_error=None)

    def completion(kind, value):
        state.events.append((kind, value))
        if kind == 'ran' and state.receipt_error:
            raise state.receipt_error

    @contextmanager
    def action(kind, source, plan, spec=None, *, arguments=None):
        state.checks.append((kind, source, plan, spec, arguments))
        state.events.append(('enter', kind))
        try:
            yield SimpleNamespace(source=bound_source, plan=bound_plan,
                                  value=lambda v: completion('value', v),
                                  materialized=lambda v: completion('materialized', v),
                                  streamed=lambda v: completion('streamed', v),
                                  receipt=lambda v: completion('receipt', v),
                                  consumed=lambda **v: completion('consumed', v),
                                  ran=lambda v: completion('ran', v))
        finally:
            state.events.append(('exit', kind))

    @contextmanager
    def observe(kind, source, plan, executor, **initial):
        item = SimpleNamespace(kind=kind, source=source, plan=plan, initial=initial,
                               rows=0, batches=0, completed=[])
        item.complete = lambda **fields: item.completed.append(fields)
        state.observers.append(item)
        yield item

    def request(executor, source, plan, **values):
        from demiflow.execution.contracts.recovery_contract import RunRef
        original = SimpleNamespace(context=SimpleNamespace(ref=RunRef('/tmp/p1-unopened','run')),
                                   action_id='action-1')
        item = SimpleNamespace(source=source, plan=plan, action=original, **values)
        state.requests.append(item)
        state.events.append(('request', item.kind))
        return item

    def run(request):
        state.events.append(('execute', request.kind))
        return state.result

    class Host:
        def execute(self, request):
            return dataset_runtime.execute_action(self, request)

        def schema(self, source, plan):
            assert source is original_source and plan is original_plan
            return state.schema

    def stream(request, **controls):
        state.events.append(('execute',request.kind))
        if state.stream_error is not None:
            raise state.stream_error
        return state.result

    state.host = Host()
    state.dataset = Dataset(original_source, original_plan, state.host)
    monkeypatch.setattr(checked, 'action', action)
    monkeypatch.setattr(dataflow_api, 'make_action_request', request)
    monkeypatch.setattr(dataflow_api, 'run_dataset_action', run)
    monkeypatch.setattr(dataset_runtime, 'observe_action', observe)
    # This fixture owns the checked-action seam only. Dataset.run's real
    # start/resume admission is covered by test_dataset_run_entry; do not
    # manufacture a real run around this deliberately in-memory Host.
    from demiflow.execution.executors import run_entry
    @contextmanager
    def run_scope(executor, spec, **kwargs):
        yield executor
    monkeypatch.setattr(run_entry, 'dataset_run_scope', run_scope)
    from demiflow.execution.action_driver import stream as dataflow_stream
    monkeypatch.setattr(dataflow_stream,'run_stream_action',stream)
    return state


@pytest.mark.parametrize('method,args,result,arguments,completion', [
    ('take', (1,), [{'x': 1}], {'limit': 1}, 'consumed'),
    ('take_all', (), [{'x': 1}], {'max_rows': 3, 'max_bytes': 65536}, 'value'),
])
def test_action_identity_binding_and_no_added_completion(boundary, method, args, result, arguments, completion):
    state = boundary
    state.result = result
    options = arguments if method == 'take_all' else {}
    assert getattr(state.dataset, method)(*args, **options) is result
    kind, source, plan, _, actual_arguments = state.checks[0]
    assert kind == method
    assert source is state.original_source and plan is state.original_plan
    assert actual_arguments == arguments
    request = state.requests[0]
    assert request.source is state.bound_source and request.plan is state.bound_plan
    completed = [(kind, value) for kind, value in state.events if kind in {'value', 'materialized', 'receipt', 'streamed','consumed','ran'}]
    assert completed == [(completion, {'rows':1} if completion=='consumed' else result)]
    if state.observers:
        observer = state.observers[0]
        assert observer.source is state.original_source and observer.plan is state.original_plan
    if method == 'take_all':
        assert request.arguments == arguments
        assert state.observers[0].completed == [arguments]


def test_materialize_keeps_none_declaration_and_wraps_original_handle(boundary):
    state = boundary
    state.result = SimpleNamespace(row_count=4, blocks=('a', 'b'))
    result = state.dataset.materialize()
    assert isinstance(result, MaterializedDataset)
    assert result._source.handle is state.result
    assert result._executor is state.host
    assert state.checks[0][4] is None
    assert state.requests[0].arguments == {}
    assert ('materialized', state.result) in state.events
    observer = state.observers[0]
    assert (observer.rows, observer.batches, observer.completed) == (4, 2, [{'materialized': True}])


def test_nonfetch_metadata_does_not_open_an_action(boundary):
    assert boundary.dataset.schema() is None
    known = object()
    boundary.schema = known
    assert boundary.dataset.schema() is known
    assert boundary.events == []


@pytest.mark.parametrize('name',['size_bytes','columns','require_columns','run_stream'])
def test_retired_actions_cannot_reopen_an_execution(boundary,name):
    with pytest.raises(AttributeError):
        getattr(boundary.dataset,name)
    assert not boundary.checks and not boundary.requests


@pytest.mark.parametrize('method', ['iter_rows', 'iter_batches'])
def test_delivery_scope_starts_on_first_pull_and_closes_with_iterator(boundary, monkeypatch, method):
    state = boundary
    closed = []
    observed = []

    def rows():
        try:
            yield {'x': 1 if method=='iter_rows' else [1]}
            yield {'x': 2 if method=='iter_rows' else [2]}
        finally:
            closed.append(True)

    def observe(kind, values, source, plan, executor):
        observed.append((kind, source, plan))
        yield from values

    monkeypatch.setattr(dataset_runtime, 'observe_rows' if method == 'iter_rows' else 'observe_batches', observe)
    state.result = rows()
    kwargs = {} if method == 'iter_rows' else dict(batch_size=2, batch_format=None, prefetch_batches=7)
    iterator = getattr(state.dataset, method)(**kwargs)
    assert state.events == []
    assert next(iterator) == {'x': 1 if method=='iter_rows' else [1]}
    assert observed == [(method, state.bound_source, state.bound_plan)]
    assert ('exit', method) not in state.events
    iterator.close()
    assert closed == [True]
    assert state.events[-1] == ('exit', method)
    assert not any(kind == 'value' for kind, _ in state.events)
    assert ('consumed',{'rows':1}) in state.events
    if method == 'iter_batches':
        assert state.checks[0][4] == dict(batch_size=2, batch_format=None, drop_last=False)
        assert state.requests[0].arguments == dict(batch_size=2, batch_format='default', drop_last=False, prefetch_batches=7)


def test_formatted_take_validates_and_routes_through_one_checked_scope(boundary):
    with pytest.raises(ValueError, match='format must be'):
        boundary.dataset.take(format='invalid')
    assert boundary.events == [] and boundary.requests == []
    boundary.result = {'x': [1]}
    assert boundary.dataset.take(2, format='numpy') is boundary.result
    assert boundary.requests[0].arguments == {'limit': 2, 'format': 'numpy'}
    assert boundary.events == [('enter', 'take'), ('request', 'take'), ('execute', 'take'),
                               ('consumed',{'rows':1}), ('exit', 'take')]


def test_datasink_and_file_declarations_use_the_same_checked_source(boundary):
    state = boundary
    from demiflow.data.plan import WriteOp
    state.result = _terminal()
    with pytest.raises(ValueError,match='unsupported Dataset.write mode'):
        state.dataset.write(Datasink(),mode='write')
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    with pytest.raises(DataflowError,match='immutable target identity'):
        state.dataset.write(Datasink(),mode='append')
    class DeclaredSink(Datasink):
        def recovery_identity(self):return {'target':'p1-unopened'}
        def write(self,blocks,context):raise AssertionError('Declaration must not execute the sink')
    for target, mode in ((DeclaredSink(),'append'),(FileWriteTarget('json','/tmp/p1-port-unused'),'create')):
        declaration = state.dataset.write(target,mode=mode)
        assert declaration._source is state.original_source
        operation = declaration._plan.operations[-1]
        assert type(operation) is WriteOp and operation.target is target
        prior = len(state.requests)
        assert declaration.run().committed_output_rows == 1
        assert state.checks[prior][2] is declaration._plan
        assert state.requests[prior].source is state.bound_source
        assert state.requests[prior].plan is state.bound_plan
    assert all(item[0]=='run' for item in state.checks)


def test_stream_controls_keep_objects_outside_checked_arguments(boundary, monkeypatch):
    from demiflow.execution.action_driver import stream as dataflow_stream
    state = boundary
    progress, drain, cancel, stop_file = lambda *_:None, lambda *_:None, object(), object()
    state.result = _terminal()
    seen = []

    def run(request, **kwargs):
        seen.append(kwargs)
        return state.result

    monkeypatch.setattr(dataflow_stream, 'run_stream_action', run)
    result = state.host.execute(contracts.Run(state.original_source, state.original_plan,
                               progress, drain, 5, cancel, 6.0, stop_file))
    assert result.committed_output_rows == state.result.rows
    assert state.checks[0][4] == dict(log_every=5, stall_timeout=6.0, stop_file=str(stop_file))
    assert seen == [dict(on_progress=progress, on_drain=drain, cancellation=cancel,
                         stop_file=stop_file, log_every=5, stall_timeout=6.0,_check_declaration=None)]
    assert ('ran', result) in state.events
    assert not hasattr(contracts,'RunStream')


def _receipt(status='committed'):
    from demiflow.lance.model import LanceWriteReceipt
    from demiflow.errors import make_error
    return LanceWriteReceipt(
        request_hash='request', uri='/tmp/p1-receipt-unused.lance', expected_version=None,
        committed_version=1 if status == 'committed' else None, input_rows=1,
        written_rows=1 if status == 'committed' else None, schema_hash='schema', status=status,
        error=None if status == 'committed' else make_error(module='test', type_name='UnknownCommit', message='unresolved'),
    )


def _terminal(receipt=None):
    from demiflow.execution.contracts.dataflow import TerminalResult
    entries = {} if receipt is None else {'write-node':{
        'commit_id':'confirmed-scope','sink_id':'original-target','status':receipt.status,
        'data':receipt.to_dict()}}
    return TerminalResult('run',1,None,None,None,True,'source_exhausted',entries)


def test_binding_consumed_before_nested_callback_and_original_limits_retained(boundary):
    from demiflow.execution.contracts.dataflow import EXECUTION_LIMITS
    state = boundary
    state.result = _terminal(_receipt())
    callbacks = []

    def before(request):
        callbacks.append(request)
        assert not any(event[0]=='execute' for event in state.events)
        assert dataset_runtime._BINDING.get() is None
        state.dataset.run()

    with dataset_runtime.bind_action_declaration(before, max_rows_per_batch=7):
        result = state.dataset.run()
    assert result.write_receipts == state.result.write_receipts
    assert len(callbacks) == 1
    assert len(state.requests) == 2
    assert state.requests[0].arguments[EXECUTION_LIMITS] == {'inflight_rows': 7}
    assert EXECUTION_LIMITS not in state.requests[1].arguments
    assert all(item[0] == 'run' for item in state.checks)
    assert dataset_runtime._BINDING.get() is None


def test_registration_callback_error_precedes_execution_and_binding_resets(boundary):
    def before(request):
        raise RuntimeError('registration rejected')

    with pytest.raises(RuntimeError, match='registration rejected'):
        with dataset_runtime.bind_action_declaration(before, max_rows_per_batch=7):
            boundary.dataset.run()
    assert len(boundary.requests) == 1
    assert not any(event[0] in ('execute','ran') for event in boundary.events)
    assert dataset_runtime._BINDING.get() is None


def test_confirmed_receipt_is_projected_before_checked_error_without_republication(boundary):
    from demiflow.data.runtime_contract import RuntimeContractError
    state = boundary
    state.result = _terminal(_receipt())
    state.receipt_error = RuntimeContractError('checked result rejected')
    with pytest.raises(RuntimeContractError,match='checked result rejected'):
        state.dataset.run()
    projected = next(value for kind,value in state.events if kind=='ran')
    assert projected.write_receipts == state.result.write_receipts
    assert [event for event in state.events if event[0]=='execute'] == [('execute','run')]


def test_unknown_publication_error_never_becomes_a_run_receipt(boundary):
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    failure = DataflowError('UNKNOWN_EFFECT','original publication has no conclusive receipt')
    boundary.stream_error = failure
    with pytest.raises(DataflowError) as raised:
        boundary.dataset.run()
    assert raised.value is failure
    assert not any(kind in ('ran','receipt','value') for kind,_ in boundary.events)


def test_capture_skips_registration_callback_and_propagates_baseexception(boundary, monkeypatch):
    from demiflow.execution.executors import plan_capture
    state = boundary
    callbacks = []
    monkeypatch.setattr(plan_capture, 'current_capture', lambda: object())

    def capture(request, **controls):
        raise plan_capture._Captured()

    from demiflow.execution.action_driver import stream as dataflow_stream
    monkeypatch.setattr(dataflow_stream, 'run_stream_action', capture)
    with pytest.raises(plan_capture._Captured):
        with dataset_runtime.bind_action_declaration(lambda *args: callbacks.append(args), max_rows_per_batch=3):
            state.dataset.run()
    assert callbacks == []
    assert not any(kind in ('receipt','ran') for kind, _ in state.events)
    assert dataset_runtime._BINDING.get() is None


def test_retired_guard_has_no_public_or_hidden_action_entry(boundary):
    from demiflow import data
    from demiflow.execution.compiler_support.capabilities import require_action
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    assert not hasattr(data, 'require')
    assert not hasattr(dataset_runtime, 'execute_guard')
    with pytest.raises(RecoveryContractError, match='require is retired'):
        require_action('require', {'condition': True, 'message': 'not an action'})
    assert boundary.requests == [] and boundary.events == [] and boundary.checks == []
