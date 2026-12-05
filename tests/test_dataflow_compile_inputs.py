"""The compiler's inputs are explicit: request, bounds and CompileInputs.

``compile_inputs(request)`` is the one place that reads the frozen execution inputs
and binds the report context. ``lower_action`` resolves it once at entry when the
caller passes none, and uses exactly what it is given when the caller passes one.
"""
from demiflow.execution import ExecutionConfig
import os

import pytest

from demiflow import data
from demiflow.execution.executors.dataflow_api import action_execution_inputs
from demiflow.execution.pipeline import checked
from demiflow.execution.contracts.dataflow import ActionExecutionInputs, ActionRequest, WorkerHostRef
from demiflow.execution.contracts.dataflow_codec import encode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileDefaults, CompileInputs, ReportBindings, compile_inputs
from demiflow.planning.dataflow_compile import lower_action
from demiflow.planning.dataflow_policy import resolve_runtime_policy

import compile_contract_corpus as corpus
from compile_contract_functions import batch, identity, keep

BOUNDS = resolve_runtime_policy({}, {}, provider='local')[1]


def _request(dataset, kind='take', arguments=None, executor=None, action_id='inputs'):
    action = type('Action', (), {'action_id': action_id})()
    # This DTO fixture exercises frozen compiler inputs only. It is never
    # passed to the Driver as an admitted host; the public entry test below
    # obtains and authenticates its actual host through RunContext.
    host = WorkerHostRef('local', None, ('inputs', 1, 'fence', 'a' * 64), object())
    return ActionRequest(kind=kind, source=dataset._source, plan=dataset._plan,
                         arguments={'limit': 2} if arguments is None else arguments, sink=None, programs=(),
                         worker_host_ref=host, action=action, execution=action_execution_inputs(executor))


def _bytes(compiled):
    return encode_wire(compiled.graph, type_name='DataflowGraph', bounds=BOUNDS)


def _configuration(compiled, kind):
    return next(node.kernel.configuration for node in compiled.graph.nodes if node.kernel.kind == kind)


def test_compile_defaults_come_from_the_sdk_projection():
    from demiflow.execution.executors.base import DatasetExecutor
    assert action_execution_inputs(None) == action_execution_inputs(DatasetExecutor())
    dataset = data.from_items([])
    for name, expected in (
        ('local', CompileDefaults(batch_rows=512, partitions=3, block_size=256)),
        ('block_only', CompileDefaults(block_size=128)),
        ('local_without_rows', CompileDefaults(block_size=64)),
    ):
        request = _request(dataset, executor=corpus.EXECUTORS[name]())
        assert compile_inputs(request).defaults == expected


def test_fallbacks_are_the_ones_the_compiler_applied_before():
    assert CompileDefaults().map_batch_size is None and CompileDefaults().task_batch_rows == 8192
    assert CompileDefaults(batch_rows=512, block_size=64).map_batch_size == 512
    assert CompileDefaults(batch_rows=0, block_size=64).map_batch_size == 64      # zero falls through, as 'or' did
    assert CompileDefaults(batch_rows=None, block_size=64).task_batch_rows == 8192  # the block size never sets task rows
    assert CompileDefaults(batch_rows=512).task_batch_rows == 512


def test_resolution_uses_the_frozen_inputs_and_the_report_context():
    dataset = data.from_items([{'x': 1}]).map_batches(batch)
    assert compile_inputs(_request(dataset)).defaults == CompileDefaults(block_size=256)
    resolved = compile_inputs(_request(dataset, executor=corpus.EXECUTORS['local']()))
    assert resolved.defaults == CompileDefaults(batch_rows=512, partitions=3, block_size=256) and resolved.report is None
    token = checked._CURRENT.set(corpus.report_for(dataset._source, dataset._plan, 'inputs'))
    try:
        assert compile_inputs(_request(dataset)).report is None
        report = ReportBindings(checked.current())
        assert compile_inputs(_request(dataset), report_bindings=report).report is report
    finally:
        checked._CURRENT.reset(token)
    assert compile_inputs(_request(dataset)).report is None


def test_source_schema_is_lazy_and_shared_leaf_is_inspected_once(monkeypatch):
    import pyarrow as pa
    import demiflow.planning.dataflow_compile as compiler
    from demiflow.execution.sources.materialized_input import literal_schema
    source = data.from_arrow(pa.table({'x': [1, 2]}))
    request = _request(source.union(source))
    expected = _bytes(lower_action(request, bounds=BOUNDS))
    assert CompileInputs().source_schema is literal_schema
    assert compile_inputs(request).source_schema is literal_schema
    events = []
    semantic = compiler._source_semantic_facts
    def facts(value):
        events.append(('semantic', value))
        return semantic(value)
    def schema(value, *, bounds):
        events.append(('schema', value))
        return literal_schema(value, bounds=bounds)
    def no_ambient_context():
        raise AssertionError('explicit compile inputs must not read ambient context')
    monkeypatch.setattr(compiler, '_source_semantic_facts', facts)
    monkeypatch.setattr(checked, 'current', no_ambient_context)
    inputs = CompileInputs(source_schema=schema)
    assert events == []
    compiled = lower_action(request, bounds=BOUNDS, inputs=inputs)
    assert events == [('semantic', source._source), ('schema', source._source),
                      ('semantic', request.source)]
    assert _bytes(compiled) == expected


def test_empty_take_and_invalid_terminal_never_inspect_original_source():
    from dataclasses import replace
    import pytest
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.sources.materialized_input import literal_schema
    source = data.from_items([{'x': 1}])
    seen = []
    def schema(value, *, bounds):
        seen.append(value)
        assert value is not source._source
        return literal_schema(value, bounds=bounds)
    inputs = CompileInputs(source_schema=schema)
    request = _request(source, arguments={'limit': 0})
    lower_action(request, bounds=BOUNDS, inputs=inputs)
    assert len(seen) == 1
    seen.clear()
    with pytest.raises(DataflowError, match='ActionRequest.kind must be one of'):
        lower_action(replace(request, kind='write_datasink'), bounds=BOUNDS, inputs=inputs)
    assert seen == []


def test_explicit_inputs_are_used_instead_of_the_surroundings():
    dataset = data.from_items([{'x': 1}]).map_batches(batch).random_shuffle(seed=1).map(identity).filter(keep)
    ambient = _request(dataset, executor=corpus.EXECUTORS['local']())
    plain = _request(dataset)
    # Omitted: resolved from the request's action.
    resolved = lower_action(ambient, bounds=BOUNDS)
    assert _configuration(resolved, 'MapBatchesOp')['default_batch_size'] == 512
    assert _configuration(resolved, 'RandomShuffleOp')['num_blocks'] == 3
    assert _configuration(resolved, 'FilterOp')['task_batch_rows'] == 512
    # Given: the request's default inputs are not consulted.
    given = lower_action(ambient, bounds=BOUNDS, inputs=CompileInputs(CompileDefaults(batch_rows=7, partitions=2)))
    assert _configuration(given, 'MapBatchesOp')['default_batch_size'] == 7
    assert _configuration(given, 'RandomShuffleOp')['num_blocks'] == 2
    assert _configuration(given, 'FilterOp')['task_batch_rows'] == 7
    empty = lower_action(ambient, bounds=BOUNDS, inputs=CompileInputs())
    assert 'default_batch_size' not in _configuration(empty, 'MapBatchesOp')
    assert _configuration(empty, 'RandomShuffleOp')['num_blocks'] is None
    assert _configuration(empty, 'FilterOp')['task_batch_rows'] == 8192
    for compiled in (resolved, given, empty):
        ordinary_map = _configuration(compiled, 'MapOp')
        assert ordinary_map['streaming_map'] is True
        assert 'task_batch_rows' not in ordinary_map
    assert _bytes(empty) == _bytes(lower_action(plain, bounds=BOUNDS, inputs=CompileInputs()))
    # The same value, resolved or given, compiles to the same bytes.
    assert _bytes(lower_action(plain, bounds=BOUNDS, inputs=compile_inputs(ambient))) == _bytes(resolved)


def test_report_bindings_come_from_the_given_inputs_only():
    dataset = data.from_items([{'x': 1}]).map(identity).filter(keep)
    request = _request(dataset)
    report = ReportBindings(corpus.report_for(dataset._source, dataset._plan, 'inputs'))
    assert lower_action(request, bounds=BOUNDS).report_bindings == ()
    bound = lower_action(request, bounds=BOUNDS, inputs=CompileInputs(report=report))
    assert [b['report_node_id'] for b in bound.report_bindings] == [
        'report-source-0', 'report-operation-1', 'report-operation-2', 'inputs']
    assert [b['mode'] for b in bound.report_bindings] == ['execute'] * 4
    occurrences = [node.occurrence_id for node in bound.graph.nodes]
    assert [b['occurrence_id'] for b in bound.report_bindings] == occurrences
    # An active report context is ignored when the caller says there is no report.
    token = checked._CURRENT.set(corpus.report_for(dataset._source, dataset._plan, 'inputs'))
    try:
        assert lower_action(request, bounds=BOUNDS, inputs=CompileInputs()).report_bindings == ()
        assert lower_action(request, bounds=BOUNDS).report_bindings == ()
    finally:
        checked._CURRENT.reset(token)
    # The report never changes the graph.
    assert _bytes(bound) == _bytes(lower_action(request, bounds=BOUNDS))


def test_report_questions_read_the_context_lazily():
    """A context is only asked what the plan needs, when it needs it; nothing is copied up front."""
    class Context:
        def __init__(self):
            self.asked = []

        def __getattr__(self, name):
            assert name in {'source_bindings', 'operation_bindings', 'active'}
            self.asked.append(name)
            return None if name == 'active' else {}
    context = Context()
    bindings = ReportBindings(context)
    assert context.asked == []
    assert bindings.source(object()) is None and context.asked == ['source_bindings']
    assert bindings.operation(object()) is None and context.asked[-1] == 'operation_bindings'
    assert bindings.action('a') is None
    assert context.asked == ['source_bindings', 'operation_bindings', 'active']
    context.active = 'a'                          # admission after the view was constructed
    assert bindings.action('a') == ('a', 'a', 0)
    assert bindings.action('other-action') is None
    context.active = None                        # completion is also seen without a snapshot
    assert bindings.action('a') is None


def test_action_execution_inputs_reject_invalid_values_and_freeze_limits():
    limits = {'memory_bytes': 128 << 20}
    native = {'batch_rows': 32}
    inputs = ActionExecutionInputs(limits=limits, native_resources=native,
                                   explicit_limits=frozenset(limits))
    limits['memory_bytes'] = 256 << 20
    native['batch_rows'] = 64
    assert inputs.limits['memory_bytes'] == 128 << 20
    assert inputs.native_resources['batch_rows'] == 32
    with pytest.raises(DataflowError, match='explicit worker mode requires a mode'):
        ActionExecutionInputs(worker_mode_explicit=True)
    with pytest.raises(DataflowError, match='unknown native resource limit'):
        ActionExecutionInputs(native_resources={'vendor_object': object()})


def test_public_sdk_action_passes_driver_local_inputs_and_runs_in_requested_process(tmp_path, monkeypatch):
    from demiflow.execution.executors import dataflow_api
    from demiflow.execution.pipeline.run_context import RunContext

    from demiflow.execution.action_driver.dataflow import DataflowExecution

    requests, workers = [], []
    execute = dataflow_api.execute_action
    handle = DataflowExecution._handle_event

    def observe_worker(execution, event):
        result = handle(execution, event)
        if event.kind == 'work_started':
            workers.append(event.payload['worker_process_id'])
        return result

    monkeypatch.setattr(DataflowExecution, '_handle_event', observe_worker)

    def observe_request(request, **options):
        requests.append(request)
        return execute(request, **options)

    monkeypatch.setattr(dataflow_api, 'execute_action', observe_request)
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(
        workers=1, partitions=1, batch_rows=3, worker_mode='process')):
        dataset = data.from_items([{'x': 1}, {'x': 2}]).map(identity)
        assert dataset.take_all(max_rows=1_000_000, max_bytes=1024**3) == [{'x': 1}, {'x': 2}]
        metadata = dataset._executor._last_metadata
        stats = {**metadata.diagnostics, 'rows_output': metadata.rows_output}
    (request,) = requests
    assert not hasattr(request, 'executor')
    assert request.execution.worker_mode == 'process'
    assert request.execution.batch_rows == 3
    assert compile_inputs(request).defaults.partitions == 1
    assert stats['rows_output'] == 2
    assert workers and all(pid != os.getpid() for pid in workers)
    assert 'workers_used' not in stats   # optional diagnostics are not the business result
    with pytest.raises(DataflowError):
        encode_wire(request, type_name='ActionRequest', bounds=BOUNDS)
