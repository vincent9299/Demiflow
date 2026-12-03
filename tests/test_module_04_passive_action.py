"""Preview compiles original declarations without borrowing a runtime request."""
from dataclasses import fields, replace

import pytest

from demiflow.data.plan import AggregateOp, CallableSpec, LogicalPlan, MapOp, MapStreamOptions
from demiflow.data.sources import ItemsSource
from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileAction, CompileInputs
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.planning.dataflow_compile import capture_graph, explain_action, lower_action, revalidate_action
from demiflow.planning.dataflow_policy import resolve_runtime_policy


def action(*operations, kind='run', arguments=None):
    return CompileAction(kind=kind, source=ItemsSource(({'x': 1},)),
                         plan=LogicalPlan(operations), arguments=arguments or {}, action_id='preview')


def test_passive_capture_requires_explicit_inputs_and_never_resolves_live_context(monkeypatch):
    from demiflow.execution.compiler_support import dataflow_compile_inputs
    monkeypatch.setattr(dataflow_compile_inputs, 'compile_inputs',
                        lambda *a, **k: pytest.fail('passive capture resolved a live context'))
    policy, bounds = resolve_runtime_policy({}, {}, provider='local')
    request = action()
    with pytest.raises(DataflowError, match='explicit CompileInputs'):
        lower_action(request, bounds=bounds)
    observed = []
    compiled = lower_action(request, bounds=bounds, inputs=CompileInputs(), on_compiled=observed.append)
    assert compiled.graph == capture_graph(request, bounds=bounds, inputs=CompileInputs()).graph
    assert len(observed) == 1 and compiled.graph.terminals
    explained = capture_graph(request, bounds=bounds, inputs=CompileInputs(), _explain=True)
    assert not any(node.kind == 'terminal' for node in explained.graph.nodes)
    assert explain_action(request, bounds=bounds, inputs=CompileInputs(), policy=policy)
    with pytest.raises(DataflowError, match='original control replay'):
        revalidate_action(request, bounds=bounds, inputs=CompileInputs(control_replay=()))


def test_passive_carrier_has_no_runtime_authority_and_freezes_arguments():
    request = action(kind='take', arguments={'limit': 0, 'format': 'rows'})
    assert {f.name for f in fields(request)} == {
        'kind', 'source', 'plan', 'arguments', 'action_id', 'sink', 'programs'}
    assert request.sink is None and request.programs == ()
    with pytest.raises(TypeError):
        request.arguments['limit'] = 1
    with pytest.raises(TypeError):
        replace(request, worker_host_ref='invented')
    nested = replace(request, arguments={'limit': 0, 'metadata': {'values': [1]}})
    assert replace(nested, action_id='second').arguments == nested.arguments
    with pytest.raises(TypeError):
        nested.arguments['metadata']['values'] = ()
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    compiled = lower_action(request, bounds=bounds, inputs=CompileInputs())
    source, = (d.source_spec for d in compiled.declarations)
    assert type(source) is ItemsSource and source.items == ()
    with pytest.raises(DataflowError, match='non-negative integer'):
        replace(request, arguments={'limit': True})


def identity(row):
    return row


def test_passive_capture_keeps_original_execution_declaration_bindings():
    request = action(MapOp(CallableSpec(identity), stream_options=MapStreamOptions(node_concurrency=2)))
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    first = lower_action(request, bounds=bounds, inputs=CompileInputs())
    assert first.control_bindings
    replay = lower_action(request, bounds=bounds,
                          inputs=CompileInputs(control_declarations=first.control_bindings))
    assert replay.graph == first.graph and not replay.control_bindings


def test_passive_aggregate_uses_explicit_original_batch_limit():
    from demiflow.data.aggregate import Count
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    compiled = lower_action(action(AggregateOp((Count(),))), bounds=bounds,
                            inputs=CompileInputs(aggregate_batch_rows=7))
    aggregate, = (n.kernel for n in compiled.graph.nodes if n.kernel.kind == 'AggregateOp')
    assert aggregate.configuration['aggregate_batch_rows'] == 7
    with pytest.raises(DataflowError, match='positive original limit'):
        CompileInputs(aggregate_batch_rows=True)
