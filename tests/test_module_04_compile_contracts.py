"""Compiler boundaries reject implicit runtime context and traverse value inputs."""
from dataclasses import replace
from types import SimpleNamespace

import pytest

from demiflow.data.plan import FitDeclaration, LogicalPlan, PredictOp, SelectColumnsOp
from demiflow.data.sources import ItemsSource
from demiflow.data.training import ModelSelection
from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileAction, CompileInputs
from demiflow.execution.contracts.dataflow import ActionRequest, thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.planning.dataflow_compile import capture_graph, iter_declared_operations, lower_action, revalidate_action
from demiflow.planning.dataflow_configuration import _SCHEMA_ONLY, report_configuration_stage
from demiflow.planning.dataflow_policy import resolve_runtime_policy


def request():
    return CompileAction(kind='run', source=ItemsSource(({'x': 1},)), plan=LogicalPlan(),
                         arguments={}, action_id='m04')


def history_request():
    # A typed DTO fixture tests compiler replay only. No Driver authenticates
    # or uses this token; real host authority belongs to 01/03 integration tests.
    from demiflow.execution.contracts.dataflow import WorkerHostRef
    host = WorkerHostRef('local', None, ('history', 1, 'fence', 'a' * 64), object())
    return ActionRequest('run', ItemsSource(({'x': 1},)), LogicalPlan(), {}, None, (),
                         host, SimpleNamespace(action_id='m04'))


@pytest.mark.parametrize('mode', ['unknown', '', None, True, [], {}])
def test_unknown_worker_mode_is_not_silently_process(mode):
    with pytest.raises(DataflowError, match='worker_mode'):
        resolve_runtime_policy({'worker_mode': mode}, {}, provider='local')


def test_history_requires_explicit_original_replay():
    with pytest.raises(TypeError):
        revalidate_action(history_request(), bounds=resolve_runtime_policy({}, {}, provider="local")[1])
    with pytest.raises(DataflowError, match='original control replay'):
        revalidate_action(history_request(), bounds=resolve_runtime_policy({}, {}, provider="local")[1], inputs=CompileInputs())
    original = lower_action(history_request(), bounds=resolve_runtime_policy({}, {}, provider="local")[1], inputs=CompileInputs())
    replay = revalidate_action(history_request(), bounds=resolve_runtime_policy({}, {}, provider="local")[1], inputs=CompileInputs(control_replay=()))
    assert replay.graph == original.graph


@pytest.mark.parametrize('entry', [capture_graph, lower_action])
def test_schema_has_closed_inputs_and_no_callback(entry):
    req = request()
    kwargs = dict(source=req.source, plan=req.plan, bounds=resolve_runtime_policy({}, {}, provider="local")[1], inputs=CompileInputs(),
                  _configuration_purpose=_SCHEMA_ONLY)
    with pytest.raises(DataflowError, match='callback'):
        entry(None, **kwargs, on_compiled=lambda value: pytest.fail('static callback ran'))
    with pytest.raises(DataflowError, match='CompileInputs'):
        entry(None, **{**kwargs, 'inputs': SimpleNamespace(report=None)})
    with pytest.raises(DataflowError, match='SourcePlan'):
        entry(None, **{**kwargs, 'source': object()})
    with pytest.raises(DataflowError, match='ActionRequest'):
        entry(SimpleNamespace(kind='run'), bounds=resolve_runtime_policy({}, {}, provider="local")[1])
    compiled = entry(None, **kwargs)
    assert not compiled.graph.terminals
    assert compiled.schema_result_occurrence in {n.occurrence_id for n in compiled.graph.nodes}


def test_schema_rejects_qualified_binding_corruption():
    compiled = lower_action(request(), bounds=resolve_runtime_policy({}, {}, provider="local")[1], inputs=CompileInputs())
    node = compiled.graph.nodes[0]
    corrupt = replace(node, kernel=replace(node.kernel, configuration={
        **thaw_json(node.kernel.configuration), 'occurrence_id': 'f' * 64}))
    with pytest.raises(DataflowError, match='occurrence_binding'):
        report_configuration_stage((corrupt,), (), action_id='m04', stage='final',
                                   edge_count=0, _purpose=_SCHEMA_ONLY)


def test_traversal_counts_operations_in_one_plan():
    plan = LogicalPlan((SelectColumnsOp(('x',)),) * 5)
    with pytest.raises(DataflowError, match='node budget'):
        tuple(iter_declared_operations(ItemsSource(()), plan, bounds=replace(resolve_runtime_policy({}, {}, provider="local")[1], max_nodes=5)))


def test_traversal_visits_train_monitor_parent_and_reuses_shared_input():
    source = ItemsSource(())
    train, monitor, previous = (SelectColumnsOp((name,)) for name in ('train', 'monitor', 'parent'))
    train_plan = LogicalPlan((train,))
    parent = FitDeclaration((('train', source, LogicalPlan((previous,))),), None, None, None, None)
    fit = FitDeclaration((('train', source, train_plan), ('monitor', source, LogicalPlan((monitor,))),
                          ('shared', source, train_plan)), None, None, None, ModelSelection(parent, (1,)))
    predict = PredictOp(fit, (1,), {}, {})
    assert tuple(iter_declared_operations(source, LogicalPlan((predict,)), bounds=resolve_runtime_policy({}, {}, provider="local")[1])) == (
        predict, train, monitor, previous)
    object.__setattr__(parent, 'parent', ModelSelection(fit, (1,)))
    with pytest.raises(DataflowError, match='cycle'):
        tuple(iter_declared_operations(source, LogicalPlan((predict,)), bounds=resolve_runtime_policy({}, {}, provider="local")[1]))


def test_consumption_terminal_cannot_resurrect_sink_program():
    with pytest.raises(DataflowError, match='sink'):
        lower_action(replace(history_request(), sink=object()), bounds=resolve_runtime_policy({}, {}, provider='local')[1],
                     inputs=CompileInputs())


@pytest.mark.parametrize('cardinality,expected', [('one_to_one', 'one'), ('arbitrary', 'unknown')])
def test_predictor_cardinality_is_unique_and_does_not_claim_row_local(cardinality, expected):
    from demiflow.data.dataset import Dataset
    from test_training_dataflow_plan import recipe
    declaration = recipe()
    declaration = replace(declaration, predictor=replace(declaration.predictor, output_cardinality=cardinality))
    ds = Dataset(ItemsSource(({'x': 's'},)), LogicalPlan(), object())
    predicted = ds.map_batches(ds.fit(recipe=declaration).select(steps=[2]))
    req = replace(request(), source=predicted._source, plan=predicted._plan)
    compiled = lower_action(req, bounds=resolve_runtime_policy({}, {}, provider='local')[1], inputs=CompileInputs())
    kernel = next(n.kernel for n in compiled.graph.nodes if 'predict_step' in n.kernel.configuration)
    facts = kernel.configuration['execution_contract']
    assert facts['output_cardinality'] == expected
    assert facts['batch_membership'] == 'fixed' and not facts['row_local']
    assert 'predict_output_cardinality' not in kernel.configuration
