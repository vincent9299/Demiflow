"""The compiler proves model dependencies against the producing fit declaration."""
from dataclasses import replace

import pytest

from demiflow.data.dataset import Dataset
from demiflow.data.plan import LogicalPlan
from demiflow.data.sources import ItemsSource
from demiflow.data.training import ModelSelection
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_codec import compute_graph_digest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.planning.dataflow_compile import validate_graph, validate_run_plan
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from test_training_dataflow_plan import capture, recipe


def rows():
    return Dataset(ItemsSource(({'x': 'text'},)), LogicalPlan(), object())


@pytest.mark.parametrize('as_parent', [False, True])
def test_unsaved_model_selection_is_rejected_during_real_capture(as_parent):
    dataset = rows()
    fitted = dataset.fit(recipe=recipe())
    # ModelSelection is also a declaration type. Compiling it must not rely on
    # the convenience FitRef.select method having already checked membership.
    selection = ModelSelection(fitted.declaration, (3,))
    if as_parent:
        selection = dataset.fit(recipe=recipe(), resume_from=selection).select(steps=[4])
    predicted = dataset.map_batches(selection)
    with pytest.raises(DataflowError, match='saved step'):
        capture(predicted)
    with pytest.raises(DataflowError, match='saved step'):
        validate_run_plan(predicted._plan, source=predicted._source)


def recheck(graph):
    graph = replace(graph, dag_id=compute_graph_digest(graph))
    validate_graph(graph, bounds=resolve_runtime_policy({}, {}, provider='local')[1])


def test_model_format_must_match_the_original_fit_producer():
    dataset = rows()
    graph = capture(dataset.map_batches(dataset.fit(recipe=recipe()).select(steps=[2]))).graph
    node = next(node for node in graph.nodes if 'predict_step' in node.kernel.configuration)
    forged = replace(node, kernel=replace(node.kernel, configuration={
        **thaw_json(node.kernel.configuration), 'predict_model_format': 'different-format'}))
    with pytest.raises(DataflowError, match='model format'):
        recheck(replace(graph, nodes=tuple(forged if n is node else n for n in graph.nodes)))


@pytest.mark.parametrize('malformed', [None, [], 1])
def test_fit_semantics_shape_has_a_contract_error(malformed):
    dataset = rows()
    graph = capture(dataset.map_batches(dataset.fit(recipe=recipe()).select(steps=[2]))).graph
    job, = graph.jobs
    changed = replace(job, configuration={**thaw_json(job.configuration), 'semantics': malformed})
    with pytest.raises(DataflowError, match='fit semantics'):
        recheck(replace(graph, jobs=(changed,)))


def test_saved_steps_and_parent_bindings_still_capture_without_running_models():
    dataset = rows()
    first = dataset.fit(recipe=recipe()).select(steps=[2])
    second = dataset.fit(recipe=recipe(), resume_from=first).select(steps=[4, 2])
    graph = capture(dataset.map_batches(second)).graph
    recheck(graph)
    assert [edge.step for edge in graph.value_edges if edge.input_port == 'model'] == [4, 2]
    assert [edge.step for edge in graph.value_edges if edge.input_port == 'parent'] == [2]
