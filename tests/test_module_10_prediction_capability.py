"""Compiler admission queries only prediction implementations that exist."""
from types import SimpleNamespace
from dataclasses import replace

import pytest

from demiflow.data.plan import CallableSpec, MapBatchesOp, MapOp
from demiflow.execution.operator_bindings.passive_facts import prediction_consumer_supported
from demiflow.planning.dataflow_compile import compile_kernel_spec
from demiflow.planning.dataflow_policy import resolve_runtime_policy


def test_registered_batch_bridge_is_independent_of_output_cardinality():
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    operation = MapBatchesOp(CallableSpec(lambda rows: rows), 2, 'default', False, None)
    spec = compile_kernel_spec(operation, program_ref=None, bounds=bounds)
    assert prediction_consumer_supported(spec)
    assert spec.configuration['execution_contract']['output_cardinality'] == 'unknown'


def test_ordinary_row_map_and_structural_lookalikes_do_not_claim_prediction():
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    spec = compile_kernel_spec(MapOp(CallableSpec(lambda row: row)), program_ref=None, bounds=bounds)
    assert not prediction_consumer_supported(spec)
    assert not prediction_consumer_supported(SimpleNamespace(kind='MapBatchesOp', configuration={}))


def test_public_row_model_map_uses_original_bound_batch_bridge():
    from demiflow.data.dataset import Dataset
    from demiflow.data.plan import LogicalPlan
    from demiflow.data.sources import ItemsSource
    from test_training_dataflow_plan import recipe, capture

    declared = recipe()
    declared = replace(declared, predictor=replace(declared.predictor,
                        output_cardinality='one_to_one', batch_size=2))
    executor = object()
    training = Dataset(ItemsSource(({'x': 'train'},)), LogicalPlan(), executor)
    holdout = Dataset(ItemsSource(({'x': 'test'},)), LogicalPlan(), executor)
    selection = training.fit(recipe=declared).select(steps=[2])
    compiled = capture(holdout.map(selection))
    node, = (node for node in compiled.graph.nodes if 'predict_step' in node.kernel.configuration)
    kernel = node.kernel
    assert prediction_consumer_supported(kernel)
    assert kernel.kind == 'MapBatchesOp' and kernel.configuration['batch_size'] == 2
    facts = kernel.configuration['execution_contract']
    assert facts['output_cardinality'] == 'one' and facts['batch_membership'] == 'fixed'
    assert not facts['row_local']
    model, = (edge for edge in compiled.graph.value_edges if edge.input_port == 'model')
    assert model.consumer == node.occurrence_id and model.step == 2
    assert model.producer in {job.occurrence_id for job in compiled.graph.jobs}
    with pytest.raises(ValueError, match='one selected step'):
        holdout.map(training.fit(recipe=declared).select(steps=[2, 4]))
    arbitrary = replace(declared, predictor=replace(declared.predictor, output_cardinality='arbitrary'))
    with pytest.raises(ValueError, match='explicit one_to_one'):
        holdout.map(training.fit(recipe=arbitrary).select(steps=[2]))
