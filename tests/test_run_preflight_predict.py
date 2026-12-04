"""Run preflight checks a PredictOp exactly as graph capture lowers it, without running it."""
from dataclasses import replace

import pytest

from demiflow import data
from demiflow.data.plan import PredictOp
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.planning.dataflow_compile import validate_run_plan
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from demiflow.planning.dataflow_training import validate_predict_declaration
from test_training_dataflow_plan import recipe


def _predicting(steps=(2, 4), **predictor):
    config = recipe()
    if predictor:
        config = replace(config, predictor=replace(config.predictor, **predictor))
    rows = data.from_items([{'x': 'text'}])
    return rows.map_batches(rows.fit(recipe=config).select(steps=list(steps)))


def _predict(dataset):
    op, = (op for op in dataset._plan.operations if type(op) is PredictOp)
    return op


def test_preflight_accepts_selected_predictor_without_constructing_trainer_or_model(monkeypatch):
    import test_training_dataflow_plan as module
    def forbidden(*args, **kwargs):
        raise AssertionError('preflight constructed a trainer or predictor')
    monkeypatch.setattr(module.Predictor, '__init__', forbidden)
    dataset = _predicting()
    validate_run_plan(dataset._plan, source=dataset._source)
    bounds = resolve_runtime_policy({}, {}, provider='local')[1]
    kernel, batch = validate_predict_declaration(_predict(dataset), bounds=bounds)
    assert batch.batch_size == recipe().predictor.batch_size and kernel.inputs


def test_preflight_keeps_the_selected_model_count_bound():
    bounds = resolve_runtime_policy({}, {}, provider='local')[1]
    with pytest.raises(DataflowError) as refused:
        validate_predict_declaration(_predict(_predicting()), bounds=replace(bounds, max_partitions=1))
    assert refused.value.code == 'BUDGET_EXCEEDED'


def test_preflight_rejects_invalid_predictor_native_options():
    with pytest.raises((DataflowError, ValueError, TypeError)):
        dataset = _predicting(native_options={'ray': {'unknown_option': 1}})
        validate_run_plan(dataset._plan, source=dataset._source)
