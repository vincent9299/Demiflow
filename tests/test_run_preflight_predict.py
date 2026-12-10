"""Run preflight of a prompt answered by a fitted model: passive checks, nothing constructed."""
from dataclasses import replace

import pytest

from demiflow import data
from demiflow.data.training import prompt_model_selection
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.planning.dataflow_compile import validate_run_plan
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from demiflow.planning.dataflow_training import validate_model_selection
from test_training_dataflow_plan import recipe, scored


def _answering(steps=(2, 4), **responder):
    config = recipe()
    if responder:
        config = replace(config, responder=replace(config.responder, **responder))
    rows = data.from_items([{'x': 'text'}])
    return scored(rows, rows.fit(recipe=config).select(steps=list(steps)))


def _selection(dataset):
    selection = prompt_model_selection(dataset._plan.operations[-1])
    assert selection is not None
    return selection


def test_preflight_accepts_selected_model_without_constructing_trainer_or_responder(monkeypatch):
    import test_training_dataflow_plan as module
    def forbidden(*args, **kwargs):
        raise AssertionError('preflight constructed a trainer or responder')
    monkeypatch.setattr(module.Responder, '__init__', forbidden)
    dataset = _answering()
    validate_run_plan(dataset._plan, source=dataset._source)
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    validate_model_selection(_selection(dataset), bounds=bounds)


def test_preflight_keeps_the_selected_model_count_bound():
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    with pytest.raises(DataflowError, match='selected model count'):
        validate_model_selection(_selection(_answering()), bounds=replace(bounds, max_partitions=1))


def test_preflight_rejects_invalid_responder_native_options():
    with pytest.raises((ValueError, TypeError, DataflowError)):
        dataset = _answering(native_options={'ray': {'unknown_option': 1}})
        validate_run_plan(dataset._plan, source=dataset._source)
