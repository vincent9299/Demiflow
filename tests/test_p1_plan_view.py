"""PlanInput remains structural; SDK admission cannot rewrite a Dataset plan."""
from dataclasses import replace
from demiflow import data
from demiflow.data.dataset import Dataset
from demiflow.data.plan import LogicalPlan
from demiflow.execution.pipeline import checked


def test_union_plan_view_keeps_owner_without_constructing_dataset(monkeypatch):
    main, prefix = data.from_items([]), data.from_items([{'id': 1}])
    original = prefix.union(main, ordered=True)._source
    rebound_source = object()
    def forbidden(*args, **kwargs):
        raise AssertionError('a structural PlanInput replacement must not construct an SDK Dataset')
    monkeypatch.setattr(Dataset, '__init__', forbidden)
    item = original.inputs[0]
    rebound = replace(item, source=rebound_source, plan=LogicalPlan())
    assert rebound.source is rebound_source and rebound.plan == LogicalPlan()
    assert rebound.executor is item.executor
    assert original.inputs[0].source is prefix._source
    assert original.inputs[1].source is main._source
    assert not hasattr(checked, 'CheckedExecution')
    assert not hasattr(checked._ExecutionObservations, 'plan')
