"""Checked multi-input rebinding preserves original PlanInput execution owners."""
from demiflow import data
from demiflow.data.dataset import Dataset
from demiflow.data.plan import LogicalPlan
from demiflow.execution.pipeline import checked


def test_checked_union_rebinding_keeps_view_owner_without_constructing_dataset(monkeypatch):
    main, prefix = data.from_items([]), data.from_items([{'id': 1}])
    original = prefix.union(main, ordered=True)._source
    rebound_source = object()
    owner = checked.CheckedExecution.__new__(checked.CheckedExecution)
    owner.nodes = {'union': {'kind': 'union', 'parameters': {}, 'normalized_parameters': {'ordered': True}},
                   'prefix': {'kind': 'from_items'}, 'main': {'kind': 'from_items'}}
    owner.parents = {'union': ['prefix', 'main']}
    owner.values = {}
    owner._match = lambda *args, **kwargs: None
    calls = []
    def plan(source, current, identity, depth):
        calls.append((source, current, identity))
        return (rebound_source if identity == 'prefix' else source), current
    owner.plan = plan
    def forbidden(*args, **kwargs):
        raise AssertionError('checking input declarations must not construct an SDK Dataset')
    monkeypatch.setattr(Dataset, '__init__', forbidden)
    source, result_plan = owner._source(original, 'union', 0)
    assert result_plan == LogicalPlan() and source.ordered
    assert source.inputs[0].source is rebound_source and source.inputs[1].source is main._source
    assert [item.executor for item in source.inputs] == [item.executor for item in original.inputs]
    assert [item[2] for item in calls] == ['prefix', 'main']
