"""Public model declarations retain the original 06/10 identity projections."""
from demiflow import data
from demiflow.execution.seal.program_identity import operation_identity
from demiflow.execution.seal.plan_facts import operation_facts
from test_module_02_contract_requirements import recipe, own_checkout


def cache_predicate(value):
    return True


def test_original_identity_and_passive_fact_change_with_cache_configuration(tmp_path):
    source = data.from_items([{'x': 1}])
    model = source.fit(recipe=recipe(cardinality='one_to_one', batch_size=3)).select(steps=[1])
    options = {'cache_dir': tmp_path / 'cache', 'version': 'v1', 'cache_when': cache_predicate}
    first = source.map(model, cache=options)._plan.operations[0]
    second = source.map(model, cache={**options, 'version': 'v2'})._plan.operations[0]
    assert operation_identity(first) != operation_identity(second)
    assert operation_facts(first) != operation_facts(second)
    assert operation_identity(first)['prediction']['cache'] == operation_facts(first)['arguments']['cache']
    uncached = source.map(model)._plan.operations[0]
    assert 'cache' not in operation_identity(uncached)['prediction']
    assert 'cache' not in operation_facts(uncached)['arguments']
    assert not (tmp_path / 'cache').exists()


def test_changing_only_original_predicate_code_changes_identity_without_execution(tmp_path):
    source = data.from_items([{'x': 1}])
    model = source.fit(recipe=recipe(cardinality='one_to_one')).select(steps=[1])
    operation = source.map(model, cache={'cache_dir': tmp_path / 'cache',
        'version': 'v1', 'when': cache_predicate})._plan.operations[0]
    before = operation_identity(operation)
    facts_before = operation_facts(operation)
    original = cache_predicate.__code__
    try:
        cache_predicate.__code__ = original.replace(co_consts=tuple(
            False if value is True else value for value in original.co_consts))
        assert operation_identity(operation) != before
        assert operation_facts(operation) != facts_before
    finally:
        cache_predicate.__code__ = original
    assert not (tmp_path / 'cache').exists()
