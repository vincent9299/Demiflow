"""Cold domain facts preserve identity and never run factories or descriptors."""
from dataclasses import replace

import pytest

from demiflow import data
from demiflow.data.plan import MapOp, CallableSpec
from demiflow.execution.contracts.dataflow import Bounds
from demiflow.execution.operator_bindings.passive_facts import operator_declaration_facts, operator_identity_facts
from demiflow.execution.compiler_support.operator_policy import operator_lifecycle_facts
from demiflow.execution.seal.program_identity import describe
from test_runtime_v3_c import make


class SyncOwner:
    def __init__(self):
        raise AssertionError('cold facts constructed a business owner')
    def start(self):
        raise AssertionError('cold facts started the owner')
    def close(self):
        raise AssertionError('cold facts closed the owner')
    def __call__(self, row):
        return row


class DescriptorOwner:
    @property
    def start(self):
        raise AssertionError('descriptor was executed')
    def __getattribute__(self, name):
        raise AssertionError('user attribute access was executed')
    def __call__(self, row):
        return row


def test_static_lifecycle_includes_sync_and_does_not_construct():
    value = operator_lifecycle_facts(SyncOwner)
    assert value == {'schema': 'demiflow.operator_lifecycle.v1', 'resolution': 'static',
        'hooks': dict(start=True, astart=False, astop=False, close=True, aclose=False)}
    assert not any(operator_lifecycle_facts(object.__new__(DescriptorOwner))['hooks'].values())
    assert operator_lifecycle_facts(SyncOwner, after_construct=True)['hooks'] == dict.fromkeys(value['hooks'])


def test_function_lifecycle_attributes_are_not_actor_hooks():
    def business(row):
        return row
    business.start = lambda: pytest.fail('function attribute must not run')
    assert not any(operator_lifecycle_facts(business)['hooks'].values())


def test_public_declaration_preserves_unknown_memory_and_has_real_lifecycle():
    operation = MapOp(CallableSpec.create(SyncOwner))
    facts = operator_declaration_facts(operation, bounds=make('Bounds'), concurrency=1)
    assert facts['resident_bytes'] is None and facts['instance_share_bytes'] is None
    assert facts['call_workspace_bytes'] is None and facts['output_growth_bytes'] is None
    assert facts['lifecycle']['hooks']['start'] and facts['lifecycle']['hooks']['close']
    assert facts['model_definition'] is None


def test_identity_port_matches_original_and_refuses_arbitrary_recursion():
    from demiflow.execution.compiler_support.dataflow_native import describe_operator
    operation = MapOp(CallableSpec.create(SyncOwner))
    assert operator_identity_facts(operation, projection='operation_identity', describe_value=describe) == \
        describe_operator(operation, projection='operation_identity', describe_value=describe)
    with pytest.raises(TypeError, match='original neutral'):
        operator_identity_facts(operation, projection='operation_identity', describe_value=lambda x: {})


def test_fixed_predictor_cache_describes_the_actual_deferred_adapter(tmp_path):
    from demiflow.data.plan import MapBatchesOp
    from demiflow.execution.operator_bindings.dataflow_model_factory import prediction_cache_declaration
    declaration, _ = prediction_cache_declaration(CallableSpec.create(SyncOwner),
        {'cache_dir': tmp_path, 'version': 'v1'})
    operation = MapBatchesOp(declaration, batch_size=3)
    facts = operator_declaration_facts(operation, bounds=make('Bounds'), concurrency=1)
    assert facts['state'] == 'adapter'
    assert facts['lifecycle']['resolution'] == 'after_construct'
    assert set(facts['lifecycle']['hooks'].values()) == {None}
    assert facts['local_read_roots'] == ()


def cold_cache_predicate(batch):
    raise AssertionError('passive cache facts executed the predicate')


def different_cold_cache_predicate(batch):
    raise AssertionError('different predicate must also remain cold')


def test_prediction_cache_projects_same_normalized_options_and_original_code(tmp_path):
    from test_training_dataset_action import recipe
    from demiflow.data.result_cache import normalize_cache_configuration
    declared = recipe()
    declared = replace(declared, predictor=replace(declared.predictor, output_cardinality='one_to_one'))
    model = data.from_items([{'x': 1}]).fit(recipe=declared).select(steps=[1])
    directory = tmp_path / 'must-not-be-created'
    options = dict(cache_dir=directory, version='v1', when=cold_cache_predicate,
                   cache_when=cold_cache_predicate, max_entries=7)
    operation = data.from_items([{'x': 2}]).map(model, cache=options)._plan.operations[-1]
    def facts(value):
        return operator_identity_facts(value, projection='operation_identity', describe_value=describe)
    first = facts(operation)
    assert first['arguments']['cache'] == describe(normalize_cache_configuration(options))
    assert facts(replace(operation, cache={**operation.cache, 'version':'v2'})) != first
    assert facts(replace(operation, cache={**operation.cache, 'when':different_cold_cache_predicate})) != first
    assert 'cache' not in facts(replace(operation, cache=None))['arguments']
    from demiflow.execution.seal.program_identity import operation_identity
    sealed = operation_identity(operation)
    assert sealed['prediction']['cache'] == first['arguments']['cache']
    assert operation_identity(replace(operation, cache={**operation.cache, 'version':'v2'})) != sealed
    assert operation_identity(replace(operation, cache={**operation.cache, 'when':different_cold_cache_predicate})) != sealed
    assert operation_identity(replace(operation, cache=None)) == {
        'prediction':{key:value for key,value in sealed['prediction'].items() if key != 'cache'}}
    assert not directory.exists()
