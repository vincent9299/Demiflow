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
