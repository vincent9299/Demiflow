"""State capability queries cannot execute user code or substitute state views."""

from functools import partial

import pytest

from demiflow.execution.compiler_support.operator_policy import (
    _adapter_present, _json_fields, _lifecycle_facts, callback_state_policy,
    classify_operator_state, function_fields, function_residency_kind, owned_factory_declaration,
)
from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from demiflow.execution.kernels.operator_state import snapshot_auto_state, restore_auto_state


@pytest.mark.parametrize('phase', ['declaration', 'instance'])
def test_shadowed_instance_dictionary_is_rejected_without_reading_it(phase):
    observed = []

    class Base:
        pass

    class Actor(Base):
        @property
        def __dict__(self):
            observed.append('substitute state')
            return {'counter': -1}

    owner = Actor()
    owner.counter = 7
    assert classify_operator_state(owner, phase=phase).mode == 'unsupported'
    with pytest.raises(RecoveryContractError, match='plain __dict__'):
        snapshot_auto_state(owner, max_bytes=1024)
    with pytest.raises(RecoveryContractError, match='plain __dict__'):
        restore_auto_state(owner, {'schema': 'demiflow.auto_state.v1', 'fields': {'counter': 9}},
                           max_bytes=1024)
    assert owner.counter == 7
    assert observed == []


@pytest.mark.parametrize('phase', ['declaration', 'instance'])
def test_property_and_dynamic_hooks_do_not_supply_capability(phase):
    observed = []

    class PropertyActor:
        @property
        def snapshot_state(self):
            observed.append('property')
            return lambda: {}

        def restore_state(self, value):
            raise AssertionError('capability query invoked restore')

    class DynamicActor:
        def __getattr__(self, name):
            observed.append(name)
            return lambda *args: None

    assert classify_operator_state(PropertyActor(), phase=phase).mode == 'unsupported'
    assert classify_operator_state(DynamicActor(), phase=phase).mode == 'auto_json'
    assert observed == []


@pytest.mark.parametrize('query', [
    lambda owner: classify_operator_state(owner, phase='declaration'),
    lambda owner: classify_operator_state(owner, phase='instance'),
    callback_state_policy, _adapter_present, _lifecycle_facts,
])
def test_class_detection_never_reads_user_class_attribute(query):
    observed = []

    class Actor:
        def __getattribute__(self, name):
            observed.append(name)
            return object.__getattribute__(self, name)

    query(Actor())
    assert observed == []


def test_class_attributes_are_inspected_without_reading_their_class_attribute():
    observed = []

    class Attribute:
        def __getattribute__(self, name):
            observed.append(name)
            return object.__getattribute__(self, name)

    class Actor:
        constant = Attribute()

    assert classify_operator_state(Actor(), phase='declaration').mode == 'auto_json'
    assert observed == []


def test_metaclass_access_is_not_part_of_passive_instance_inspection():
    observed = []

    class Meta(type):
        def __getattribute__(self, name):
            observed.append(name)
            return type.__getattribute__(self, name)

        def __eq__(self, other):
            raise AssertionError('passive inspection compared classes using user equality')

    class Base(metaclass=Meta):
        pass

    class Actor(Base):
        pass

    owner = Actor()
    observed.clear()
    assert classify_operator_state(owner, phase='declaration').mode == 'auto_json'
    assert classify_operator_state(owner, phase='instance').mode == 'auto_json'
    assert not _adapter_present(owner)
    assert not _lifecycle_facts(owner)['astart']
    assert observed == []


def test_function_capture_checks_do_not_probe_an_opaque_captured_object():
    observed = []

    class Captured:
        def __getattribute__(self, name):
            observed.append(name)
            return object.__getattribute__(self, name)

    captured = Captured()

    def callback(row):
        return captured(row)

    assert function_fields(callback)[1] is not None
    assert function_residency_kind(callback) == 'nonrecoverable'
    assert observed == []


def test_factory_storage_and_error_type_names_bypass_metaclass_descriptors():
    from demiflow.data.plan import CallableSpec

    class Meta(type):
        @property
        def __dict__(cls):
            raise AssertionError('read a metaclass dict property')

        @property
        def __mro__(cls):
            raise AssertionError('read a metaclass mro property')

        @property
        def __name__(cls):
            raise AssertionError('read a metaclass name property')

    class Actor(metaclass=Meta):
        def __call__(self, row):
            return row

    assert owned_factory_declaration(CallableSpec(Actor))
    valid, reason = _json_fields(Actor(), 1024)
    assert not valid and reason.endswith('Actor')


def test_plain_instance_hook_overrides_and_class_descriptors_are_preserved():
    class Actor:
        @staticmethod
        def snapshot_state():
            raise AssertionError('query called snapshot')

        @classmethod
        def restore_state(cls, value):
            raise AssertionError('query called restore')

    owner = Actor()
    for phase in ('declaration', 'instance'):
        assert classify_operator_state(owner, phase=phase).mode == 'hooks'
    owner.snapshot_state = None
    assert classify_operator_state(owner, phase='instance').mode == 'unsupported'
    owner.snapshot_state = lambda: {}
    assert classify_operator_state(owner, phase='instance').mode == 'hooks'


def test_original_state_hooks_bound_methods_and_partial_keep_the_same_owner():
    class Actor:
        def __call__(self, row):
            return row

        def snapshot_state(self):
            raise AssertionError('capability query invoked snapshot')

        def restore_state(self, value):
            raise AssertionError('capability query invoked restore')

    owner = Actor()
    for target in (owner, owner.__call__, partial(owner, flag=True)):
        actual, mode, reason = callback_state_policy(target)
        assert actual is owner
        assert (mode, reason) == ('hooks', None)
    assert classify_operator_state(Actor, phase='declaration').mode == 'factory'


def test_plain_inherited_dictionary_still_restores_a_detached_image():
    class Base:
        pass

    class Actor(Base):
        pass

    owner = Actor()
    owner.values = [1, {'value': 2}]
    original = owner.values
    image = snapshot_auto_state(owner, max_bytes=1024)
    owner.values[1]['value'] = 3
    restore_auto_state(owner, image, max_bytes=1024)
    assert owner.values == [1, {'value': 2}]
    assert original == [1, {'value': 3}]
    owner.values.append(4)
    assert image['fields']['values'] == [1, {'value': 2}]


def test_json_string_budget_includes_keys_and_values():
    assert _json_fields({'abc': 'de'}, 5) == (True, None)
    assert not _json_fields({'abc': 'de'}, 4)[0]
    assert not _json_fields({'oversized-key': None}, 1)[0]
    assert not _json_fields({'a': {'b': ['c']}}, 2)[0]


def test_json_total_node_bound_applies_before_expanding_pending_containers():
    assert _json_fields([[None] * 16383 for _ in range(3)], 1)[0]
    valid, reason = _json_fields([[None] * 16383 for _ in range(4)], 1)
    assert not valid and 'structural budget' in reason
