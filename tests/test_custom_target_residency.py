"""Custom publication ownership uses closed values, never business size hooks."""
from dataclasses import fields
from pathlib import Path

import pytest

from demiflow.data.datasink import Datasink, WriteResult
from demiflow.execution.contracts.dataflow import Bounds
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.outputs.target_residency import retained_targets


class PlainTarget(Datasink):
    def __init__(self, payload=b''):
        self.payload = payload
        self.path = Path('/tmp/passive-target-identity')


def entries(*targets):
    bounds = Bounds(**{field.name: 65536 for field in fields(Bounds)})
    return {str(i): (target, 'datasink', {}, bounds, None) for i, target in enumerate(targets)}


def measure(targets, maximum=1024**2):
    return retained_targets(entries(*targets), (set(), set(), set()), maximum=maximum)


def test_all_live_targets_share_one_original_resident_grant():
    first, second = PlainTarget(b'a' * 16384), PlainTarget(b'b' * 16384)
    one, two = measure((first,)), measure((first, second))
    assert two > one + 16384
    with pytest.raises(DataflowError, match='memory|resident'):
        measure((first, second), (one + two) // 2)
    first.result = WriteResult(written_rows=2, metadata={'native_version': 1})
    assert measure((first,)) > one


def test_target_measurement_does_not_execute_business_attribute_or_size_hooks():
    class Hostile(PlainTarget):
        def __getattribute__(self, name):
            raise AssertionError('business attribute hook executed')
        def __sizeof__(self):
            raise AssertionError('business size hook executed')
    target = Hostile()
    assert measure((target,)) > 0


def test_unknown_native_state_is_rejected_without_its_size_or_state_hooks():
    class Opaque:
        def __sizeof__(self):
            raise AssertionError('opaque size hook executed')
        def __getstate__(self):
            raise AssertionError('opaque state hook executed')
    target = PlainTarget()
    target.handle = Opaque()
    with pytest.raises(DataflowError, match='closed memory shape') as error:
        measure((target,))
    assert error.value.code == 'UNSUPPORTED_CAPABILITY'


def test_property_cannot_masquerade_as_native_instance_storage():
    class Hidden(PlainTarget):
        @property
        def __dict__(self):
            raise AssertionError('business property executed')
    with pytest.raises(DataflowError, match='native field storage'):
        measure((Hidden(),))
