"""The resource mapping predicate observes shape without invoking caller code."""
from collections.abc import Mapping
from types import MappingProxyType

import pytest

from demiflow.resources.contracts import is_plain_mapping


def forbidden(*args, **kwargs):
    raise AssertionError('Passive validation invoked a caller mapping hook')


class CallerMapping(Mapping):
    __getitem__ = __iter__ = __len__ = forbidden


class CallerDict(dict):
    __getitem__ = __iter__ = __len__ = keys = items = values = forbidden


@pytest.mark.parametrize('value', [{}, {'value': object()}, MappingProxyType({})])
def test_builtin_mapping_observation_returns_only_boolean(value):
    assert is_plain_mapping(value) is True


@pytest.mark.parametrize('value', [None, [], CallerMapping(), CallerDict(),
    MappingProxyType(CallerMapping()), MappingProxyType(CallerDict())])
def test_unknown_or_caller_mapping_is_rejected_without_hooks(value):
    assert is_plain_mapping(value) is False


@pytest.mark.parametrize('consumer', ['artifact', 'checkpoint'])
def test_control_consumers_reject_caller_proxy_before_inspecting_fields(consumer):
    from demiflow.execution.contracts.artifact_read import validate_artifact_read
    from demiflow.execution.contracts.operator_checkpoint_control import validate_operator_checkpoint_control
    from demiflow.execution.contracts.dataflow_errors import DataflowError

    validate = validate_artifact_read if consumer == 'artifact' else validate_operator_checkpoint_control
    with pytest.raises(DataflowError, match='INVALID_CONTRACT'):
        validate(MappingProxyType(CallerMapping()))
