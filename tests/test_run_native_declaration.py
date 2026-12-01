"""Run catalogue facts describe the consumer without executing its graph."""
import inspect

import pytest

from demiflow.data.dataset import Dataset
from demiflow.data.flow_contract import field, scalar, validate_semantics


def _arguments(**overrides):
    values = {name: parameter.default for name, parameter in
              inspect.signature(Dataset.run).parameters.items() if name != 'self'}
    return {**values, **overrides}


def test_run_catalogue_validates_actual_signature_and_keeps_both_drivers():
    declaration = Dataset.run.__demiflow_flow__
    parameters = [{'name': name} for name in inspect.signature(Dataset.run).parameters]
    assert validate_semantics(declaration, parameters) == declaration
    handlers = Dataset.run.__demiflow_flow_handlers__
    arguments = handlers['normalize'](_arguments())
    schema = {'id': field(scalar('int'))}
    facts = handlers['analyze'](arguments, inputs=[schema], callables=[], resources={})
    assert facts['fields'] == schema
    assert facts['input_driver'] == 'either'
    assert 'value_type' not in facts
    assert handlers['resource_references'](arguments) == []


@pytest.mark.parametrize('values', [
    {'on_progress': 'unbound'}, {'on_drain': 'unbound'},
    {'cancellation': 'unbound'}, {'stop_file': '/unbound'},
    {'log_every': True}, {'log_every': -1},
    {'stall_timeout': 0}, {'stall_timeout': float('inf')},
])
def test_run_catalogue_rejects_unbound_driver_effects_and_invalid_limits(values):
    with pytest.raises((ValueError, TypeError)):
        Dataset.run.__demiflow_flow_handlers__['normalize'](_arguments(**values))
