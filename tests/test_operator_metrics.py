"""Generic observations remain bounded and separate from billing and recovery."""
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.operator_metrics import validated_operator_metrics
from demiflow.execution.operator_bindings.work import OperatorAdapter, worker_operator_metrics


@pytest.mark.parametrize('value', [dict(value=float('nan')), dict(value=float('inf')),
    dict(value=-1), dict(value=True), dict(value='secret'), dict(value={'nested': 1}),
    {'x' * 65: 1}, {f'c{i}': 1 for i in range(33)}, dict(value=2**63)])
def test_text_unbounded_and_nonfinite_observations_are_rejected(value):
    with pytest.raises(DataflowError):
        validated_operator_metrics(value)


def test_generic_owner_counters_survive_close_without_calling_closed_owners():
    owners = [dict(requests=2, seconds=.25), dict(requests=3, seconds=.5)]
    kernel = SimpleNamespace(_adapter=OperatorAdapter(metrics=dict), _closed=False,
                             pending_calls=0, _instances=owners, _state_owner=lambda value: value)
    assert worker_operator_metrics(kernel, final=True) == dict(requests=5, seconds=.75)
    kernel._closed, kernel._instances = True, []
    assert worker_operator_metrics(kernel) == dict(requests=5, seconds=.75)
