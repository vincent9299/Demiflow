"""Resource aliases cannot erase another original placement requirement."""
import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.planning.dataflow_policy import normalize_native_options


def test_custom_resource_aliases_preserve_all_requirements():
    normalized = normalize_native_options({
        'custom_resources': {'license': 2, 'shared': 1},
        'resources': {'decoder': 3, 'shared': 1},
    }, operation_kind='MapOp')
    assert normalized['profile']['custom_resources'] == {'license': 2, 'decoder': 3, 'shared': 1}


@pytest.mark.parametrize('amount', [1, 3])
def test_conflicting_custom_resource_aliases_are_rejected(amount):
    with pytest.raises(DataflowError, match='conflicting custom resource'):
        normalize_native_options({'custom_resources': {'license': 2},
                                  'resources': {'license': amount}}, operation_kind='MapOp')
