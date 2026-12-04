"""A CPU/memory/GPU capacity witness cannot silently omit other demands."""
import pytest

from demiflow.execution.contracts.dataflow import HostDescriptor, StageSpec
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.planning.dataflow_place import solve_residency
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from demiflow.resources.contracts import ResourceProfile


def solve(extra):
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    profile = ResourceProfile(requests={'cpu_millis': 1000, 'memory_bytes': 4096, **extra})
    stage = StageSpec('stage', ('occurrence',), ('partition',), profile,
                      1, 1, 1, 4096, 128, 0, ())
    host = HostDescriptor('host', 'local', 'test', ('local',),
                          {'cpu_millis': 8000, 'memory_bytes': 1 << 30, 'gpu': 2}, ())
    return solve_residency((stage,), (), hosts=(host,), bounds=bounds)


@pytest.mark.parametrize('extra', [{}, {'accelerators': [{'type': 'gpu', 'count': 1}]},
                                  {'scratch_bytes': 4096}])
def test_original_proven_resource_types_remain_eligible(extra):
    assert solve(extra).simultaneous_groups == (('stage',),)


@pytest.mark.parametrize('extra', [
    {'custom': {'license': {'amount': 1000, 'unit': 'milli'}}},
    {'accelerators': [{'type': 'tpu', 'count': 1}]},
])
def test_unproved_demands_do_not_disappear_from_host_capacity_check(extra):
    with pytest.raises(DataflowError, match='resource.*proof'):
        solve(extra)
