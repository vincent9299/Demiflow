"""Trusted host capacity survives sealing; requests and live config cannot replace it."""
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.hosts.capacity import local_capacity_domain, local_capacity
from demiflow.forge.runs.native_resources import trusted_capacity, validate_capacity
from demiflow.forge.runs.storage import _resource_domain
from demiflow.forge.runs.operations import OPERATIONS
from demiflow.forge.schema import ForgeError
from demiflow.resources.capacity import LocalCapacityPool
from demiflow.resources.contracts import ResourceError, ResourceProfile


def test_frozen_domain_and_capacity_reach_execution_and_maintenance_without_live_drift(tmp_path):
    root = str(tmp_path / 'original')
    with local_capacity_domain(root, scratch_bytes=1024):
        original = trusted_capacity()
    assert original == dict(capacity_domain=root, capacity_scratch_bytes=1024)
    with local_capacity_domain(str(tmp_path / 'later'), scratch_bytes=4096):
        with _resource_domain(NS(directory=tmp_path), original):
            domain, capacity = local_capacity()
            assert str(domain) == root and capacity['scratch_bytes'] == 1024
        with _resource_domain(NS(directory=tmp_path), {'capacity_domain': root}):
            assert 'scratch_bytes' not in local_capacity()[1]


@pytest.mark.parametrize('value', [None, False, '1024', 0, -1, 2**63])
def test_invalid_new_capacity_cannot_become_authorization(tmp_path, value):
    with pytest.raises(ForgeError):
        validate_capacity(dict(capacity_domain=str(tmp_path), capacity_scratch_bytes=value))


def test_scratch_needs_domain_and_cannot_be_a_public_prepare_argument(tmp_path):
    with pytest.raises(ForgeError, match='domain'):
        validate_capacity({'capacity_scratch_bytes': 1024})
    with pytest.raises(ForgeError):
        OPERATIONS['prepare'].validate(dict(entry='flows/train.py:run', params='train.json',
                                           capacity_scratch_bytes=1024))
    with local_capacity_domain(str(tmp_path)):
        assert trusted_capacity() == {'capacity_domain': str(tmp_path)}


def test_active_pool_capacity_declaration_cannot_drift_or_refund_earlier_hold(tmp_path):
    def pool(scratch):
        return LocalCapacityPool(tmp_path, capacity=dict(cpu_millis=1000, memory_bytes=1 << 20, scratch_bytes=scratch))
    demand = dict(cpu_millis=100, memory_bytes=1024, scratch_bytes=512)
    original = pool(1024)
    original.reserve('first', 'a' * 64, demand, 1000)
    record = (tmp_path / 'allocations/first.json').read_bytes()
    for capacity in (512, 2048):
        with pytest.raises(ResourceError, match='original deployment declaration'):
            pool(capacity).reserve('second', 'b' * 64, demand, 1000)
        assert (tmp_path / 'allocations/first.json').read_bytes() == record
    original.reserve('second', 'b' * 64, demand, 1000)
    with pytest.raises(ResourceError, match='no free scratch'):
        original.reserve('third', 'c' * 64, demand, 1000)
    original.cancel_reservation('first')
    original.cancel_reservation('second')


def test_job_run_scratch_ceiling_rejects_before_scope_or_ensure():
    from demiflow.execution.scheduler.job import JobAllocation
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    allocation = object.__new__(JobAllocation)
    allocation.run = NS(limits={'max_scratch_bytes': 1})
    allocation.manager = NS(provider=NS(pool=NS(capacity={'scratch_bytes': 4096})))
    with pytest.raises(DataflowError, match='run capacity'):
        allocation.admit(None, 'fit', ResourceProfile(dict(cpu_millis=100, memory_bytes=1024, scratch_bytes=2)),
                         None, authority={}, timeout_ms=1000)
