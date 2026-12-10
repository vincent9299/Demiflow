"""Existing batch membership validates scope before hashing, storage or cache use."""
from dataclasses import replace
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.kernels.batch_membership import NativeBatchMembership
from test_module_09_kernel_work_binding import bound_services


@pytest.mark.parametrize('change', ['missing', 'untyped', 'partition', 'epoch_bool', 'epoch_zero'])
def test_membership_requires_original_work_before_any_request(change):
    services = bound_services()
    if change == 'missing':
        services.work = None
    elif change == 'untyped':
        services.work = NS(partition_id='p0')
    elif change == 'partition':
        services.work = replace(services.work, partition_id='p1')
    else:
        services.assignment_epoch = True if change == 'epoch_bool' else 0
    with pytest.raises(DataflowError, match='original work and epoch'):
        NativeBatchMembership(services, 'b'*64, 'p0')
    assert services.store.objects == {}


@pytest.mark.parametrize('ordinal', [True, -1, 2**63, 1.0, '1'])
def test_invalid_ordinal_never_hits_cache_hashes_members_or_writes(ordinal):
    services = bound_services()
    owner = NativeBatchMembership(services, 'b'*64, 'p0')
    def records():
        pytest.fail('invalid ordinal reached business members')
        yield
    for call in (lambda: owner.expected(ordinal), lambda: owner.bind(ordinal, records()),
                 lambda: owner._request(ordinal)):
        with pytest.raises(DataflowError, match='nonnegative int63'):
            call()
        assert owner._cached == (-1, None) and services.store.objects == {}


@pytest.mark.parametrize('change', ['work', 'epoch', 'epoch_bool'])
def test_cached_membership_does_not_bypass_original_binding(change):
    services = bound_services()
    owner = NativeBatchMembership(services, 'b'*64, 'p0')
    original = [['c'*64, 'd'*64]]
    owner._cached = (2**63-1, original)
    assert owner.expected(2**63-1) is original
    if change == 'work':
        services.work = replace(services.work, work_id='e'*64)
    elif change == 'epoch_bool':
        services.assignment_epoch = True
    else:
        services.assignment_epoch += 1
    with pytest.raises(DataflowError, match='lost its original work'):
        owner.expected(2**63-1)
    with pytest.raises(DataflowError, match='lost its original work'):
        owner.bind(0, ())
    assert owner._cached == (2**63-1, original) and services.store.objects == {}
