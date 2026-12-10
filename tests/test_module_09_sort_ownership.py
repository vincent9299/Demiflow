"""The generic sort caller owns initial runs through every exit and retry."""
from dataclasses import replace

import pytest

from demiflow.execution.kernels.operator import OperatorKernel
from test_module_09_kernel_work_binding import bound_services
from test_runtime_v3_k import spec, InputPort, rec


def kernel():
    services = bound_services()
    declaration = spec('SortOp', {'keys': ['k']}, inputs=[InputPort('main', 'finite_complete')])
    from test_module_09_contract_doubles import bind_spill_fixture
    bind_spill_fixture(services,declaration.configuration['occurrence_id'],services.bounds.max_spill_bytes)
    result = OperatorKernel(declaration, services=services, partition_id='p0')
    result.start()
    for i in (3, 1, 2):
        assert list(result.push('main', rec({'k': i}, sequence=i))) == []
    return result, services


@pytest.mark.parametrize('exit_kind', ['exhaust', 'stop', 'downstream'])
def test_generic_initial_runs_release_on_original_iterator_exit(exit_kind):
    owner, services = kernel()
    iterator = owner.finish(port='main')
    try:
        if exit_kind == 'exhaust':
            assert [record.inline['k'] for record in iterator] == [1, 2, 3]
        else:
            assert next(iterator).inline['k'] == 1
            if exit_kind == 'downstream':
                with pytest.raises(RuntimeError, match='downstream'):
                    iterator.throw(RuntimeError('downstream'))
            else:
                iterator.close()
        assert services.store.released
        assert all(tag == 'kernel-sort' for _, tag in services.store.released)
        assert owner._sort_owner_refs == owner._ordering_iterators == []
    finally:
        iterator.close()
        owner.close()


def test_failed_original_run_release_keeps_kernel_retry_root():
    owner, services = kernel()
    release = services.store.release
    failed = []
    def release_once(ref, *, owner):
        if owner == 'kernel-sort' and not failed:
            failed.append(ref)
            raise OSError('original run unpin failed')
        release(ref, owner=owner)
    services.store.release = release_once
    iterator = owner.finish(port='main')
    with pytest.raises(OSError, match='original run unpin failed'):
        list(iterator)
    assert owner._sort_owner_refs == failed and services.store.inspect(failed[0])
    owner.close()
    assert owner._closed and owner._sort_owner_refs == []
    assert not services.store.inspect(failed[0])
