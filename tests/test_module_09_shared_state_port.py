"""Real shared cache adapter and owner loop through the common Worker ports.

The typed graph/host admission is outside this component test; no authority is
inferred from the fixture's minimal services.
"""
import asyncio
from copy import deepcopy
from types import SimpleNamespace as NS

import pytest

from demiflow.data.plan import CallableSpec
from demiflow.data.result_cache import CachedMap
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.kernels.operator import OperatorKernel
from demiflow.execution.kernels.shared import SharedActor
from demiflow.execution.operator_bindings.dataflow_model_factory import CacheFactory
from demiflow.execution.operator_bindings.shared_cache_state import SharedCacheState
from test_module_09_contract_memory_lifecycle import facts


class Actor:
    def __init__(self):
        self.calls = self.snapshots = self.restores = self.closes = 0
        self.fail_restore = False
        self.loops = []

    async def astart(self):
        self.loops.append(asyncio.get_running_loop())

    async def __call__(self, row):
        self.calls += 1
        return row

    def snapshot_state(self):
        self.snapshots += 1
        self.loops.append(asyncio.get_running_loop())
        return {'calls': self.calls}

    def restore_state(self, value):
        self.restores += 1
        self.loops.append(asyncio.get_running_loop())
        if self.fail_restore:
            self.fail_restore = False
            raise RuntimeError('same original owner must retry')
        self.calls = value['calls']

    async def aclose(self):
        self.closes += 1
        self.loops.append(asyncio.get_running_loop())


class Predicate:
    def __init__(self):
        self.count = self.restores = 0

    def __call__(self, row):
        self.count += 1
        return True

    def snapshot_state(self):
        return {'count': self.count}

    def restore_state(self, state):
        self.count = state['count']
        self.restores += 1


def group(tmp_path):
    actor, predicate = Actor(), Predicate()
    binding = {'owner': 'a', 'members': ['a', 'b'], 'state_owner': 'b'}
    instances = {occ: CachedMap(actor, tmp_path / occ, 'v1', when=predicate) for occ in binding['members']}
    programs = {occ: NS(digest=occ * 64, value=CallableSpec.create(CacheFactory,
        fn_constructor_args=(CallableSpec.create(actor), tmp_path / occ, 'v1', {}, False))) for occ in instances}
    adapter = SharedCacheState(binding, programs)
    shared = SharedActor(binding, actor, adapter)
    services = NS(bounds=NS(max_state_bytes=65536, timeout_ms=2000),
                  work='original-work', assignment_epoch=3, assignment='original-assignment', check_stop=lambda: None)
    def unexpected(*args, **kwargs):
        pytest.fail('hook state cannot switch adapters')
    ports = NS(parallelism=1, snapshot_function=unexpected, restore_function=unexpected,
               snapshot_instance=unexpected, restore_instance=unexpected)
    kernels = {}
    for occ, target in instances.items():
        target.bind_checkpoint_cache(occ * 64, snapshot_function=unexpected, restore_function=unexpected,
            snapshot_instance=unexpected, restore_instance=unexpected, program_digest=occ * 64)
        adapter.bind(occ, target, services=services, state_binding=ports)
        view = shared.acquire(occ, target, services, timeout=None, await_calls=True,
                              lifecycle=None)
        view.bind_lifecycle(facts(astart=True, aclose=True))
        view.start()
        kernel = OperatorKernel.__new__(OperatorKernel)
        kernel._instance, kernel._shared_actor, kernel._services = view, shared, services
        kernel._occurrence, kernel._spec = occ, NS(state='bounded')
        kernel._measured_task = kernel._task_rows = False
        kernel._operator_inputs = False  # This fixture exercises the historical shared v1 image.
        kernels[occ] = kernel
    return kernels, shared, actor, predicate


def test_original_shared_v1_image_has_one_owner_and_failed_restore_retries(tmp_path):
    kernels, shared, actor, predicate = group(tmp_path)
    first, owner = kernels['a'], kernels['b']
    try:
        shared.base.resolve(actor({'x': 1}))
        predicate({'x': 1})
        alias = first._snapshot_state()
        image = owner._snapshot_state()
        assert alias == {'mode': 'shared_owner', 'owner': 'b'}
        assert image['value']['schema'] == 'demiflow.shared_operator_state.v1'
        assert actor.snapshots == 1 and len(image['value']['owners']) == 2
        assert image['value']['bindings']['a']['cache']['roles']['when'] == image['value']['bindings']['b']['cache']['roles']['when']
        first._restore_state(alias)
        assert actor.restores == 0
        actor.calls = predicate.count = 99
        actor.fail_restore = True
        with pytest.raises(RuntimeError, match='same original'):
            owner._restore_state(image)
        assert shared.restored == {'a'}
        assert shared.active == {'a', 'b'} and shared.base.thread.is_alive() and not actor.closes
        owner._restore_state(image)
        assert shared.restored == {'a', 'b'}
        assert actor.calls == predicate.count == 1 and predicate.restores == 1
        with pytest.raises(DataflowError, match='duplicated'):
            owner._restore_state(image)
        assert actor.restores == 2
        first._instance.close()
        assert shared.active == {'b'} and not actor.closes
    finally:
        for kernel in kernels.values():
            kernel._instance.close()
    assert actor.closes == 1 and len(set(actor.loops)) == 1


def test_bad_membership_or_alias_never_enters_shared_restore(tmp_path):
    kernels, shared, actor, _ = group(tmp_path)
    try:
        image = kernels['b']._snapshot_state()
        broken = deepcopy(image)
        broken['value']['members'].reverse()
        with pytest.raises(DataflowError, match='membership'):
            kernels['b']._restore_state(broken)
        with pytest.raises(DataflowError, match='alias'):
            kernels['a']._restore_state(image)
        assert not actor.restores and not shared.restored and shared.active == {'a', 'b'}
        kernels['a']._restore_state(kernels['a']._snapshot_state())
        kernels['b']._restore_state(image)
        assert actor.restores == 1
    finally:
        for kernel in kernels.values():
            kernel._instance.close()
