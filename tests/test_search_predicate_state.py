"""Search keeps predicate state in the original semantic state adapters."""
from types import SimpleNamespace

import pytest

from demiflow.execution.operator_bindings.search_state import SearchPredicateState, semantic_state
from demiflow.execution.kernels.task_scope import snapshot_resident_function, restore_resident_function
from demiflow.execution.kernels.operator_state import snapshot_auto_state, restore_auto_state


def binding(restrictions):
    return SimpleNamespace(snapshot_function=snapshot_resident_function,
        restore_function=restore_resident_function, snapshot_instance=snapshot_auto_state,
        restore_instance=restore_auto_state, mark_restriction=restrictions.append)


@pytest.mark.asyncio
async def test_owned_function_slots_restore_actual_predicate_progress():
    count = [0]
    def predicate(row):
        count[0] += 1
        return count[0] % 2 == 0
    state = SearchPredicateState(predicate, binding([]), maximum=4096)
    assert semantic_state(SimpleNamespace(when=predicate)) == 'adapter'
    assert predicate({}) is False
    image = await state.snapshot()
    assert predicate({}) is True
    assert predicate({}) is False
    await state.restore(image)
    assert predicate({}) is True
    assert count == [2]


class _Counter:
    def __init__(self):
        self.count = 0
    def __call__(self, row):
        self.count += 1
        return self.count % 2 == 0


class _HookCounter(_Counter):
    async def snapshot_state(self):
        return {'count': self.count}
    async def restore_state(self, value):
        self.count = value['count']


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', [_Counter, _HookCounter])
async def test_original_auto_json_and_async_hooks_restore_the_same_owner(kind):
    predicate = kind()
    state = SearchPredicateState(predicate, binding([]), maximum=4096)
    assert semantic_state(SimpleNamespace(when=predicate)) == 'adapter'
    assert not predicate({})
    image = await state.snapshot()
    assert predicate({})
    await state.restore(image)
    assert predicate.count == 1 and predicate({})


@pytest.mark.asyncio
async def test_changed_predicate_adapter_cannot_restore_another_state_owner():
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    state = SearchPredicateState(_Counter(), binding([]), maximum=4096)
    image = await state.snapshot()
    image['mode'] = 'hooks'
    with pytest.raises(DataflowError, match='owner or adapter'):
        await state.restore(image)
