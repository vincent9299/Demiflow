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


class _RecoveringPredicate:
    def __init__(self, path):
        self.path, self.count = str(path), 0
    def __call__(self, row):
        import time
        time.sleep(.05)
        self.count += 1
        return self.count % 2 == 0
    def snapshot_state(self):
        return {'count': self.count}
    def restore_state(self, value):
        import json
        self.count = value['count']
        with open(self.path, 'a') as stream:
            stream.write(json.dumps(value) + '\n')


def test_sdk_restores_when_from_the_original_nonfinal_kernel_checkpoint(tmp_path, monkeypatch):
    import json
    from demiflow import data
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution import ExecutionConfig
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.collect import SearchConfig
    from demiflow.collect.session import WebSession
    saved = []
    original = dataflow.DataflowExecution._pump_once
    def crash(execution, **kwargs):
        result = original(execution, **kwargs)
        with execution._action.context.journal._connection() as db:
            head = db.execute("SELECT head FROM runtime_operator_checkpoints WHERE "
                "(json_extract(head,'$.state_refs.kernel') IS NOT NULL OR json_extract(head,'$.kernel') IS NOT NULL) "
                "AND json_extract(head,'$.inputs[0].completed[0][1]')>0 "
                "AND json_extract(head,'$.completion') IS NULL LIMIT 1").fetchone()
        if head and not saved:
            count = json.loads(head[0])['inputs'][0]['completed'][0][1]
            assert 0 < count < 8
            saved.append(count)
            raise RuntimeError('confirmed-search-when-crash')
        return result
    def forbidden(*args, **kwargs):
        pytest.fail('Search predicate recovery requested a global cut')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', crash)
    from test_operator_checkpoint_state import hold_source_after
    release_source = hold_source_after(monkeypatch, 2, max_grant_rows=2)
    def dataset():
        # Empty query membership makes this a pure predicate-state/recovery test;
        # the separate D12 tests exercise real child HTTP and billing.
        web = WebSession(cache_path=tmp_path / 'search.sqlite', object_directory=tmp_path / 'objects',
                         search=SearchConfig(engines=('google',), language='en', workers=1,
                                             max_bytes=65536, max_results=8))
        return data.from_items([{'id': n, 'queries': []} for n in range(8)]).map_search_web(
            requests='queries', output='found', session=web,
            when=_RecoveringPredicate(tmp_path / 'restores'), concurrency=1, queue_depth=1)
    with pytest.raises(RuntimeError, match='confirmed-search-when-crash'):
        with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(workers=1, partitions=1),
                limits={'checkpoint_unconfirmed_rows': 1, 'checkpoint_unconfirmed_bytes': 65536,
                        'max_row_bytes': 65536, 'max_batch_bytes': 131072}) as run:
            dataset().materialize()
    assert len(saved) == 1
    release_source()
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', original)
    with RunContext.resume(run.ref):
        rows = dataset().materialize().take_all(max_rows=8, max_bytes=1024**2)
    assert [row['id'] for row in rows if row.get('found') is not None] == [1, 3, 5, 7]
    restored = [json.loads(line) for line in (tmp_path / 'restores').read_text().splitlines()]
    assert restored == [{'count': saved[0]}]


def test_passive_predicate_description_does_not_probe_dynamic_hooks():
    probed = []
    class Predicate:
        @property
        def snapshot_state(self):
            probed.append('activated')
            return lambda: {}
        def restore_state(self, value):
            pass
        def __call__(self, row):
            return True
    assert semantic_state(SimpleNamespace(when=Predicate())) == 'nonrecoverable'
    assert not probed


@pytest.mark.parametrize('kind', ['instance', 'function'])
def test_sealed_predicate_and_session_are_not_shared_between_factory_instances(tmp_path, kind):
    from demiflow.collect import SearchConfig
    from demiflow.collect.session import WebSession
    from demiflow.collect.operators import SearchWeb
    from demiflow.execution.operator_bindings.dataflow_search import NativeSearchCall
    count = [0]
    def predicate(row):
        count[0] += 1
        return count[0] % 2 == 0
    when = _Counter() if kind == 'instance' else predicate
    declaration = SearchWeb('queries', 'found', WebSession(cache_path=tmp_path / 'cache.sqlite',
        object_directory=tmp_path / 'objects', search=SearchConfig(engines=('google',))), when, 5, 1)
    first, second = NativeSearchCall(declaration), NativeSearchCall(declaration)
    for call in (first, second):
        call.services = SimpleNamespace(bounds=SimpleNamespace(max_state_bytes=4096))
        call.bind_state(binding([]))
    assert first.actor is not second.actor and first.actor is not declaration
    assert first.actor.session is not second.actor.session
    assert first.actor.when({}) is False
    assert second.actor.when({}) is False
    assert first.actor.when({}) is True
    assert (when.count if kind == 'instance' else count[0]) == 0
    assert not list(tmp_path.iterdir())
