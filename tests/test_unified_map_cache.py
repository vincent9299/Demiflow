"""One map declaration, original worker cache and one raw-result projection."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import asyncio
from dataclasses import replace
from pathlib import Path

import pytest

from demiflow import data
from demiflow.data.plan import CallableSpec, BoundMapOp
from demiflow.data.result_cache import CachedMap
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.run_context import RunContext


def _bind(actor, digest='a' * 64):
    from demiflow.execution.kernels.task_scope import snapshot_resident_function, restore_resident_function
    from demiflow.execution.kernels.operator_state import snapshot_auto_state, restore_auto_state
    actor.bind_checkpoint_cache('b' * 64, program_digest=digest,
        snapshot_function=snapshot_resident_function, restore_function=restore_resident_function,
        snapshot_instance=snapshot_auto_state, restore_instance=restore_auto_state)
    return actor


def test_cache_declaration_is_passive_complete_and_has_one_binding(tmp_path):
    calls = []
    class Fn:
        def __init__(self, factor):
            calls.append(factor)
        def __call__(self, value):
            return value
    path = tmp_path / 'cache'
    dataset = data.from_items([]).map(Fn, fn_constructor_args=(2,), inputs=['value'], output='answer',
        cache={'cache_dir': path, 'version': 'v1'})
    op = dataset._plan.operations[-1]
    assert type(op) is BoundMapOp and op.cache['cache_dir'] == str(path)
    from demiflow.execution.operator_bindings.dataflow_model_factory import native_model_declaration, CacheFactory
    declaration = native_model_declaration(op)
    assert declaration.target is CacheFactory
    assert declaration.constructor_args[0].target is Fn
    assert declaration.constructor_args[0].constructor_args == (2,)
    assert calls == [] and not path.exists()


@pytest.mark.parametrize('change', [{'unknown': 1}, {'synchronous': True}, {'inputs': ['x']},
    {'max_entries': True}, {'max_cache_bytes': 1}, {'version': ''}])
def test_cache_configuration_rejects_undeclared_or_unbounded_values(tmp_path, change):
    with pytest.raises((TypeError, ValueError)):
        data.range(1).map(lambda row: row, cache={'cache_dir': tmp_path, 'version': 'v1', **change})


@pytest.mark.parametrize('execution', ['inline', 'thread'])
def test_real_unified_map_reuses_raw_result_and_keeps_current_row(tmp_path, execution):
    calls = tmp_path / 'calls'
    def compute(value, factor):
        with calls.open('a') as out:
            out.write(str(value) + '\n')
        return value * factor
    for n in range(2):
        with RunContext.start(tmp_path / f'run-{n}'), _local_execution(workers=1):
            result = data.from_items([{'value': 3, 'current': n}]).map(compute,
                inputs=['value'], fn_kwargs={'factor': 2}, output='answer', execution=execution,
                cache={'cache_dir': tmp_path / 'cache', 'version': 'v1'}).take_all(max_rows=5, max_bytes=65536)
            assert result == [{'value': 3, 'current': n, 'answer': 6}]
    assert calls.read_text().splitlines() == ['3']


def test_real_sync_returning_awaitable_uses_original_worker_loop(tmp_path):
    def compute(row):
        async def result():
            await asyncio.sleep(0)
            return {'result': row['value'] * 2}
        return result()
    with RunContext.start(tmp_path / 'run'), _local_execution(workers=1):
        result = data.from_items([{'value': 3}]).map(compute,
            cache={'cache_dir': tmp_path / 'cache', 'version': 'v1'}).take_all(max_rows=5, max_bytes=65536)
        assert result == [{'result': 6}]


def test_stateless_cache_requires_real_program_identity_before_lookup(tmp_path):
    actor = CachedMap(lambda row: row, tmp_path, 'v1')
    with pytest.raises(DataflowError, match='authenticated program'):
        actor.prepare({'value': 1})
    _bind(actor)
    first = actor.prepare({'value': 1})[1]
    with pytest.raises(ValueError, match='identity differs'):
        _bind(actor, 'c' * 64)
    other = _bind(CachedMap(lambda row: row, tmp_path, 'v1'), 'c' * 64)
    assert first != other.prepare({'value': 1})[1]


def test_explicit_arguments_are_in_key_and_function_slot_snapshot(tmp_path):
    def compute(row, state, *, factor):
        state['calls'] += 1
        return {'result': row['value'] * factor, 'calls': state['calls']}
    state = {'calls': 0}
    actor = _bind(CachedMap(compute, tmp_path, 'v1', call_args=(state,), call_kwargs={'factor': 2}))
    key = actor.prepare({'value': 3})[1]
    snapshot = asyncio.run(actor.snapshot_state())
    assert snapshot['fn']['mode'] == 'function_slots_v1'
    assert asyncio.run(actor({'value': 3})) == {'result': 6, 'calls': 1}
    asyncio.run(actor.restore_state(snapshot))
    assert actor.call_args[0] == {'calls': 0}
    assert actor.prepare({'value': 3})[1] == key
    other = _bind(CachedMap(compute, tmp_path, 'v1', call_args=({'calls': 0},), call_kwargs={'factor': 4}))
    assert other.prepare({'value': 3})[1] != key


@pytest.mark.parametrize('value', [None, [1]])
def test_invalid_mapping_result_is_never_saved(tmp_path, value):
    actor = _bind(CachedMap(lambda row: value, tmp_path, 'v1'))
    _, key = actor.prepare({'value': 1})
    with pytest.raises(TypeError, match='mapping result'):
        asyncio.run(actor({'value': 1}))
    assert actor.store.get(key) == {'hit': False, 'value': None}


def test_bound_no_projection_returns_full_mapping(tmp_path):
    actor = _bind(CachedMap(lambda value: {'answer': value}, tmp_path, 'v1', inputs=['value']))
    assert asyncio.run(actor({'value': 2, 'extra': 'drop'})) == {'answer': 2}
    assert asyncio.run(actor({'value': 2, 'extra': 'new'})) == {'answer': 2}


def test_generation_exhaustion_never_produces_invalid_frontier(tmp_path):
    def counter(row, state):
        state.append(1)
        return row
    actor = _bind(CachedMap(counter, tmp_path, 'v1', call_args=([],)))
    actor._cache_generation = 2**63 - 1
    with pytest.raises(DataflowError, match='generation is exhausted'):
        asyncio.run(actor.snapshot_state())


def test_actor_policy_is_passive_and_explicit_options_override(tmp_path):
    class Actor:
        concurrency = 3
        queue_depth = 4
        def __call__(self, row): return row
    op = data.range(1).map(Actor(), concurrency=2)._plan.operations[-1]
    assert op.stream_options.concurrency == 2 and op.stream_options.queue_depth == 4
    class Descriptor:
        @property
        def concurrency(self):
            raise AssertionError('descriptor must not run')
        def __call__(self, row): return row
    with pytest.raises(TypeError, match='passive'):
        data.range(1).map(Descriptor())


def test_one_callback_object_reused_as_predicate_keeps_one_cloned_state_owner(tmp_path):
    from demiflow.execution.operator_bindings.dataflow_model_factory import CacheFactory
    count = [0]
    def callback(value):
        count[0] += 1
        return True
    actor = CacheFactory(CallableSpec.create(callback), tmp_path, 'v1',
        {'output': 'answer', 'inputs': ['value'], 'when': callback}, False)
    _bind(actor)
    assert actor.fn is actor.when and actor.fn is not callback
    assert asyncio.run(actor({'value': 1})) == {'value': 1, 'answer': True}
    image = asyncio.run(actor.snapshot_state())
    assert image['fn']['value']['cell:count'] == image['when']['value']['cell:count'] == [2]
    assert count == [0]


def test_known_external_factory_is_rejected_before_construction_and_binding(tmp_path, monkeypatch):
    from demiflow.collect.fetch_declaration import FetchFactory
    from demiflow.execution.operator_bindings.dataflow_model_factory import CacheFactory, native_model_declaration
    from demiflow.execution.operator_bindings.dataflow_models import bind_cached_model_services
    def unexpected(*args, **kwargs):
        raise AssertionError('external factory must never construct')
    declaration = CallableSpec.create(FetchFactory)
    monkeypatch.setattr(CallableSpec, 'instantiate', unexpected)
    with pytest.raises(DataflowError, match='Native external effects'):
        CacheFactory(declaration, tmp_path, 'v1', {}, False)
    with pytest.raises(DataflowError, match='Native external effects'):
        native_model_declaration(data.range(1).map(FetchFactory,
            cache={'cache_dir': tmp_path, 'version': 'v1'})._plan.operations[-1])
    with pytest.raises(DataflowError, match='Native external effects'):
        bind_cached_model_services(FetchFactory, services=None, node_id='map')
    assert not list(tmp_path.iterdir())


def test_cache_factory_binding_cannot_override_sealed_kernel_before_constructor(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from demiflow.execution.contracts.dataflow import LoadedProgram
    from demiflow.execution.operator_bindings.dataflow_model_factory import native_model_declaration
    from demiflow.execution.kernels.operator import _resolve_instance
    operation = data.range(1).map(lambda value: value, inputs=['value'], output='answer',
        cache={'cache_dir': tmp_path, 'version': 'v1'})._plan.operations[-1]
    declaration = native_model_declaration(operation)
    services = SimpleNamespace(programs={'program': LoadedProgram('callable', declaration, 'a' * 64)})
    spec = SimpleNamespace(kind='BoundMapOp', implementation_ref=None,
        configuration={'program': 'program', 'inputs': {'value': 'other'}, 'output': 'answer'})
    def unexpected(*args, **kwargs):
        raise AssertionError('tampered binding must fail before constructor')
    monkeypatch.setattr(CallableSpec, 'instantiate', unexpected)
    with pytest.raises(DataflowError, match='Cache binding differs'):
        _resolve_instance(spec, services)
