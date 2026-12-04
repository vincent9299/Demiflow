"""A cached and ordinary occurrence retain one actual semantic actor owner."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import asyncio
import json

import pytest

from demiflow import data
from demiflow.execution.pipeline.run_context import RunContext
from test_dataflow_shared_actor import capture_images


class Actor:
    def __init__(self, path):
        self.path = str(path)
        self.calls = 0
        self.predicates = 0

    def event(self, name):
        with open(self.path, 'a') as stream:
            stream.write(json.dumps({'event': name, 'calls': self.calls, 'predicates': self.predicates}) + '\n')

    async def astart(self):
        self.event('start')

    async def __call__(self, row):
        self.calls += 1
        await asyncio.sleep(0)
        return dict(row)

    def allowed(self, row):
        self.predicates += 1
        return True

    def snapshot_state(self):
        self.event('snapshot')
        return {'calls': self.calls, 'predicates': self.predicates}

    def restore_state(self, state):
        self.calls, self.predicates = state['calls'], state['predicates']
        self.event('restore')

    async def aclose(self):
        self.event('close')


def flow(root, actor, *, cache_last=False):
    # Same predicate method belongs to the semantic actor; it must never get a
    # second restore just because two cache occurrences also reference it.
    first = data.from_items([{'id': n} for n in range(8)]).map(actor, cache={'cache_dir': root / 'a', 'version': 'v1', 'when': actor.allowed})
    if cache_last:
        return first.map(actor).map(actor, cache={'cache_dir': root / 'b', 'version': 'v1', 'when': actor.allowed})
    return first.map(actor, cache={'cache_dir': root / 'b', 'version': 'v1', 'when': actor.allowed}).map(actor)


LIMITS = {'checkpoint_rows': 2, 'checkpoint_interval_ms': 60000,
          'max_row_bytes': 65536, 'max_batch_bytes': 65536}


@pytest.mark.parametrize('worker_mode,cache_last', [('thread', False), ('process', True)])
def test_shared_cache_has_one_state_lifecycle_and_all_frontiers(tmp_path, monkeypatch, worker_mode, cache_last):
    traces = capture_images(monkeypatch)
    actor = Actor(tmp_path / 'events')
    with RunContext.start(tmp_path / 'run', limits=LIMITS), _local_execution(worker_mode=worker_mode, workers=3, batch_rows=2):
        rows = flow(tmp_path, actor, cache_last=cache_last).take_all(max_rows=16, max_bytes=65536)
    assert sorted(rows, key=lambda row: row['id']) == [{'id': n} for n in range(8)]
    assert traces
    for trace in traces:
        images = [(occ, state) for occ, state in trace['states'] if state['mode'] == 'hooks']
        aliases = [state for _occ, state in trace['states'] if state['mode'] == 'shared_owner']
        assert len(images) == 1 and len(aliases) == 2
        occurrence, state = images[0]
        image = state['value']
        assert image['schema'] == 'demiflow.shared_operator_state.v1'
        assert image['state_owner'] == occurrence
        assert image['owners'].keys() == {'semantic'}
        assert len(image['bindings']) == 3 and len(image['frontiers']) == 2
        assert all(binding['cache'] is None or binding['cache']['roles']['when'] == 'semantic'
                   for binding in image['bindings'].values())
        assert len({frontier['owner'] for frontier in image['frontiers'].values()}) == 2
    events = [json.loads(line) for line in (tmp_path / 'events').read_text().splitlines()]
    assert [v['event'] for v in events].count('start') == 1
    assert [v['event'] for v in events].count('close') == 1
    assert [v['event'] for v in events].count('snapshot') == len(traces)
    assert events[-1] == {'event': 'close', 'calls': 24, 'predicates': 16}


@pytest.mark.parametrize('worker_mode', ['thread', 'process'])
def test_shared_cache_restores_semantic_actor_once_from_original_cut(tmp_path, monkeypatch, worker_mode):
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    traces = capture_images(monkeypatch)
    original = DataflowCheckpointCoordinator.commit
    fault = []
    def interrupt(coordinator, *args, **kwargs):
        image = original(coordinator, *args, **kwargs)
        if traces and not image.cut.final and not fault:
            shared = [state['value'] for _occ, state in traces[-1]['states'] if state['mode'] == 'hooks']
            if shared:
                fault.append(shared[0]['owners']['semantic']['value'])
                raise RuntimeError('shared-cache-cut')
        return image
    with pytest.raises(RuntimeError, match='shared-cache-cut'):
        with RunContext.start(tmp_path / 'run', limits=LIMITS) as run, _local_execution(worker_mode=worker_mode, workers=3, batch_rows=2):
            with monkeypatch.context() as patch:
                patch.setattr(DataflowCheckpointCoordinator, 'commit', interrupt)
                flow(tmp_path, Actor(tmp_path / 'events')).materialize()
    assert len(fault) == 1
    with RunContext.resume(run.ref), _local_execution(worker_mode=worker_mode, workers=3, batch_rows=2):
        rows = flow(tmp_path, Actor(tmp_path / 'events')).materialize().take_all(max_rows=16, max_bytes=65536)
    assert sorted(rows, key=lambda row: row['id']) == [{'id': n} for n in range(8)]
    events = [json.loads(line) for line in (tmp_path / 'events').read_text().splitlines()]
    restored = [{key: value for key, value in e.items() if key != 'event'} for e in events if e['event'] == 'restore']
    assert restored == fault
    assert events[-1] == {'event': 'close', 'calls': 24, 'predicates': 16}


class Predicate:
    def __init__(self):
        self.count = 0
        self.restores = 0

    def __call__(self, value):
        self.count += 1
        return True

    def snapshot_state(self):
        return {'count': self.count}

    def restore_state(self, image):
        self.restores += 1
        self.count = image['count']


def bound_group(tmp_path):
    from types import SimpleNamespace
    from demiflow.data.plan import CallableSpec
    from demiflow.data.result_cache import CachedMap
    from demiflow.execution.operator_bindings.dataflow_model_factory import CacheFactory
    from demiflow.execution.operator_bindings.shared_cache_state import SharedCacheState
    actor = Actor(tmp_path / 'events')
    first, second = Predicate(), Predicate()
    binding = {'owner': 'a', 'members': ['a', 'b'], 'state_owner': 'b'}
    instances = {'a': CachedMap(actor, tmp_path / 'a', 'v1', when=first, cache_when=second),
                 'b': CachedMap(actor, tmp_path / 'b', 'v1', when=second, cache_when=actor.allowed)}
    programs = {occ: SimpleNamespace(digest=occ * 64, value=CallableSpec.create(CacheFactory,
        fn_constructor_args=(CallableSpec.create(actor), tmp_path / occ, 'v1', {}, False))) for occ in instances}
    adapter = SharedCacheState(binding, programs)
    def unused(*args, **kwargs):
        raise AssertionError('hook owners must not use a separate state adapter')
    ports = SimpleNamespace(parallelism=1, snapshot_function=unused, restore_function=unused,
                            snapshot_instance=unused, restore_instance=unused)
    for occ, instance in instances.items():
        instance.bind_checkpoint_cache(occ * 64, snapshot_function=unused, restore_function=unused,
            snapshot_instance=unused, restore_instance=unused, program_digest=occ * 64)
        adapter.bind(occ, instance, services=SimpleNamespace(bounds=SimpleNamespace(max_state_bytes=65536)),
                     state_binding=ports)
    return adapter, actor, first, second


def test_shared_cache_predicate_aliases_restore_once_and_ignore_mapping_order(tmp_path):
    adapter, actor, first, second = bound_group(tmp_path)
    first.count, second.count, actor.calls = 5, 7, 11
    image = asyncio.run(adapter.snapshot())
    assert len(image['value']['owners']) == 3
    roles = image['value']['bindings']
    assert roles['a']['cache']['roles']['cache_when'] == roles['b']['cache']['roles']['when']
    image['value']['owners'] = dict(reversed(list(image['value']['owners'].items())))
    actor.calls = first.count = second.count = 0
    asyncio.run(adapter.restore(image))
    assert (actor.calls, first.count, second.count) == (11, 5, 7)
    assert first.restores == second.restores == 1
    assert sum(json.loads(line)['event'] == 'restore' for line in (tmp_path / 'events').read_text().splitlines()) == 1
    assert {v._cache_restored_generation for v in adapter.instances.values()} == {1}


@pytest.mark.parametrize('tamper', ['member', 'program', 'frontier', 'predicate', 'generation'])
def test_shared_cache_rejects_changed_identity_before_any_restore(tmp_path, tamper):
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    adapter, actor, first, second = bound_group(tmp_path)
    image = asyncio.run(adapter.snapshot())
    value = image['value']
    if tamper == 'member':
        value['members'].pop()
    elif tamper == 'program':
        value['bindings']['a']['program_digest'] = 'f' * 64
    elif tamper == 'frontier':
        value['frontiers'].pop('b')
    elif tamper == 'predicate':
        value['bindings']['b']['cache']['roles']['when'] = 'semantic'
    elif tamper == 'generation':
        value['frontiers']['a']['generation'] = True
    with pytest.raises(DataflowError, match='INCOMPATIBLE_HISTORY'):
        asyncio.run(adapter.restore(image))
    assert first.restores == second.restores == 0
    assert not any(json.loads(line)['event'] == 'restore' for line in (tmp_path / 'events').read_text().splitlines())


def test_shared_cache_combined_image_retains_original_state_hard_limit(tmp_path):
    from demiflow.execution.contracts import state_codec
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    adapter, _actor, _first, _second = bound_group(tmp_path)
    image = asyncio.run(adapter.snapshot())
    maximum = len(state_codec.dumps(image, max_bytes=65536)) - 1
    assert all(len(state_codec.dumps(owner, max_bytes=maximum)) < maximum
               for owner in image['value']['owners'].values())
    adapter.maximum = maximum
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        asyncio.run(adapter.snapshot())
    assert {v._cache_generation for v in adapter.instances.values()} == {2}
