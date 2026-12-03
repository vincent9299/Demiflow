"""Original shared cache owner fixture, independent of retired executor helpers."""
import asyncio
import json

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

