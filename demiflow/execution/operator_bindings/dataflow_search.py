"""The ordinary bound worker adapter for search row transformations."""
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity


def budget_projection(actor, bounds):
    """Passive declaration of each actual HTTP hop, without material staging."""
    from demiflow.collect.search_contract import search_facts
    search_facts(actor)
    config = actor.session.search_config
    return {'declaration_digest': identity(['ordinary-search-http-v1', actor.recovery_identity()]),
            'max_object_bytes': 0, 'max_attempts': 1, 'redirects': 0,
            'total_timeout_s': config.timeout_s,
            # The bounded callback may observe the chunk crossing max_bytes.
            'max_transfer_bytes': config.max_bytes + 65536}


class NativeSearchCall:
    def __init__(self, actor):
        from demiflow.collect.search_contract import is_native_search_actor
        if not is_native_search_actor(actor) or actor.started:
            raise DataflowError('INVALID_CONTRACT', 'Search requires its cold original declaration')
        from demiflow.data.plan import CallableSpec
        # A sealed factory argument is a declaration, never a running owner.
        self.actor = CallableSpec.create(actor).instantiate()
        self.runtime = self.services = self.create_task = None

    def bind(self, services, occurrence, projection, *, request_policy_ref):
        if (self.services is not None or request_policy_ref != self.actor.request_policy_ref
                or dict(projection) != budget_projection(self.actor, services.bounds)):
            raise DataflowError('FENCED', 'Search adapter differs from its sealed resource capability')
        self.services, self.occurrence, self.projection = services, occurrence, dict(projection)

    def bind_state(self, binding):
        from .search_state import SearchPredicateState, predicate_policy
        if predicate_policy(self.actor.when)[1] == 'function_slots_v1':
            from demiflow.execution.kernels.task_scope import clone_resident_function
            self.actor.when = clone_resident_function(self.actor.when,
                max_bytes=self.services.bounds.max_state_bytes)
        self.predicate_state = SearchPredicateState(self.actor.when, binding,
                                                    maximum=self.services.bounds.max_state_bytes)

    async def snapshot_state(self):
        return await self.predicate_state.snapshot()

    async def restore_state(self, image):
        await self.predicate_state.restore(image)

    def metrics(self):
        value = self.actor.session.snapshot_metrics().get('native_search', {})
        return {'search.' + name: value.get(name, 0) for name in (
            'search_requests', 'source_attempts', 'http_requests', 'reused', 'worker_starts')}

    def bind_tasks(self, create_task):
        if self.create_task is not None:
            raise DataflowError('FENCED', 'Search task owner was already bound')
        self.create_task = create_task

    async def astart(self):
        from .dataflow_search_runtime import SearchEffects, SearchRuntime
        if self.services is None or self.create_task is None:
            raise DataflowError('FENCED', 'Search lacks its ordinary worker binding')
        effects = SearchEffects(self.services, self.occurrence, self.projection,
                                request_policy_ref=self.actor.request_policy_ref)
        try:
            await effects.start()
        except BaseException:
            await effects.close()
            raise
        self.runtime = SearchRuntime(self.actor, effects, maximum=1, create_task=self.create_task)
        await self.runtime.start()

    async def __call__(self, row):
        return await self.runtime.call(row)

    async def astop(self):
        # The ordinary owner calls astop before cancelling background tasks.
        # Drain our real queue here so aclose only observes completed work.
        if self.runtime is not None:
            await self.runtime.close()

    async def aclose(self):
        if self.runtime is not None:
            await self.runtime.close()
