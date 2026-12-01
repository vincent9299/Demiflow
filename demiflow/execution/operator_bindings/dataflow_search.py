"""The ordinary bound worker adapter for search row transformations."""
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity


def budget_projection(actor, bounds):
    """Passive declaration of each actual HTTP hop, without material staging."""
    from demiflow.collect.search_contract import search_facts
    from demiflow.execution.compiler_support.operator_policy import function_residency_kind
    if actor.when is not None and function_residency_kind(actor.when) != 'none':
        raise DataflowError('UNSUPPORTED_CAPABILITY',
                            'Search predicate requires its original semantic state adapter')
    if actor.request_policy_ref is not None:
        raise DataflowError('UNSUPPORTED_CAPABILITY',
                            'Search request policy requires authenticated child HTTP senders')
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
        self.actor = actor
        self.runtime = self.services = self.create_task = None

    def bind(self, services, occurrence, projection, *, request_policy_ref):
        if request_policy_ref is not None:
            raise DataflowError('UNSUPPORTED_CAPABILITY',
                                'Search request policy requires authenticated child HTTP senders')
        if self.services is not None or dict(projection) != budget_projection(self.actor, services.bounds):
            raise DataflowError('FENCED', 'Search adapter differs from its sealed resource capability')
        self.services, self.occurrence, self.projection = services, occurrence, dict(projection)

    def bind_tasks(self, create_task):
        if self.create_task is not None:
            raise DataflowError('FENCED', 'Search task owner was already bound')
        self.create_task = create_task

    async def astart(self):
        from .dataflow_search_runtime import SearchEffects, SearchRuntime
        if self.services is None or self.create_task is None:
            raise DataflowError('FENCED', 'Search lacks its ordinary worker binding')
        effects = SearchEffects(self.services, self.occurrence, self.projection)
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
