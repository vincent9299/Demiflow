"""Explicit standard-callable resources, with no closure or object discovery."""
from dataclasses import dataclass, replace

from demiflow.data.plan import CallableSpec
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.operators.request_client import RequestClient


def request_resource_bytes(*, count, concurrency, row_bytes):
    # Input body, streamed response/HTTPX joined response, bounded transport/TLS
    # workspace, and the original per-resource control/pool bookkeeping. This is
    # admitted instance capacity, not a promise about arbitrary business heap.
    return count * (concurrency * (3 * row_bytes + 256 * 1024) + 512 * 1024)


def _arguments(declaration, visit):
    if type(declaration) is not CallableSpec:
        return declaration
    active = set()
    copies = {}
    visited = 0

    def walk(value, depth=0):
        nonlocal visited
        visited += 1
        if depth > 32 or visited > 100000:
            raise DataflowError('BUDGET_EXCEEDED', 'Explicit callable resources exceed the structural bound')
        if type(value) is RequestClient:
            if id(value) not in copies:
                copies[id(value)] = visit(value)
            return copies[id(value)]
        if type(value) not in (tuple, list, dict):
            return value
        if id(value) in active:
            raise DataflowError('INVALID_CONTRACT', 'Explicit resource arguments contain a cycle')
        if id(value) in copies:
            return copies[id(value)]
        if len(value) > 100000:
            raise DataflowError('BUDGET_EXCEEDED', 'Explicit resource arguments exceed the item bound')
        active.add(id(value))
        try:
            changed = None
            if type(value) is dict:
                for key, item in value.items():
                    selected = walk(item, depth + 1)
                    if selected is not item:
                        if changed is None:
                            changed = dict(value)
                        changed[key] = selected
            else:
                for index, item in enumerate(value):
                    selected = walk(item, depth + 1)
                    if selected is not item:
                        if changed is None:
                            changed = list(value)
                        changed[index] = selected
                if changed is not None and type(value) is tuple:
                    changed = tuple(changed)
            copies[id(value)] = value if changed is None else changed
            return copies[id(value)]
        finally:
            active.remove(id(value))

    return replace(declaration,
        constructor_args=walk(declaration.constructor_args),
        constructor_kwargs=walk(declaration.constructor_kwargs),
        call_args=walk(declaration.call_args), call_kwargs=walk(declaration.call_kwargs))


def request_client_facts(declaration):
    """Inspect only the original explicit arguments; never instantiate actors."""
    clients = []

    def visit(client):
        if client._runtime is not None:
            raise DataflowError('INVALID_CONTRACT', 'A live request resource cannot be sealed')
        clients.append(client)
        if len(clients) > 32:
            raise DataflowError('BUDGET_EXCEEDED', 'A callable can declare at most 32 request resources')
        return client

    _arguments(declaration, visit)
    return tuple(sorted({client.policy_ref for client in clients})), len(clients)


@dataclass
class BoundOperatorResources:
    """One instance's original resources; the Worker supplies their lifecycle."""
    declaration: CallableSpec
    resources: tuple
    retained_bytes: int

    def bind_tasks(self, *, create_task):
        for resource in self.resources:
            resource.bind_tasks(create_task=create_task)

    async def astart(self):
        for resource in self.resources:
            await resource.astart()

    async def aclose(self):
        failures = []
        for resource in reversed(self.resources):
            try:
                await resource.aclose()
            except BaseException as error:
                failures.append(error)
        if failures:
            raise BaseExceptionGroup('Original callable resources did not close', failures)

    async def detach_work(self, *, deadline):
        import asyncio
        async with asyncio.timeout_at(deadline):
            for resource in self.resources:
                await resource.detach_work()

    async def rebind_work(self, services, *, deadline):
        import asyncio
        async with asyncio.timeout_at(deadline):
            for resource in self.resources:
                await resource.rebind_work(services)


def bind_explicit_resources(declaration, *, spec, services, occurrence):
    """Copy only declared resource values for this instance and validate its seal.

    The returned declaration must be used to construct the callable. Resource
    lifecycle stays in the existing AsyncInstance; it is not semantic state.
    """
    refs, count = request_client_facts(declaration)
    expected = spec.configuration.get('explicit_request_resources')
    if not count:
        if expected is not None:
            raise DataflowError('FENCED', 'Sealed request resources are absent from the original program')
        return None
    if expected is None or tuple(expected['policy_refs']) != refs or expected['count'] != count:
        raise DataflowError('FENCED', 'Explicit request resources differ from the sealed program')
    resources = []

    def visit(client):
        from .request_client_runtime import RequestClientRuntime
        copied = RequestClient(client.policy_ref)
        runtime = RequestClientRuntime(services, occurrence, client.policy_ref,
            resource_index=len(resources), concurrency=spec.configuration.get('concurrency', 1))
        copied._runtime = runtime
        resources.append(runtime)
        return copied

    bound = _arguments(declaration, visit)
    return BoundOperatorResources(bound, tuple(resources), request_resource_bytes(count=count,
        concurrency=spec.configuration.get('concurrency', 1), row_bytes=services.bounds.max_row_bytes))
