"""Bind trusted operator adapters to the services of one admitted work."""
from dataclasses import dataclass
from typing import Callable

from demiflow.execution.contracts.dataflow import KernelSpec, RuntimeServices
from demiflow.execution.contracts.record_codec import record_identity


@dataclass(frozen=True, slots=True)
class OperatorStateBinding:
    identity_parts: tuple[str | int | None, ...]
    parallelism: int
    mark_restriction: Callable[[str], None]
    snapshot_function: Callable
    restore_function: Callable
    snapshot_instance: Callable
    restore_instance: Callable


@dataclass(frozen=True, slots=True)
class OperatorAdapter:
    detach: Callable | None = None
    rebind: Callable | None = None
    admits: Callable | None = None


_DEFAULT_ADAPTER = OperatorAdapter()


def resolve_operator_adapter(spec: KernelSpec) -> OperatorAdapter:
    """Resolve the trusted lifecycle implementation for this sealed adapter."""
    from demiflow.execution.contracts.dataflow_kinds import PROMPT_WORK_ADAPTER, binding_adapter_for

    adapter = spec.configuration.get('binding_adapter')
    prompt = binding_adapter_for('prompt', PROMPT_WORK_ADAPTER)
    if adapter == prompt:
        from demiflow.execution.operator_bindings.dataflow_model_journal import (
            detach_prompt_work, rebind_prompt_work,
        )
        from demiflow.execution.operator_bindings.dataflow_model_factory import prompt_residency_declared
        return OperatorAdapter(detach_prompt_work, rebind_prompt_work, prompt_residency_declared)
    return _DEFAULT_ADAPTER


def bind_tasks(target, *, create_task):
    """Wire existing platform owners that have a managed service task entry point."""
    from demiflow.execution.operator_bindings.dataflow_models import bind_model_service_tasks
    bind_model_service_tasks(target, create_task=create_task)
    from demiflow.execution.operator_bindings.dataflow_search import NativeSearchCall
    if type(target) is NativeSearchCall:
        target.bind_tasks(create_task)


async def detach_work(target, *, adapter: OperatorAdapter, deadline: float):
    """Run the declared work cleanup on the original actor loop."""
    await adapter.detach(target, deadline=deadline)


def bind_work(instance, spec: KernelSpec, *, occurrence: str, services: RuntimeServices,
              state_binding: Callable[[], OperatorStateBinding], adapter: OperatorAdapter,
              rebind=False):
    """Install the original narrow services, including on a drained resident instance."""
    if rebind:
        return adapter.rebind(instance, spec=spec, services=services, node_id=occurrence)
    if spec.kind in {'prompt', 'embedding', 'agent', 'fetch'}:
        from demiflow.execution.operator_bindings.dataflow_models import bind_model_services

        instance = bind_model_services(instance, spec, services=services)

    from demiflow.execution.operator_bindings.dataflow_search import NativeSearchCall

    budget = spec.configuration.get('resource_budget')
    if budget is not None:
        from demiflow.execution.operator_bindings.dataflow_fetch import FetchCall
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        if (type(instance) not in (FetchCall, NativeSearchCall) or
                type(instance) is FetchCall and not spec.configuration.get('material_output')):
            raise DataflowError('FENCED', 'Sealed budget has no matching bound sender adapter')
        instance.bind(services, occurrence, budget, request_policy_ref=spec.configuration.get('request_policy_ref'))
        if type(instance) is NativeSearchCall:
            instance.bind_state(state_binding())

    from demiflow.data.result_cache import CacheCall

    from .write_selection import WriteSelection
    if type(instance) is WriteSelection:
        instance.bind_state(state_binding(), services.bounds.max_state_bytes)

    from demiflow.collect.document_receipts import ReadDocumentReceipt
    if type(instance) is ReadDocumentReceipt:
        instance.bind_materials(store=services.store, bounds=services.bounds,
                               run_id=services.assignment.run_id, check_stop=services.check_stop)

    from demiflow.operators.lookup import LanceLookup
    from demiflow.collect.reading import ReadDocuments
    if type(instance) in (LanceLookup, ReadDocuments):
        instance.bind_state(state_binding(), services.bounds.max_state_bytes)

    if isinstance(instance, CacheCall):
        state = state_binding()
        restriction = instance.validate_runtime_state(state.parallelism)
        if restriction is not None:
            state.mark_restriction(restriction)
        cache_identity = (['cache-state-owner-v2', *state.identity_parts, occurrence]
                          if spec.configuration.get('shared_actor') else ['cache-state-owner-v1', *state.identity_parts])
        instance.bind_checkpoint_cache(record_identity(cache_identity),
            snapshot_function=state.snapshot_function, restore_function=state.restore_function,
            snapshot_instance=state.snapshot_instance, restore_instance=state.restore_instance,
            program_digest=services.programs[spec.configuration.get('program') or spec.implementation_ref.key].digest)
        from demiflow.execution.operator_bindings.dataflow_models import bind_cached_model_services

        bind_cached_model_services(instance.fn, services=services, node_id=occurrence)
    return instance


def bind_driver_services(nodes, *, action_id, limits, bind_request_budgets, request_workspace):
    """Bind operator-owned driver declarations through prebound narrow ports.

    Only the original sealed nodes, finite read-only limits, and capability
    callback cross this boundary; no RunContext, journal, database or service.
    """
    from .request_budgets import bind_request_budgets as bind, request_workspace_bound
    size = request_workspace_bound(nodes)
    if size:
        # This narrow context returns no account/hold/authority to the operator.
        # The fixed binder transfers that same hold to the actual 15 owner.
        with request_workspace(size):
            bind(nodes, action_id=action_id, limits=limits, bind=bind_request_budgets)
