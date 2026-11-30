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
        adapter.rebind(instance, services=services, node_id=occurrence)
        return instance
    if spec.kind in {'prompt', 'embedding', 'agent', 'fetch', 'document'}:
        from demiflow.execution.operator_bindings.dataflow_models import bind_model_services

        instance = bind_model_services(instance, spec, services=services)

    from demiflow.execution.native_queue.dataflow_acquisition_call import AcquisitionCall, ProducerCall
    from demiflow.execution.operator_bindings.dataflow_search import NativeSearchCall
    import sys

    budget = spec.configuration.get('resource_budget')
    if budget is not None:
        from demiflow.execution.operator_bindings.dataflow_fetch import FetchCall
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        if (type(instance) not in (FetchCall, NativeSearchCall) or
                type(instance) is FetchCall and not spec.configuration.get('material_output')):
            raise DataflowError('FENCED', 'Sealed budget has no matching bound sender adapter')
        instance.bind(services, occurrence, budget, request_policy_ref=spec.configuration.get('request_policy_ref'))

    # A sealed legacy writer has already loaded its implementation. Binding an
    # ordinary callable should leave the publication stack unloaded.
    stream_lance = sys.modules.get('demiflow.execution.native_queue.dataflow_stream_lance')
    stream_lance_type = vars(stream_lance).get('StreamLanceCall') if stream_lance is not None else None
    if any(type(instance) is adapter for adapter in (AcquisitionCall, ProducerCall, stream_lance_type)):
        instance.bind(services, occurrence)

    from demiflow.data.result_cache import CacheCall

    if isinstance(instance, CacheCall):
        state = state_binding()
        restriction = instance.validate_runtime_state(state.parallelism)
        if restriction is not None:
            state.mark_restriction(restriction)
        instance.bind_checkpoint_cache(record_identity(['cache-state-owner-v1', *state.identity_parts]),
            snapshot_function=state.snapshot_function, restore_function=state.restore_function,
            snapshot_instance=state.snapshot_instance, restore_instance=state.restore_instance)
        from demiflow.execution.operator_bindings.dataflow_models import bind_cached_model_services

        bind_cached_model_services(instance.fn, services=services, node_id=occurrence)
    return instance
