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
    finish: Callable | None = None
    restore_finish: Callable | None = None
    requires_instance: bool = False
    program_key: str | None = None



def bind_explicit_resources(declaration, *, spec, services, occurrence):
    """Bind only passive explicit resources before the original user factory.

    The Worker sees a neutral lifecycle owner and keeps the original business
    state owner. Binding is cold: no loop, socket, task or grant is created here.
    """
    from .request_client import bind_explicit_resources as bind
    resources = bind(declaration, spec=spec, services=services, occurrence=occurrence)
    return (declaration, None) if resources is None else (resources.declaration, resources)


def resolve_operator_adapter(spec: KernelSpec) -> OperatorAdapter:
    """Resolve the trusted lifecycle implementation for this sealed adapter."""
    from demiflow.execution.contracts.dataflow_kinds import (
        PROMPT_WORK_ADAPTER, binding_adapter_for, permits_execution_adapter, kinds_with,
    )

    adapter = spec.configuration.get('binding_adapter')
    if not permits_execution_adapter(spec.kind, adapter, row_local=False):
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        raise DataflowError('INVALID_CONTRACT', 'Unknown sealed operator adapter or version')
    # Instance need is a semantic fact, independent of whether its program
    # happened to be loaded. Builtins and unselected writes have no callback.
    required = spec.kind in kinds_with('instance') or (
        spec.kind == 'WriteOp' and bool(spec.configuration.get('write_selection')))
    key = spec.configuration.get('program')
    if key is None and spec.implementation_ref is not None:
        key = spec.implementation_ref.key
    facts = dict(requires_instance=required, program_key=key if required else None)
    prompt = binding_adapter_for('prompt', PROMPT_WORK_ADAPTER)
    if adapter == prompt:
        from demiflow.execution.operator_bindings.dataflow_model_journal import (
            detach_prompt_work, rebind_prompt_work,
        )
        from demiflow.execution.operator_bindings.dataflow_model_factory import prompt_residency_declared
        return OperatorAdapter(detach_prompt_work, rebind_prompt_work, prompt_residency_declared, **facts)
    if spec.kind == 'embedding' and adapter == binding_adapter_for('embedding', 'detachable_http'):
        from demiflow.execution.operator_bindings.dataflow_model_journal import (
            detach_embedding_work, rebind_embedding_work,
        )
        from demiflow.execution.operator_bindings.dataflow_model_factory import embedding_residency_declared
        return OperatorAdapter(detach_embedding_work, rebind_embedding_work, embedding_residency_declared, **facts)
    if spec.kind == 'WriteOp':
        from demiflow.execution.kernels.dataflow import finish_kernel, restore_finish_cursor
        return OperatorAdapter(finish=finish_kernel, restore_finish=restore_finish_cursor, **facts)
    return OperatorAdapter(**facts)


def bind_tasks(target, *, create_task):
    """Wire existing platform owners that have a managed service task entry point."""
    from demiflow.execution.operator_bindings.dataflow_models import bind_model_service_tasks
    bind_model_service_tasks(target, create_task=create_task)
    from demiflow.execution.operator_bindings.dataflow_search import NativeSearchCall
    if type(target) is NativeSearchCall:
        target.bind_tasks(create_task)


def bind_invocation(target, *, record_ids: tuple[str, ...], ordinal: int) -> None:
    """Bind the original immutable call context, never mutable actor attributes.

    Native model/resource adapters read this same RowScope. Ordinary callbacks
    need no target hook; a user method with this name is not a platform port.
    """
    from demiflow.execution.worker.row_scope import current_row_scope
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    if (type(record_ids) is not tuple or not record_ids
            or any(type(key) is not str or not 0 < len(key) <= 128 for key in record_ids)
            or type(ordinal) is not int or not 0 <= ordinal < 2**63):
        raise DataflowError('INVALID_CONTRACT', 'Invocation requires bounded original members and ordinal')
    scope = current_row_scope()
    if scope is None or scope.record_ids != record_ids or scope.ordinal != ordinal:
        raise DataflowError('FENCED', 'Invocation binding differs from the original call scope')


async def detach_work(target, *, adapter: OperatorAdapter, deadline: float):
    """Run the declared work cleanup on the original actor loop."""
    if adapter.detach is not None:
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

    from demiflow.objects import ReadLocalObject
    if type(instance) is ReadLocalObject and instance.store is not None:
        from demiflow.execution.storage.owned_content import bind_external_content
        instance._external_make_reference = bind_external_content(instance.store,
            spec=spec, services=services, occurrence=occurrence)
        instance._external_check_stop = services.check_stop

    from demiflow.collect.document_receipts import ReadDocumentReceipt
    if type(instance) is ReadDocumentReceipt:
        instance.bind_materials(store=services.store, bounds=services.bounds,
                               run_id=services.assignment.run_id, check_stop=services.check_stop)

    from demiflow.operators.lookup import LanceLookup
    from demiflow.collect.reading import ReadDocuments
    if type(instance) in (LanceLookup, ReadDocuments):
        instance.bind_state(state_binding(), services.bounds.max_state_bytes)

    if isinstance(instance, CacheCall):
        from demiflow.data.result_cache import CachedFixedBatch
        if type(instance) is CachedFixedBatch:
            from demiflow.execution.contracts.dataflow import stage_resident_bytes
            instance.bind_runtime_window(services.bounds, stage_resident_bytes(services.assignment))
        state = state_binding()
        restriction = instance.validate_runtime_state(state.parallelism)
        if restriction is not None:
            state.mark_restriction(restriction)
        cache_identity = (['cache-state-owner-v2', *state.identity_parts, occurrence]
                          if spec.configuration.get('shared_actor') else ['cache-state-owner-v1', *state.identity_parts])
        instance.bind_checkpoint_cache(record_identity(cache_identity),
            snapshot_function=state.snapshot_function, restore_function=state.restore_function,
            snapshot_instance=state.snapshot_instance, restore_instance=state.restore_instance,
            program_digest=services.programs[spec.configuration.get('program') or spec.implementation_ref.key].digest,
            model_identity=_cache_model_identity(spec, services=services, occurrence=occurrence))
        from demiflow.execution.operator_bindings.dataflow_models import bind_cached_model_services

        bind_cached_model_services(instance.fn, services=services, node_id=occurrence)
    return instance



def _cache_model_identity(spec, *, services, occurrence):
    """Use the already admitted assignment selector, never a model URI."""
    if 'predict_step' not in spec.configuration:
        return None
    from collections.abc import Mapping
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    bindings = services.assignment.model_bindings
    model = bindings.get(occurrence) if isinstance(bindings, Mapping) else None
    program = services.programs[spec.configuration.get('program') or spec.implementation_ref.key]
    if (not isinstance(model, Mapping) or model.get('step') != spec.configuration['predict_step']
            or model.get('predictor_digest') != program.digest):
        raise DataflowError('FENCED', 'Cache model differs from the original sealed predictor selection')
    required = ('manifest_digest', 'step', 'predictor_digest')
    if not all(key in model for key in required):
        raise DataflowError('FENCED', 'Cache model has no original fixed manifest identity')
    return {key: model[key] for key in required}


def bind_driver_services(nodes, *, action_id, limits, bind_request_budgets, request_workspace,
                         bounds=None, ports=None, bind_operator_bindings=None,
                         action_kind=None, replaying=False, managed=False,
                         object_reference_name=None, read_artifact=None, temporary_bytes=None,
                         persist_received=None, bind_object_outputs=None, reserve_storage=None,
                         effect_watermark=None, driver_operation_workspace=None):
    """Build the one fixed driver adapter inside its original cold reservation.

    All callbacks are prebound capabilities. The operator never receives the
    RunContext, journal service, database or root artifact store. The same hold
    is adopted before leaving the workspace and retained through actual exit.
    """
    from .request_budgets import bind_request_budgets as bind, request_workspace_bound
    size = request_workspace_bound(nodes)
    if ports is not None:
        from .driver_model_records import DriverModelRecords, model_binding_workspace_bound
        size += model_binding_workspace_bound(nodes)
        if bind_operator_bindings is None or bounds is None:
            raise ValueError('Driver adapters require their original owner binding and bounds')
    image_type = None
    if read_artifact is not None:
        from .dataflow_model_media import ImageCommandHandler, image_binding_workspace_bound
        image_type = ImageCommandHandler
        size += image_binding_workspace_bound(nodes, bounds)
    if not size:
        return
    with request_workspace(size):
        bind(nodes, action_id=action_id, limits=limits, bind=bind_request_budgets)
        if ports is not None:
            image = (image_type(nodes, bounds=bounds, limits=limits, read_artifact=read_artifact,
                temporary_bytes=temporary_bytes, persist_received=persist_received,
                bind_object_outputs=bind_object_outputs, reserve_storage=reserve_storage,
                effect_watermark=effect_watermark, driver_operation_workspace=driver_operation_workspace)
                if image_type is not None else None)
            owner = DriverModelRecords(nodes, action_id=action_id, action_kind=action_kind,
                replaying=replaying, managed=managed, bounds=bounds, limits=limits, ports=ports,
                image_handler=image, object_reference_name=object_reference_name)
            bind_operator_bindings(owner.bindings())
