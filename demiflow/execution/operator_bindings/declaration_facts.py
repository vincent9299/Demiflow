"""Cold domain projections owned by the implementations they describe.

No KernelSpec or resource allocation is constructed here. All byte quantities
are hard declared capacities in bytes, not measured process RSS.
"""
from dataclasses import dataclass
from typing import Any, Mapping
from demiflow.data.plan import CallableSpec
from demiflow.execution.contracts.dataflow_errors import DataflowError

ROUTED_PROMPT, PROMPT, CACHE = 'routed_prompt', 'prompt', 'cache'
TYPED_ROW_EXPANSION, OUTPUT_FIELD_BYTES = 10, 4096

@dataclass(frozen=True)
class DomainVariant:
    """Passive domain tag, sealed configuration additions and optional state policy."""
    name: str
    configuration: Mapping[str, Any]
    state: str | None = None

def model_variant(declaration) -> str | None:
    """Which model factory a validated native declaration names, if any."""
    if declaration is None:
        return None
    from demiflow.execution.operator_bindings.dataflow_model_factory import CacheFactory, PromptFactory, RoutedPromptFactory, EmbeddingFactory
    if declaration.target is RoutedPromptFactory:
        return ROUTED_PROMPT
    if declaration.target is PromptFactory:
        return PROMPT
    if declaration.target is CacheFactory:
        return CACHE
    if declaration.target is EmbeddingFactory:
        return 'embedding'
    return None

def cache_runtime_state(callable_spec):
    """What the cache wrapper says about nested callback state; ``None`` means recoverable."""
    owner = getattr(callable_spec.target, '__self__', callable_spec.target)
    return owner.validate_runtime_state()

def fixed_batch_cache_predicates(declaration):
    from .dataflow_model_factory import _PREDICTION_CACHE_ARGUMENT
    if (type(declaration) is not CallableSpec
            or _PREDICTION_CACHE_ARGUMENT not in declaration.call_kwargs):
        return None
    predicates = declaration.call_kwargs[_PREDICTION_CACHE_ARGUMENT]
    if (not declaration.is_class or declaration.call_args
            or set(declaration.call_kwargs) != {_PREDICTION_CACHE_ARGUMENT}
            or type(predicates) is not dict or set(predicates) - {'when', 'cache_when'}
            or any(not callable(value) for value in predicates.values())):
        raise DataflowError('INVALID_CONTRACT', 'Invalid fixed batch cache declaration')
    return predicates

def local_read_roots(operation):
    """The original sealed native read capabilities, without broadening roots."""
    fetch = _ordinary_fetch_declaration(operation)
    if fetch is not None and fetch.policy.local is not None:
        return (fetch.policy.local.root,)
    from demiflow.data.plan import actor_owner
    from sys import modules
    receipts = modules.get('demiflow.collect.document_receipts')
    actor = actor_owner(getattr(getattr(operation, 'callable', None), 'target', None))
    if type(actor) is getattr(receipts, 'ReadDocumentReceipt', None) and actor.run_ref is not None:
        return (actor.run_ref.directory,)
    return ()

def _ordinary_fetch_declaration(operation):
    from sys import modules
    fetch = modules.get('demiflow.collect.fetch_declaration')
    callable_spec = getattr(operation, 'callable', None)
    # Another compilation can observe the module before its factory is bound.
    factory = getattr(fetch, 'FetchFactory', None)
    if factory is not None and getattr(callable_spec, 'target', None) is factory:
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        from demiflow.data.plan import MapOp

        args = callable_spec.constructor_args
        controls = getattr(operation, 'stream_options', None)
        if (type(operation) is not MapOp or controls is None or len(args) != 1
                or type(args[0]) is not fetch.FetchDeclaration
                or callable_spec.constructor_kwargs or callable_spec.call_args or callable_spec.call_kwargs
                or controls.execution != 'inline' or controls.concurrency != args[0].concurrency
                or controls.callable_scope != 'stage' or controls.row_result != 'mapping'
                or controls.catch or operation.cache is not None):
            raise DataflowError('INVALID_CONTRACT', 'Download requires its passive ordinary declaration')
        return args[0]
    return None

def native_variant(operation, declaration, *, bounds=None) -> DomainVariant | None:
    """Recognise a service declaration and compute the configuration it adds."""
    fetch = _ordinary_fetch_declaration(operation)
    if fetch is not None:
        configuration = {'resource_budget': fetch.budget_projection(bounds), 'material_output': True}
        if fetch.request_policy_ref is not None:
            configuration['request_policy_ref'] = fetch.request_policy_ref
        return DomainVariant('resource_material_output', configuration)
    # This exact domain reader is an ordinary callback. The planner receives
    # generic read/recovery facts, never a domain operation or dispatch branch.
    from demiflow.data.plan import actor_owner
    actor = actor_owner(getattr(getattr(operation, 'callable', None), 'target', None))
    from sys import modules
    receipts = modules.get('demiflow.collect.document_receipts')
    if type(actor) is getattr(receipts, 'ReadDocumentReceipt', None):
        return DomainVariant('verified_read', {'material_output': True}, 'none')
    reading = modules.get('demiflow.collect.reading')
    if type(actor) is getattr(reading, 'ReadDocuments', None):
        from demiflow.execution.operator_bindings.predicate_state import predicate_policy
        controls = getattr(operation, 'stream_options', None)
        concurrency = getattr(controls, 'concurrency', 1)
        if actor.reuse_workers > concurrency * actor.document_concurrency:
            raise DataflowError('INVALID_CONTRACT',
                               'reuse_workers exceeds the admitted map document concurrency')
        predicate_mode = predicate_policy(actor.when)[1]
        unproven = (predicate_mode == 'nonrecoverable'
                    or predicate_policy(actor.context.build_inputs)[1] != 'none')
        # A stateless predicate adds no semantic state to the reconstructible
        # reader services. Mutable predicates keep their original adapter.
        state = 'nonrecoverable' if unproven else 'none' if predicate_mode == 'none' else 'adapter'
        return DomainVariant('verified_read', {}, state)
    if declaration is None:
        return None
    name, configuration, state = None, {}, None
    search = modules.get('demiflow.execution.operator_bindings.dataflow_search')
    if search is not None and declaration.target is getattr(search, 'NativeSearchCall', None):
        from demiflow.execution.operator_bindings.dataflow_search import budget_projection
        from demiflow.execution.operator_bindings.search_state import semantic_state
        name = 'resource_effect'
        from .process_lifecycle import declaration_requirements
        configuration['process_lifecycle'] = [dict(item) for item in declaration_requirements(declaration, bounds=bounds)]
        state = semantic_state(declaration.constructor_args[0])
        configuration['resource_budget'] = budget_projection(declaration.constructor_args[0], bounds)
        if declaration.constructor_args[0].request_policy_ref is not None:
            configuration['request_policy_ref'] = declaration.constructor_args[0].request_policy_ref
    from demiflow.operators.lookup import LanceLookup
    if declaration.target is LanceLookup:
        from demiflow.execution.operator_bindings.predicate_state import predicate_policy
        _, mode, _ = predicate_policy(declaration.constructor_kwargs.get('when'))
        name = 'lookup'
        state = 'nonrecoverable' if mode == 'nonrecoverable' else 'none' if mode == 'none' else 'adapter'
    return DomainVariant(name, configuration, state) if name is not None else None

def declared_output_growth(operation, *, row_bytes):
    """Bytes a per-record call of an exact platform actor can add to its input row, or None.

    Only actors whose own code bounds what they append supply it, from their
    declared facts. Never probe an unknown callable or run its constructor.
    """
    fetch = _ordinary_fetch_declaration(operation)
    if fetch is not None:
        return fetch.appended_bytes_bound()
    import types
    from demiflow.data.plan import CallableSpec
    declaration = getattr(operation, 'callable', None)
    if not isinstance(declaration, CallableSpec):
        return None
    target = declaration.target
    actor = target.__self__ if type(target) is types.MethodType else target
    from demiflow.operators.lookup import LanceLookup
    from demiflow.kv import Lookup
    if type(actor) in (LanceLookup, Lookup):
        return TYPED_ROW_EXPANSION * actor.max_bytes + OUTPUT_FIELD_BYTES
    from sys import modules
    search = modules.get('demiflow.collect.operators')
    if type(actor) is getattr(search, 'SearchWeb', None):
        # The bound worker adapter validates the complete ordinary output row
        # with document(row, response_bytes(...)) before it leaves the kernel.
        from demiflow.collect.search_contract import response_bytes
        return TYPED_ROW_EXPANSION * response_bytes(row_bytes) + OUTPUT_FIELD_BYTES
    from demiflow.operator_llm.runtime import PromptActor
    if type(actor) is PromptActor:
        # A plain text prompt bounds its one appended field by its response cap.
        bound = actor.appended_bytes_bound()
        return None if bound is None else TYPED_ROW_EXPANSION * bound + OUTPUT_FIELD_BYTES
    return None

def operator_instance_resident_bytes(operation):
    """Indivisible instance-owned bytes already included in the kernel profile.

    Exact platform owners describe their existing cache capacities. Zero means
    there is no independently proven instance share to split from that profile;
    it does not assert zero heap/RSS or release unknown business-owned objects.
    Program decoding and per-call buffers never become instance residency here.
    """
    import types
    declaration = getattr(operation, 'callable', None)
    if not isinstance(declaration, CallableSpec):
        return 0
    target = declaration.target
    actor = target.__self__ if type(target) is types.MethodType else target
    from demiflow.operators.lookup import LanceLookup
    if type(actor) is LanceLookup:
        return 8 * 1024**2
    from demiflow.lance.search import VectorSearch
    if type(actor) is VectorSearch:
        from demiflow.lance.flow_contract import vector_search_facts
        options = vector_search_facts(operation)['arguments']['options']
        return options['index_cache_size_bytes'] + options['metadata_cache_size_bytes']
    return 0

def collect_fixed_residency(operation, *, concurrency):
    """Fixed native collect workspace, counted once per actual concurrent call.

    Only exact platform actors supply facts. Never probe attributes of an
    unknown callable or execute its constructor while compiling a plan.
    """
    fetch = _ordinary_fetch_declaration(operation)
    if fetch is not None:
        return fetch.reserved_bytes(concurrency)
    import types
    from demiflow.data.plan import CallableSpec
    declaration = getattr(operation, 'callable', None)
    if not isinstance(declaration, CallableSpec):
        return 0
    target = declaration.target
    actor = target.__self__ if type(target) is types.MethodType else target
    if actor is None or type(actor) in (types.FunctionType, types.BuiltinFunctionType):
        return 0
    from sys import modules
    search = modules.get('demiflow.collect.operators')
    if type(actor) is getattr(search, 'SearchWeb', None):
        from demiflow.collect.search_contract import search_facts
        return search_facts(actor, concurrency=concurrency)['reserved_bytes']
    from demiflow.operators.lookup import LanceLookup
    if type(actor) is LanceLookup:
        return operator_instance_resident_bytes(operation) + 2 * concurrency * actor.max_bytes
    from demiflow.lance.search import VectorSearch
    if type(actor) is VectorSearch:
        from demiflow.lance.flow_contract import vector_search_facts
        options = vector_search_facts(operation)['arguments']['options']
        # Each actual query owns its scan, Arrow/Python results and converted
        # query vector. The table caches belong to the single shared instance.
        # Both profile endpoints call this function: codec slack cannot reclaim
        # any of these native declarations. This is admitted capacity, not a
        # claim that arbitrary native libraries have no other process RSS.
        call = (options['io_buffer_size'] + options['max_result_bytes']
                + options['max_python_result_bytes'] + 8 * options['max_query_dimensions'])
        return operator_instance_resident_bytes(operation) + concurrency * call
    from demiflow.operator_llm.packing import PackPromptInputs, packing_facts
    if type(actor) is PackPromptInputs:
        facts = packing_facts(actor)
        return facts['reserved_bytes'] // actor.arguments['concurrency'] * concurrency
    from demiflow.objects import ReadLocalObject
    from demiflow.collect.documents import DecodeDocument
    from demiflow.collect.image_resize import EncodeImage
    from demiflow.collect.wiki_syntax import ParseWikitext
    if type(actor) not in (ReadLocalObject, DecodeDocument, EncodeImage, ParseWikitext):
        return 0
    from demiflow.collect.flow_contract import collect_facts
    facts = collect_facts(actor)
    # The original declaration already includes its concurrency. A public map
    # may override that value: use the actual scheduled concurrency exactly once.
    return facts['reserved_bytes'] // actor.arguments['concurrency'] * concurrency

def declaration_facts(operation, *, bounds, concurrency):
    from .dataflow_model_factory import native_model_declaration
    from demiflow.execution.compiler_support.operator_policy import classify_operator_state, function_residency_kind

    declaration = native_model_declaration(operation)
    model = model_variant(declaration)
    variant = native_variant(operation, declaration, bounds=bounds)
    callable_spec = getattr(operation, 'callable', None)
    external_stores = ()
    if type(callable_spec) is CallableSpec:
        from demiflow.execution.operator_bindings.passive_facts import external_content_declarations
        external_stores = external_content_declarations(callable_spec)
        if external_stores:
            from demiflow.data.plan import MapOp
            if type(operation) is not MapOp:
                raise DataflowError('UNSUPPORTED_CAPABILITY',
                                   'External reader requires the registered MapOp material adapter')
    state = None
    ownership = 'none'
    if isinstance(callable_spec, CallableSpec):
        target = callable_spec.target
        import functools
        import types
        if (type(target) is types.MethodWrapperType and target.__name__ == '__call__'
                and type(target.__self__) is functools.partial):
            target = target.__self__
        while isinstance(target, functools.partial):
            target = target.func
        policy = classify_operator_state(target, phase='declaration')
        ownership = policy.ownership
        state = {'function': 'none', 'factory': 'auto_json', 'auto_json': 'auto_json',
                 'hooks': 'adapter', 'unsupported': 'nonrecoverable'}[policy.mode]
        if policy.mode == 'function':
            state = function_residency_kind(callable_spec.target, call_args=callable_spec.call_args,
                                            call_kwargs=callable_spec.call_kwargs)
        elif model == 'cache' and getattr(operation, 'cache', None) is None and cache_runtime_state(callable_spec) is not None:
            state = 'nonrecoverable'
    from demiflow.data.plan import StreamGroupBatchesOp
    if type(operation) is StreamGroupBatchesOp:
        # pack_group is only the passive row shape. The native grouping
        # algorithm owns pending members, dependencies and its relative timer.
        state, ownership = 'auto_json', 'partitionable'
    if model == 'cache':
        # CacheCall owns the original callbacks and authenticated frontier even
        # when the underlying business function itself has no mutable slots.
        if getattr(operation, 'cache', None) is not None:
            from demiflow.data.result_cache import cache_state_restriction
            restriction = cache_state_restriction(callable_spec.target,
                operation.cache.get('when'), operation.cache.get('cache_when'),
                call_args=callable_spec.call_args, call_kwargs=callable_spec.call_kwargs,
                concurrency=operation.stream_options.concurrency if operation.stream_options is not None else 1)
            state = 'nonrecoverable' if restriction is not None else 'adapter'
        else:
            state = 'adapter' if state != 'nonrecoverable' else state
    predicates = fixed_batch_cache_predicates(callable_spec)
    if predicates is not None:
        from demiflow.data.result_cache import cache_state_restriction
        restriction = cache_state_restriction(callable_spec.target,
            predicates.get('when'), predicates.get('cache_when'), concurrency=concurrency)
        state = 'nonrecoverable' if restriction is not None else 'adapter'
    from demiflow.execution.operator_bindings.dataflow_model_factory import prompt_residency_declared
    embedding_residency = False
    if model == 'embedding':
        from demiflow.execution.operator_bindings.dataflow_model_factory import embedding_residency_declared
        embedding_residency = embedding_residency_declared(declaration)

    from demiflow.execution.operator_bindings.request_budgets import declaration_budgets
    from demiflow.execution.operator_bindings.driver_model_records import offline_driver_configuration
    from demiflow.execution.operator_bindings.dataflow_model_media import declaration_driver_workspace
    from demiflow.operator_llm.response_records import declaration_record_facts
    record_facts = declaration_record_facts(declaration)
    from demiflow.execution.operator_bindings.request_client import request_client_facts, request_resource_bytes
    resource_refs, resource_count = request_client_facts(callable_spec)
    resource_bytes = request_resource_bytes(count=resource_count, concurrency=concurrency,
                                            row_bytes=bounds.max_row_bytes)
    facts = dict(declaration=declaration, model=model, variant=variant, state=state, ownership=ownership,
                local_read_roots=local_read_roots(operation),
                prompt_residency=prompt_residency_declared(declaration),
                embedding_residency=embedding_residency,
                external_content_stores=external_stores,
                request_budgets=declaration_budgets(declaration),
                driver_model_configuration=offline_driver_configuration(declaration),
                driver_workspace_bytes=declaration_driver_workspace(declaration, bounds),
                explicit_request_resources=({'policy_refs': list(resource_refs), 'count': resource_count}
                                            if resource_count else None),
                request_resource_bytes=resource_bytes,
                response_record_facts=record_facts, additional_instance_bytes=record_facts[0] + resource_bytes)
    # A cold declaration never imports an unrelated live search adapter. A
    # real NativeSearchCall class already has its defining module loaded.
    from sys import modules
    search = modules.get('demiflow.execution.operator_bindings.dataflow_search')
    if declaration is not None and search is not None and declaration.target is getattr(search, 'NativeSearchCall', None):
        from demiflow.collect.search_contract import search_facts
        network = search_facts(declaration.constructor_args[0], concurrency=concurrency).get('browser_network')
        if network is not None:
            facts['browser_network'] = network
    return facts
