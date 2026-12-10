"""Passive native declarations; live clients/coordinators are worker-owned."""

import re
from demiflow.execution.contracts.dataflow_errors import DataflowError
from dataclasses import replace
from demiflow.operator_llm.declaration import PromptCallSpec

from demiflow.data.plan import CallableSpec, EmbeddingMapOp


def owned_operator_factory(declaration):
    """Prove an exact platform factory has only cold, data-only bindings.

    The ordinary factory classifier deliberately rejects mutable captures in
    business methods. A trusted adapter instead authenticates its own passive
    constructor: no caller-owned actor, native handle or state hook is copied.
    This fact does not describe unknown classes or make their state recoverable.
    """
    from demiflow.collect.fetch_declaration import FetchFactory, FetchDeclaration
    if type(declaration) is CallableSpec and declaration.target is FetchFactory:
        if (len(declaration.constructor_args) != 1
                or type(declaration.constructor_args[0]) is not FetchDeclaration
                or declaration.constructor_kwargs or declaration.call_args or declaration.call_kwargs):
            raise DataflowError('INVALID_CONTRACT', 'Fetch factory requires its cold data declaration')
        replace(declaration.constructor_args[0])  # Revalidate the passive policy, without constructing a fetch.
        return True
    from demiflow.lance.search import VectorSearch, search_declaration
    if type(declaration) is not CallableSpec or declaration.target is not VectorSearch:
        return False
    from demiflow.execution.contracts.recovery_contract import document
    if (declaration.constructor_args or declaration.call_args or declaration.call_kwargs
            or type(declaration.constructor_kwargs) is not dict):
        raise DataflowError('INVALID_CONTRACT', 'Vector factory requires its cold keyword declaration')
    document(declaration.constructor_kwargs)
    search_declaration(**declaration.constructor_kwargs)
    return True


def supports_prompt_residency(operation, settings):
    """Original ordinary HTTP settings with work-local request and response state."""
    from demiflow.operator_llm.model import PromptPack, PromptDefinition, PromptModel

    if (type(operation) is not PromptCallSpec or type(operation.config) is not PromptPack
            or any(settings.get(name) is not None for name in ('when', 'environment'))):
        return False
    if settings.get('service') is not None:
        from demiflow.services.http import restore_managed_http
        restore_managed_http(settings['service'])
    from demiflow.inference import request_policy_reference
    request_policy_reference(settings.get('request_policy'))
    prompt = operation.config.prompt_definitions[operation.prompt_name]
    if type(prompt) is not PromptDefinition or type(prompt.model) is not PromptModel:
        return False
    options = operation.options or {}
    return (prompt.model.transport == 'openai_compatible' and not prompt.model.provider
            and prompt.model.deployment is None and prompt.response_format != 'image'
            and not any(name in options for name in (
                'offline_dir', 'offline_store', 'sqlite_journal', 'journal_dir', 'systemone_batch',
                'codex_exec', 'codex_agent', 'cli')))


def prompt_residency_declared(declaration):
    """Inspect the exact passive platform factory without creating an actor."""
    return (type(declaration) is CallableSpec and declaration.target is PromptFactory
            and not declaration.constructor_kwargs and not declaration.call_args
            and not declaration.call_kwargs and len(declaration.constructor_args) == 2
            and supports_prompt_residency(*declaration.constructor_args))


def embedding_residency_declared(declaration):
    """Prove the native, cold fixed-batch factory without constructing an actor."""
    from dataclasses import asdict
    from demiflow.embeddings.model import EmbeddingModel
    from demiflow.embeddings.config import embedding_options
    from demiflow.execution.contracts.recovery_contract import document
    from demiflow.inference import request_policy_reference

    if (type(declaration) is not CallableSpec or declaration.target is not EmbeddingFactory
            or declaration.constructor_kwargs or declaration.call_args or declaration.call_kwargs
            or len(declaration.constructor_args) != 2):
        return False
    settings, policy = declaration.constructor_args
    fields = {'model', 'inputs', 'output', 'call_output', 'error_output', 'concurrency',
              'label', 'options', 'max_requests', 'service'}
    if (type(settings) is not dict or set(settings) != fields
            or type(settings['model']) is not EmbeddingModel
            or type(settings['options']) is not dict):
        return False
    request_policy_reference(policy)
    options = embedding_options(settings['options'])
    if options['sqlite_journal'] is not None:
        return False
    document({**settings, 'model': asdict(settings['model'])})
    if settings['service'] is not None:
        from demiflow.services.http import restore_managed_http
        # This validates only the canonical service declaration. No owner,
        # process, socket, task, or user factory is constructed here.
        restore_managed_http(settings['service'])
    return True


class PromptFactory:
    def __new__(cls, operation, settings):
        from demiflow.operator_llm.runtime import PromptActor, InProcessOperatorLLMCoordinator
        service = None
        if settings.get('service') is not None:
            from demiflow.execution.operator_bindings.dataflow_managed_http import restore_worker_managed_http
            service = restore_worker_managed_http(settings['service'])
        actor = PromptActor(operation, operation.config,
                            InProcessOperatorLLMCoordinator(operation.max_requests), operation.options, service=service)
        if service is not None:
            import hashlib
            from demiflow.execution.contracts.recovery_contract import document
            actor._sealed_service_declaration = hashlib.sha256(document(settings['service'], 65536)).hexdigest()
        for name in ('when', 'call_output', 'error_output', 'environment'):
            setattr(actor, name, settings.get(name))
        actor._runtime.concurrency = settings.get('concurrency', 1)
        actor._runtime.token_budget = settings.get('token_budget')
        policy = settings.get('request_policy')
        if policy is not None:
            actor._request_policy = policy
        actor._resident_prompt_declared = supports_prompt_residency(operation, settings)
        return actor


class EmbeddingFactory:
    def __new__(cls, declaration, policy):
        from demiflow.embeddings.runtime import EmbeddingActor
        if declaration.get('service') is not None:
            from demiflow.execution.operator_bindings.dataflow_managed_http import restore_worker_managed_http
            declaration = dict(declaration, service=restore_worker_managed_http(declaration['service']))
        actor = EmbeddingActor(**declaration, request_gate=None)
        actor._request_policy = policy
        from demiflow.embeddings.flow_contract import actor_declaration
        from demiflow.execution.contracts.recovery_contract import document
        actor._resident_declaration = document(actor_declaration(actor))
        return actor


class RoutedPromptFactory:
    def __new__(cls, declarations, limits, route, isolate_failures, max_requests):
        from demiflow.operator_llm.routed import RoutedPromptActor
        return RoutedPromptActor({name: value.instantiate() for name, value in declarations.items()},
            limits, route, isolate_failures=isolate_failures, max_requests=max_requests)


def reject_cached_external(declaration):
    """Refuse known native effects whose result hits cannot prove zero requests."""
    import functools
    import inspect
    target = declaration.target
    while isinstance(target, functools.partial):
        target = target.func
    owner = target.__self__ if inspect.ismethod(target) else target
    cls = owner if inspect.isclass(owner) else type(owner)
    known = {
        ('demiflow.operator_llm.runtime', 'PromptActor'),
        ('demiflow.operator_llm.routed', 'RoutedPromptActor'),
        ('demiflow.embeddings.runtime', 'EmbeddingActor'),
        ('demiflow.collect.fetch_declaration', 'FetchFactory'),
        ('demiflow.collect.operators', 'SearchWeb'),
        ('demiflow.execution.operator_bindings.dataflow_fetch', 'FetchCall'),
        ('demiflow.execution.operator_bindings.dataflow_search', 'NativeSearchCall'),
    }
    from demiflow.operator_llm.native_actor import is_native_prompt_actor
    if (is_native_prompt_actor(owner) or any((base.__module__, base.__name__) in known for base in cls.__mro__)
            or cls in (PromptFactory, EmbeddingFactory, RoutedPromptFactory)):
        raise DataflowError('UNSUPPORTED_CAPABILITY',
            'Native external effects cannot be wrapped in a result cache; use the original confirmed effect journal')


class CacheFactory:
    def __new__(cls, declaration, directory, version, options, synchronous):
        from demiflow.data.result_cache import CachedMap, CachedSyncMap
        from demiflow.execution.compiler_support.operator_policy import function_residency_kind
        from demiflow.execution.kernels.task_scope import clone_resident_callable
        reject_cached_external(declaration)
        fn = declaration.instantiate()
        reject_cached_external(CallableSpec.create(fn))
        actor = (CachedSyncMap if synchronous else CachedMap)(fn, directory, version,
            call_args=declaration.call_args, call_kwargs=declaration.call_kwargs,
            runtime_contract=declaration.runtime_contract, **options)
        if actor.validate_runtime_state() is not None:
            return actor  # Retain borrowed/aliased identity during this attempt.
        # Copy admitted function and explicit argument slots together. Actor
        # hooks cannot silently take ownership of values bound outside them.
        cloned_owners = {}
        for name in ('fn', 'when', 'cache_when'):
            value = getattr(actor, name)
            bindings = actor._bindings(name)
            if value is not None and function_residency_kind(value, **bindings) == 'adapter':
                if id(value) not in cloned_owners:
                    cloned_owners[id(value)] = clone_resident_callable(value,
                        max_bytes=actor.max_input_bytes, **bindings)
                cloned, args, kwargs = cloned_owners[id(value)]
                setattr(actor, name, cloned)
                if name == 'fn':
                    actor.call_args, actor.call_kwargs = args, kwargs
        from demiflow.data.runtime_contract import validator
        actor._validation = validator(actor.fn, actor.runtime_contract)
        return actor



def operator_owner_facts(declaration):
    """Actual passive semantic owner and independently retained adapter state."""
    from demiflow.data.plan import actor_owner
    if type(declaration) is not CallableSpec:
        return None, False
    auxiliary = declaration.target is CacheFactory
    if auxiliary:
        if len(declaration.constructor_args) != 5:
            raise DataflowError('INVALID_CONTRACT', 'Invalid cache factory declaration')
        declaration = declaration.constructor_args[0]
    return actor_owner(declaration.target), auxiliary


def instantiate_operator_adapter(declaration, spec, *, shared=False):
    """Resolve the trusted raw-result adapter; None retains ordinary binding."""
    if 'prediction_cache' in spec.configuration:
        return _instantiate_prediction_cache(declaration, spec)
    if declaration.target is not CacheFactory:
        return None
    args = declaration.constructor_args
    if len(args) != 5 or declaration.call_args or declaration.call_kwargs:
        raise DataflowError('INVALID_CONTRACT', 'Cache factory differs from its sealed map declaration')
    options = args[3]
    expected = {key: spec.configuration.get(key) if spec.kind == 'BoundMapOp' else None
                for key in ('inputs', 'output', 'outputs')}
    if any(options.get(key) != value for key, value in expected.items()):
        raise DataflowError('INVALID_CONTRACT', 'Cache binding differs from its sealed map declaration')
    if not shared:
        return declaration.instantiate()
    from demiflow.data.result_cache import CachedMap, CachedSyncMap
    inner, directory, version, options, synchronous = args
    reject_cached_external(inner)
    owner, _ = operator_owner_facts(inner)
    if owner is None:
        raise DataflowError('INVALID_CONTRACT', 'Shared cache requires the actual declared actor')
    # The original shared program bundle already preserves this object and all
    # predicate aliases. Never deepcopy or clone any of those owners here.
    return (CachedSyncMap if synchronous else CachedMap)(inner.target, directory, version,
        call_args=inner.call_args, call_kwargs=inner.call_kwargs,
        runtime_contract=inner.runtime_contract, **options)


def shared_operator_state(binding, programs):
    """Attach auxiliary state to the original shared lifecycle when declared."""
    if not any(operator_owner_facts(programs[occ].value)[1] for occ in binding['members']):
        return None
    from demiflow.execution.operator_bindings.shared_cache_state import SharedCacheState
    return SharedCacheState(binding, programs)

def native_model_declaration(operation):
    """Return a factory only after validating the original native declaration.

    No started actor, lock, client or mutable admission gate crosses the wire.
    Native fact guards remain the authority for rejecting modified/live actors.
    """
    cache = getattr(operation, 'cache', None)
    if cache is not None:
        from demiflow.data.result_cache import normalize_cache_configuration
        from demiflow.data.plan import MapOp, BoundMapOp
        if type(operation) not in (MapOp, BoundMapOp):
            raise DataflowError('INVALID_CONTRACT', 'Result cache requires an ordinary map declaration')
        options = normalize_cache_configuration(cache)
        declaration = operation.callable
        reject_cached_external(declaration)
        native = native_model_declaration(replace(operation, cache=None))
        if native is not None:
            raise DataflowError('UNSUPPORTED_CAPABILITY',
                'Native external effects cannot be wrapped in a result cache')
        directory, version = options.pop('cache_dir'), options.pop('version')
        options.update(inputs=getattr(operation, 'inputs', None), output=getattr(operation, 'output', None),
                       outputs=getattr(operation, 'outputs', None))
        synchronous = operation.stream_options is not None and operation.stream_options.execution == 'thread'
        return CallableSpec.create(CacheFactory,
            fn_constructor_args=(declaration, directory, version, options, synchronous))
    import types
    target = getattr(getattr(operation, 'callable', None), 'target', None)
    actor = target.__self__ if type(target) in (types.MethodType, types.BuiltinMethodType) else target
    # None and ordinary functions cannot be one of the exact native actor
    # classes below. Typed model operations retain their original fact guards,
    # including rejection of a forged function in place of their native actor.
    if not isinstance(operation, EmbeddingMapOp) and (
            actor is None or type(actor) in (types.FunctionType, types.BuiltinFunctionType)):
        return None
    from demiflow.operators.lookup import LanceLookup
    from demiflow.lance.search import VectorSearch
    if type(actor) is LanceLookup:
        from demiflow.lance.flow_contract import lookup_declaration
        return CallableSpec.create(LanceLookup, fn_constructor_kwargs=lookup_declaration(actor, target))
    if type(actor) is VectorSearch:
        from demiflow.data.plan import VectorSearchOp
        from .passive_facts import operator_identity_facts
        from demiflow.execution.seal.program_identity import describe
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        if type(operation) is not VectorSearchOp:
            raise DataflowError('INVALID_CONTRACT', 'Vector search requires its typed declaration')
        # Keep the original complete declaration guard, including unsupported
        # native options. The identity projection never re-enters a factory.
        operator_identity_facts(operation, projection='operation_identity', describe_value=describe)
        from demiflow.lance.flow_contract import vector_search_declaration
        return CallableSpec.create(VectorSearch, fn_constructor_kwargs=vector_search_declaration(actor))
    from demiflow.collect.search_contract import is_native_search_actor, search_facts
    if is_native_search_actor(actor):
        from demiflow.execution.operator_bindings.dataflow_search import NativeSearchCall
        from demiflow.execution.contracts.recovery_contract import identity
        search_facts(actor)
        if actor.started:
            raise ValueError('Native search requires an unstarted actor declaration')
        return CallableSpec.create(NativeSearchCall, fn_constructor_args=(actor,))
    from demiflow.data.result_cache import CachedMap, CachedSyncMap
    if type(actor) in (CachedMap, CachedSyncMap):
        from types import SimpleNamespace
        actor.validate_runtime_state()
        original = CallableSpec.create(actor.fn, fn_args=actor.call_args, fn_kwargs=actor.call_kwargs)
        original = replace(original, runtime_contract=actor.runtime_contract)
        reject_cached_external(original)
        wrapped = native_model_declaration(SimpleNamespace(callable=original))
        if wrapped is not None:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Native external effects cannot be wrapped in a result cache')
        from demiflow.data.result_cache import cache_constructor_options
        options = cache_constructor_options(actor)
        return CallableSpec.create(CacheFactory, fn_constructor_args=(original, str(actor.directory),
            actor.version, options, type(actor) is CachedSyncMap))
    from demiflow.operator_llm.routed import RoutedPromptActor
    if type(actor) is RoutedPromptActor:
        from demiflow.execution.operator_bindings.dataflow_routed_prompt import routed_declaration
        return routed_declaration(actor, target)
    from demiflow.operator_llm.native_actor import is_native_prompt_actor
    if is_native_prompt_actor(actor):
        from demiflow.operator_llm.flow_contract import prompt_constructor_settings
        settings = prompt_constructor_settings(actor, operation)
        return CallableSpec.create(PromptFactory, fn_constructor_args=(replace(actor._operation, node_id=None), settings))
    if isinstance(operation, EmbeddingMapOp):
        from demiflow.embeddings.flow_contract import embedding_constructor_parameters
        declaration, policy = embedding_constructor_parameters(operation, actor)
        return CallableSpec.create(EmbeddingFactory, fn_constructor_args=(declaration, policy))
    return None


def native_environment_names(spec, *, depth=0):
    from demiflow.data.plan import CallableSpec
    from demiflow.operator_llm.model import PromptPack, PromptDefinition, PromptModel
    from demiflow.embeddings.model import EmbeddingModel

    if type(spec) is not CallableSpec:
        return ()
    if depth > 4:
        raise DataflowError('BUDGET_EXCEEDED', 'Native environment declaration exceeds depth bound')
    args = spec.constructor_args
    if spec.target is CacheFactory:
        return native_environment_names(args[0], depth=depth + 1)
    if spec.target is RoutedPromptFactory:
        # Read only the exact passive declarations authenticated by the native
        # program pin. Route actors/clients are never instantiated here, and
        # values remain ephemeral allocation data rather than sealed identity.
        children = args[0] if len(args) == 5 else None
        if (type(children) is not dict or not 1 <= len(children) <= 32
                or any(type(name) is not str or not name
                       or type(child) is not CallableSpec or child.target is not PromptFactory
                       for name, child in children.items())):
            raise DataflowError('INVALID_CONTRACT', 'Native routed prompt environment requires original passive child declarations')
        names = tuple(sorted({name for child in children.values()
            for name in native_environment_names(child, depth=depth + 1)}))
    elif spec.target is PromptFactory:
        operation = args[0]
        if type(operation) is not PromptCallSpec or type(operation.config) is not PromptPack:
            raise DataflowError('INVALID_CONTRACT', 'Native prompt environment requires the original passive declaration')
        pack = operation.config
        if (any(type(prompt) is not PromptDefinition or type(prompt.model) is not PromptModel
                for prompt in pack.prompts)):
            raise DataflowError('INVALID_CONTRACT', 'Native prompt environment requires platform model declarations')
        # Offline inputs use the driver's sealed store and never construct an
        # HTTP provider. Match transport selection rather than treating a zero
        # request budget (which can also describe online replay) as offline.
        options = operation.options or {}
        names = () if any(key in options for key in ('offline_dir', 'offline_store')) else pack.required_environment_names
    elif spec.target is EmbeddingFactory:
        declaration = args[0]
        model = declaration.get('model') if type(declaration) is dict else None
        if type(model) is not EmbeddingModel:
            raise DataflowError('INVALID_CONTRACT', 'Native embedding environment requires the original model declaration')
        names = (model.api_key_env,) if model.api_key_env else ()
    else:
        return ()
    if len(names) > 128 or any(type(name) is not str or not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]{0,255}', name) for name in names):
        raise DataflowError('INVALID_CONTRACT', 'Native environment names must be bounded identifiers')
    return tuple(sorted(set(names)))


_PREDICTION_CACHE_ARGUMENT = '__demiflow_fixed_batch_cache__'


def prediction_cache_declaration(declaration, cache):
    """Keep the original predictor class; seal cache callbacks in its program.

    Return (CallableSpec, JSON configuration fields). The worker's original
    model binding replaces only constructor_kwargs; this existing call_kwargs
    carrier survives that binding and is consumed by our trusted adapter before
    ordinary callback argument forwarding. No callback enters KernelSpec JSON.
    """
    from demiflow.data.result_cache import normalize_cache_configuration
    if cache is None:
        return declaration, {}
    if (type(declaration) is not CallableSpec or not declaration.is_class
            or declaration.call_args or declaration.call_kwargs):
        raise DataflowError('INVALID_CONTRACT', 'Fixed batch cache requires the original predictor class')
    options = normalize_cache_configuration(cache)
    predicates = {key: options.pop(key) for key in ('when', 'cache_when') if options.get(key) is not None}
    options.pop('when', None)
    options.pop('cache_when', None)
    return replace(declaration, call_kwargs={_PREDICTION_CACHE_ARGUMENT: predicates}), {
        'prediction_cache': {'schema': 'demiflow.fixed_batch_raw_cache.v1',
                             'options': options, 'predicates': sorted(predicates)}}


def _instantiate_prediction_cache(declaration, spec):
    from collections.abc import Mapping
    from demiflow.data.result_cache import CachedFixedBatch, normalize_cache_configuration
    from demiflow.execution.contracts.dataflow import thaw_json
    config = spec.configuration['prediction_cache']
    if (spec.kind != 'MapBatchesOp' or 'predict_step' not in spec.configuration
            or not declaration.is_class or declaration.call_args
            or set(declaration.call_kwargs) != {_PREDICTION_CACHE_ARGUMENT}
            or not isinstance(config, Mapping) or set(config) != {'schema', 'options', 'predicates'}
            or config['schema'] != 'demiflow.fixed_batch_raw_cache.v1'
            or spec.configuration['execution_contract']['batch_membership'] != 'fixed'
            or spec.configuration['execution_contract']['output_cardinality'] != 'one'):
        raise DataflowError('INVALID_CONTRACT', 'Cache requires its original complete fixed predictor batch')
    predicates = declaration.call_kwargs[_PREDICTION_CACHE_ARGUMENT]
    if (not isinstance(predicates, Mapping) or sorted(predicates) != list(config['predicates'])
            or set(predicates) - {'when', 'cache_when'}
            or any(not callable(value) for value in predicates.values())
            or set(declaration.constructor_kwargs) != {'model', 'inputs', 'parameters'}):
        raise DataflowError('FENCED', 'Prediction cache lost its original model or callback binding')
    options = normalize_cache_configuration({**thaw_json(config['options']), **predicates})
    directory, version = options.pop('cache_dir'), options.pop('version')
    return CachedFixedBatch(declaration.instantiate(), directory, version, **options,
        batch_format=spec.configuration.get('batch_format', 'default'),
        parameters=declaration.constructor_kwargs['parameters'],
        inputs=declaration.constructor_kwargs['inputs'],
        expected_rows=spec.configuration['batch_size'],
        output_schema=spec.configuration['predict_output_schema'])
