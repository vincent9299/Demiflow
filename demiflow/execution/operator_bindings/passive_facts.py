"""Pure operator-owned identity projections behind describe_operator.

The shared entry selects these projections without running the execution
factory, resource solver or business callbacks. No runtime registry is added.
"""
from collections.abc import Mapping
from dataclasses import fields
import inspect

from demiflow.data import plan as ops
from demiflow.data.runtime_contract import RuntimeContractError


def _operation_capability(operation):
    from demiflow.data.dataflow_operation import NativeOperation
    if isinstance(operation, NativeOperation):
        from demiflow.planning.dataflow_registry import operator_registry
        definition = operator_registry().get(operation.kind)
        kind = operation.kind if definition is not None else "unknown"
        return {"kind": kind, "driver": "stream", "native_options": False,
                "stream_options": False, "bound": False, "native": True}
    kinds = {
        ops.MapOp: "map", ops.BoundMapOp: "map", ops.VectorSearchOp: "map", ops.AgentMapOp: "map",
        ops.SearchWebOp: "map", ops.DeduplicateOp: "map",
        ops.FilterOp: "filter",
        ops.FlatMapOp: "flat_map", ops.MapBatchesOp: "map_batches", ops.EmbeddingMapOp: "map_batches",
        ops.StreamGroupBatchesOp: "map_batches", ops.PredictOp: "predict",
        ops.LimitOp: "limit", ops.SelectColumnsOp: "project", ops.DropColumnsOp: "drop",
        ops.RenameColumnsOp: "rename",
        ops.RandomSampleOp: "sample",
        ops.SortOp: "sort", ops.RepartitionOp: "repartition",
        ops.RandomShuffleOp: "shuffle", ops.RandomizeBlockOrderOp: "block_order",
        ops.AggregateOp: "aggregate",
    }
    kind = kinds.get(type(operation))
    if kind is None:
        kind = "unknown"
    native = getattr(operation, "native_options", None) if type(operation) in kinds else None
    if type(operation) is ops.PredictOp:
        native = operation.native_options or operation.fit.recipe.predictor.native_options
    stream = operation.stream_options if type(operation) in {ops.MapOp, ops.BoundMapOp, ops.VectorSearchOp, ops.AgentMapOp,
        ops.SearchWebOp, ops.DeduplicateOp} else None
    fact = {"kind": kind, "driver": "stream" if kind == "map_batches" or stream is not None else "pull",
            "native_options": native is not None, "stream_options": stream is not None,
            "bound": type(operation) is ops.BoundMapOp}
    if native is not None:
        from demiflow.data.native_options import resource_only_options
        try:
            fact['resource_declaration'] = resource_only_options(native,
                family='batch_transform' if kind in {'map_batches','predict'} else 'row_transform')
        except (ValueError, TypeError):
            # Retain the original unsupported-fact/error path for legacy
            # compute/ranges and unknown options. No declaration means no grant.
            pass
    return fact


def _catch_facts(catch):
    # Empty/None keep their exact prior JSON form ([] / null) so sealed dag_id never drifts.
    # Not collision-free: a function-local exception class carries "<locals>" in
    # __qualname__, so distinct classes from repeated definitions canonicalize alike.
    # This buys determinism, not a uniqueness guarantee (accepted edge case).
    if catch is None:
        return None
    return sorted(exc.__module__ + "." + exc.__qualname__ for exc in catch)


def _thaw_json(value):
    if isinstance(value, Mapping):
        return {key: _thaw_json(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_thaw_json(item) for item in value]
    return value


def _native_operation_facts(operation, *, describe_value):
    """Lazy v3 native declaration projection; never instantiates the factory."""
    from demiflow.planning.dataflow_registry import operator_registry
    definition = operator_registry().get(operation.kind)
    if definition is None:
        raise RuntimeContractError("Unknown native operation kind: " + operation.kind)
    return {"kind": operation.kind, "driver": "stream", "native_options": False,
            "stream_options": False, "bound": False, "native": True,
            "arguments": {"configuration": _thaw_json(operation.configuration),
                          "bindings": _thaw_json(operation.bindings)},
            "code_identity": {"factory": describe_value(operation.factory)}}


def _operation_facts(operation, *, describe_value):
    """Read complete supported operation parameters independently of a report."""
    from demiflow.data.dataflow_operation import NativeOperation
    if isinstance(operation, NativeOperation):
        return _native_operation_facts(operation, describe_value=describe_value)
    fact = _operation_capability(operation)
    kind, arguments = fact["kind"], {}
    # operation_capability is the single admission authority: a kind it refuses
    # cannot be described here, and a kind it grants must be described here.
    if kind == "unknown":
        raise RuntimeContractError("Unknown actual operation contract: " + type(operation).__name__)
    if fact['native_options'] and 'resource_declaration' not in fact:
        raise RuntimeContractError("Backend option facts require a supported native contract")
    if kind == "map":
        arguments.update(inputs=None, output=None, outputs=None)
        if fact["bound"]:
            arguments.update(inputs=dict(operation.inputs), output=operation.output,
                             outputs=dict(operation.outputs) if operation.outputs is not None else None)
        if operation.stream_options is not None:
            for field in fields(ops.MapStreamOptions):
                value = getattr(operation.stream_options, field.name)
                if value is not None or field.name not in ('row_result', 'hard_timeout'):
                    arguments[field.name] = value
            arguments["catch"] = _catch_facts(arguments["catch"])
            arguments["queue_depth"] = arguments["queue_depth"] or arguments["concurrency"]
    elif kind == "limit":
        arguments["limit"] = operation.limit
    elif kind in {"project", "drop"}:
        arguments["cols"] = list(operation.columns)
    elif kind == "rename":
        arguments["names"] = operation.names
    elif kind == "predict":
        arguments.update(steps=list(operation.steps), inputs=_thaw_json(operation.inputs),
                         parameters=_thaw_json(operation.parameters), model_format=operation.fit.recipe.model_format,
                         batch_size=operation.fit.recipe.predictor.batch_size,
                         concurrency=operation.concurrency, node_concurrency=operation.node_concurrency,
                         concurrency_group=operation.concurrency_group,
                         batch_semantics=operation.batch_semantics, flush_interval=operation.flush_interval,
                         queue_depth=operation.queue_depth or operation.concurrency, catch=_catch_facts(operation.catch),
                         label=operation.label, hard_timeout=operation.hard_timeout, request_policy=operation.request_policy)
        if getattr(operation, 'cache', None) is not None:
            arguments['cache'] = describe_value(operation.cache)
    elif kind == "map_batches":
        arguments.update(batch_size=operation.batch_size, batch_format=operation.batch_format,
                         zero_copy_batch=operation.zero_copy_batch,
                         batch_semantics=operation.batch_semantics, flush_interval=operation.flush_interval,
                         queue_depth=operation.queue_depth or operation.concurrency, catch=_catch_facts(operation.catch),
                         label=operation.label, hard_timeout=operation.hard_timeout, request_policy=operation.request_policy,
                         concurrency=operation.concurrency, node_concurrency=operation.node_concurrency,
                         concurrency_group=operation.concurrency_group)
    elif kind == "sample":
        arguments.update(fraction=operation.fraction, seed=operation.seed)
    elif kind == "sort":
        descending = operation.descending
        if type(descending) not in (bool, tuple):
            raise RuntimeContractError("Sort directions must be a bool or tuple of bools")
        directions = ([descending] * len(operation.keys) if type(descending) is bool
                      else list(descending))
        if len(directions) != len(operation.keys) or any(type(v) is not bool for v in directions):
            raise RuntimeContractError("Sort directions must match the declared keys")
        arguments.update(key=list(operation.keys), descending=directions,
                         boundaries=list(operation.boundaries) if operation.boundaries is not None else None)
    elif kind == "repartition":
        arguments.update(num_blocks=operation.num_blocks,
                         target_num_rows_per_block=operation.target_num_rows_per_block,
                         shuffle=operation.shuffle,
                         keys=list(operation.keys) if operation.keys is not None else None,
                         sort=operation.sort)
    elif kind == "shuffle":
        arguments.update(seed=operation.seed, num_blocks=operation.num_blocks)
    elif kind == "block_order":
        arguments.update(seed=operation.seed)
    elif kind == "aggregate":
        from demiflow.data.aggregate import is_builtin_row_count

        aggregates = operation.aggregates
        row_count = len(aggregates) == 1 and is_builtin_row_count(aggregates[0])
        arguments.update(names=list(operation.names), row_count=row_count)
    domain = {}
    if type(operation) is ops.SearchWebOp:
        from demiflow.collect.operators import SearchWeb
        from demiflow.collect.search_contract import search_facts
        target=getattr(operation.callable.target,'__self__',operation.callable.target)
        if type(target) is not SearchWeb or operation.requests!=target.requests or operation.output!=target.output:
            raise RuntimeContractError('Search declaration differs from actual native actor')
        if operation.request_policy != target.request_policy_ref:
            raise RuntimeContractError('Search request policy differs from the sealed declaration')
        domain=search_facts(target)
    if type(operation) is ops.MapOp:
        from demiflow.operators.lookup import LanceLookup
        from demiflow.lance.flow_contract import lookup_facts
        from demiflow.operator_llm.native_actor import is_native_prompt_actor
        target = operation.callable.target
        target = target.__self__ if inspect.ismethod(target) else target
        if type(target) is LanceLookup:
            domain = {'native': lookup_facts(target), 'reserved_bytes': 8 * 1024**2 + 2 * target.max_bytes}
        elif is_native_prompt_actor(target):
            from demiflow.operator_llm.flow_contract import prompt_facts
            native = prompt_facts(target)
            options = native['options'] or {}
            token_bytes = 0
            if native['token_budget'] and native['token_budget']['unit'] == 'tokens':
                token_bytes = 64 * target._runtime.token_budget.counter.encoding_bytes + 64 * 1024**2
            controls = getattr(operation, 'stream_options', None) or operation
            domain = {'native': native, 'reserved_bytes': controls.concurrency * 8 *
                      (options.get('max_request_bytes', 0) + options.get('max_response_bytes', 0)) + token_bytes}
            if native['prompt']['response_format']=='image':
                from demiflow.operator_llm.media import reserved_media_bytes
                domain['reserved_bytes']=reserved_media_bytes(options,controls.concurrency)
        else:
            from demiflow.objects import ReadLocalObject
            from demiflow.operator_llm.packing import PackPromptInputs, packing_facts
            from demiflow.collect.documents import DecodeDocument
            from demiflow.collect.image_resize import EncodeImage
            from demiflow.collect.wiki_syntax import ParseWikitext
            from demiflow.collect.flow_contract import collect_facts
            if type(target) in {ReadLocalObject, DecodeDocument, EncodeImage, ParseWikitext}:
                domain = collect_facts(target)
            elif type(target) is PackPromptInputs:
                domain = packing_facts(target)
    from demiflow.collect.fetch_flow import callable_fetch_facts
    fetch = callable_fetch_facts(getattr(operation, 'callable', None))
    if fetch is not None:
        domain = fetch
    specialization = _specialization_domain(operation, describe_value=describe_value)
    if specialization is not None:
        domain = {"native": specialization}
    # An absent optional request policy adds no semantic declaration. Keep
    # the original identity bytes for existing ordinary operators; a named
    # policy remains part of the sealed identity and is resolved explicitly.
    if kind == 'map' and arguments.get('request_policy', False) is None:
        arguments.pop('request_policy')
    return {**fact, "arguments": arguments, **domain}











def _specialization_domain(operation, *, describe_value):
    """Bounded native facts for the in-module stream specializations.

    Without these, recovery_identity and chain fall back to describe(), whose
    32-level budget cannot carry a specialization's nested declarations.
    """
    if type(operation) is ops.VectorSearchOp:
        from demiflow.lance.flow_contract import vector_search_facts
        return vector_search_facts(operation)
    if type(operation) is ops.StreamGroupBatchesOp:
        from demiflow.operators.grouping import group_batches_facts
        return group_batches_facts(operation)
    if type(operation) is ops.DeduplicateOp:
        from demiflow.operators.admission import StreamAdmission
        from demiflow.execution.contracts.recovery_contract import identity
        target = operation.callable.target
        actor = getattr(target, '__self__', None)
        if type(actor) is not StreamAdmission or getattr(target, '__func__', None) is not StreamAdmission.__call__:
            raise RuntimeContractError('Deduplicate must bind the native admission actor')
        from demiflow.operators.admission import deduplicate_declaration_facts
        arguments = deduplicate_declaration_facts(actor)
        if (tuple(actor.unique_on) != tuple(operation.on) or actor.key != operation.key
                or actor.output != operation.output
                or getattr(actor, '_deduplicate_declaration', None) != identity(arguments)):
            raise RuntimeContractError('Deduplicate actor differs from its declared plan')
        return {'contract': 'demiflow.deduplicate', 'arguments': arguments}
    if type(operation) is ops.EmbeddingMapOp:
        from demiflow.embeddings.flow_contract import embedding_facts
        return embedding_facts(operation)
    return None


def _value_identity(value):
    """Return the original cold nested native identity, or no specialization."""
    from demiflow.operator_llm.native_actor import is_native_prompt_actor
    if is_native_prompt_actor(value):
        from demiflow.operator_llm.flow_contract import agent_facts, prompt_facts
        return {'native_prompt': prompt_facts(value) if value.environment is None
                else agent_facts(value, value.environment)}
    return None


def external_content_declarations(declaration):
    """Only a sealed native reader declaration may name an external store."""
    from demiflow.objects import ReadLocalObject, local_content_declaration
    if type(declaration) is not ops.CallableSpec:
        return ()
    target = declaration.target
    if inspect.ismethod(target) and target.__func__ is ReadLocalObject.__call__:
        target = target.__self__
    if type(target) is ReadLocalObject:
        if (declaration.constructor_args or declaration.constructor_kwargs
                or declaration.call_args or declaration.call_kwargs):
            raise RuntimeContractError('External reader declaration cannot wrap extra arguments')
        return () if target.store is None else (local_content_declaration(target.store, target.arguments),)
    if target is ReadLocalObject:
        if declaration.constructor_args or declaration.call_args or declaration.call_kwargs:
            raise RuntimeContractError('External reader factory requires exact keyword arguments')
        from demiflow.collect.flow_contract import normalize_object
        arguments = dict(declaration.constructor_kwargs)
        store = arguments.pop('store', None)
        return () if store is None else (local_content_declaration(store, normalize_object(arguments)),)
    return ()


def prediction_consumer_supported(spec):
    """Match actual prediction invocation/binding support, never cardinality."""
    from demiflow.execution.contracts.dataflow import KernelSpec
    from demiflow.execution.contracts.dataflow_kinds import permits_execution_adapter
    if type(spec) is not KernelSpec or spec.kind != 'MapBatchesOp':
        return False
    # The existing prediction bridge binds model values to the batch callable;
    # invoke_batch then enforces the original model's input/output schemas.
    return permits_execution_adapter(spec.kind, spec.configuration.get('binding_adapter'), row_local=False)


def operator_identity_facts(value, *, projection, describe_value):
    """Stable original identity/capability projection, without runtime inputs."""
    if projection == 'capability':
        if describe_value is not None:
            raise TypeError('Capability projection does not accept identity recursion')
        return _operation_capability(value)
    if projection not in {'operation_identity', 'value_identity'}:
        raise ValueError('Unknown operator identity projection')
    from demiflow.execution.seal.program_identity import describe
    if describe_value is not describe:
        raise TypeError('Identity projection requires the original neutral identity recursion')
    return (_operation_facts(value, describe_value=describe_value)
            if projection == 'operation_identity' else _value_identity(value))


def operator_declaration_facts(operation, *, bounds, concurrency):
    """Stable passive domain facts used by the compiler's one KernelSpec.

    Byte fields are declared native capacities, excluding worker P/C/E and
    code/state load. None is unknown, never a zero proof. instance_share_bytes
    is a subset of resident_bytes; occurrence request/record buffers cannot be
    shared. configuration and model_definition contain no live service owner.
    """
    from demiflow.execution.contracts.dataflow import Bounds
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.compiler_support.operator_policy import operator_lifecycle_facts
    from .declaration_facts import (declaration_facts, collect_fixed_residency,
        operator_instance_resident_bytes, declared_output_growth, fixed_batch_cache_predicates)
    if (type(bounds) is not Bounds or type(concurrency) is not int
            or not 0 < concurrency < 2**63):
        raise DataflowError('INVALID_CONTRACT', 'Operator facts need original bounds and concurrency')
    facts = declaration_facts(operation, bounds=bounds, concurrency=concurrency)
    declaration = facts['declaration']
    callable_spec = getattr(operation, 'callable', None)
    target = callable_spec.target if type(callable_spec) is ops.CallableSpec else None
    from .dataflow_model_factory import CacheFactory, PromptFactory, RoutedPromptFactory, EmbeddingFactory
    deferred = declaration is not None and declaration.target in (CacheFactory, PromptFactory, RoutedPromptFactory, EmbeddingFactory)
    if fixed_batch_cache_predicates(callable_spec) is not None:
        # This sealed carrier always constructs the exact platform wrapper.
        # Its hooks delegate to the original predictor after construction;
        # the wrapper's lifecycle itself is statically known. State remains
        # runtime-validated by that wrapper before capture or restoration.
        from demiflow.data.result_cache import CachedFixedBatch
        target, deferred = CachedFixedBatch, False
    lifecycle = operator_lifecycle_facts(target, after_construct=deferred)
    native = collect_fixed_residency(operation, concurrency=concurrency)
    share = operator_instance_resident_bytes(operation)
    # A zero from the historical optional native projection says "no known
    # allocation", not that an arbitrary Python callback has zero residency.
    known = native > 0
    total = native + facts['additional_instance_bytes'] if known else None
    share = share if known else None
    per_call = (native - share + concurrency - 1) // concurrency if known else None
    from .model_declaration_facts import model_definition
    model = model_definition(operation, declaration=declaration)
    variant = facts['variant']
    from .process_lifecycle import declaration_requirements
    children = declaration_requirements(declaration, bounds=bounds)
    children = None if children is None else [dict(item) for item in children]
    configuration = dict(variant.configuration) if variant is not None else {}
    configuration['process_lifecycle'] = children
    if model is not None:
        model['configuration']['process_lifecycle'] = children
    return {**facts, 'schema': 'demiflow.operator_declaration_facts.v1',
        'domain': facts['model'] or (variant.name if variant is not None else None),
        'configuration': configuration, 'process_lifecycle': children,
        'resident_bytes': total, 'instance_share_bytes': share,
        'call_workspace_bytes': per_call,
        'output_growth_bytes': declared_output_growth(operation, row_bytes=bounds.max_row_bytes),
        'model_definition': model, 'lifecycle': lifecycle}
