"""Which native declaration is this? Answered next to the classes that define it.

The plan compiler needs to know a few facts about native declarations: which
factory a validated declaration names, how a datasource is read, whether
a Lance source reads keys only, whether a sink publishes natively. Each answer
is an identity check against one concrete class. Those checks live here, on the
execution side, so the compiler asks a question and never names the class.

Rules for this module:

* Every check is the same check the compiler made before: ``is`` stays ``is``,
  ``type(x) is`` stays ``type(x) is``, ``isinstance`` stays ``isinstance``. A
  class path string is not class identity and is never used here.
* Every class import is local to the function that needs it and happens only on
  the path that needed it before, so a plain CPU plan still initialises no
  native service module.
* Functions only. Nothing is added to the factory classes: their identity
  covers the code of each method, so a new method would change the identity of
  every plan that uses them.
* ``native_model_declaration`` remains the authority that validates a native
  declaration. This module only reads its result.
"""
from __future__ import annotations

from dataclasses import dataclass, replace
from types import MappingProxyType
from typing import Any, Mapping

from demiflow.data.plan import CallableSpec
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.dataflow_kinds import binding_adapter_for, kind_records

# The model factories the compiler lowers through a model path.
ROUTED_PROMPT = 'routed_prompt'
PROMPT = 'prompt'
CACHE = 'cache'

# The lowering function of a recognised model declaration, as a symbol the plan
# compiler resolves on use:
#     lower(operation, declaration, *, program_ref, bounds) -> KernelSpec
# A cache declaration has none: its operation is lowered generically and only its
# state is tightened.
DECLARATION_LOWERINGS: Mapping[str, str] = MappingProxyType({
    ROUTED_PROMPT: 'demiflow.planning.dataflow_models:compile_routed_prompt',
    PROMPT: 'demiflow.planning.dataflow_models:lower_prompt_declaration',
})


@dataclass(frozen=True)
class NativeVariant:
    """A recognised service declaration and the configuration keys it adds, in order."""
    name: str
    configuration: Mapping[str, Any]
    state: str | None = None


def model_variant(declaration) -> str | None:
    """Which model factory a validated native declaration names, if any."""
    if declaration is None:
        return None
    from demiflow.execution.operator_bindings.dataflow_model_factory import CacheFactory, PromptFactory, RoutedPromptFactory
    if declaration.target is RoutedPromptFactory:
        return ROUTED_PROMPT
    if declaration.target is PromptFactory:
        return PROMPT
    if declaration.target is CacheFactory:
        return CACHE
    return None


def declaration_lowering(variant) -> str | None:
    """The registered lowering symbol of a model variant, or ``None`` for generic lowering."""
    return DECLARATION_LOWERINGS.get(variant)


def cache_runtime_state(callable_spec):
    """What the cache wrapper says about nested callback state; ``None`` means recoverable."""
    owner = getattr(callable_spec.target, '__self__', callable_spec.target)
    return owner.validate_runtime_state()


def _ordinary_fetch_declaration(operation):
    from sys import modules
    fetch = modules.get('demiflow.collect.fetch_declaration')
    callable_spec = getattr(operation, 'callable', None)
    if fetch is not None and getattr(callable_spec, 'target', None) is fetch.FetchFactory:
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


def native_variant(operation, declaration, *, bounds=None) -> NativeVariant | None:
    """Recognise a service declaration and compute the configuration it adds."""
    fetch = _ordinary_fetch_declaration(operation)
    if fetch is not None:
        configuration = {'resource_budget': fetch.budget_projection(bounds), 'material_output': True}
        if fetch.request_policy_ref is not None:
            configuration['request_policy_ref'] = fetch.request_policy_ref
        return NativeVariant('resource_material_output', configuration)
    # This exact domain reader is an ordinary callback. The planner receives
    # generic read/recovery facts, never a domain operation or dispatch branch.
    from demiflow.data.plan import actor_owner
    actor = actor_owner(getattr(getattr(operation, 'callable', None), 'target', None))
    from sys import modules
    receipts = modules.get('demiflow.collect.document_receipts')
    if receipts is not None and type(actor) is receipts.ReadDocumentReceipt:
        return NativeVariant('verified_read', {'material_output': True}, 'adapter')
    reading = modules.get('demiflow.collect.reading')
    if reading is not None and type(actor) is reading.ReadDocuments:
        from demiflow.execution.operator_bindings.predicate_state import predicate_policy
        controls = getattr(operation, 'stream_options', None)
        concurrency = getattr(controls, 'concurrency', 1)
        if actor.reuse_workers > concurrency * actor.document_concurrency:
            raise DataflowError('INVALID_CONTRACT',
                               'reuse_workers exceeds the admitted map document concurrency')
        unproven = (predicate_policy(actor.when)[1] == 'nonrecoverable'
                    or predicate_policy(actor.context.build_inputs)[1] != 'none')
        return NativeVariant('verified_read', {}, 'nonrecoverable' if unproven else 'adapter')
    if declaration is None:
        return None
    name, configuration, state = None, {}, None
    from demiflow.execution.operator_bindings.dataflow_search import NativeSearchCall
    if declaration.target is NativeSearchCall:
        from demiflow.execution.operator_bindings.dataflow_search import budget_projection
        from demiflow.execution.operator_bindings.search_state import semantic_state
        name = 'resource_effect'
        state = semantic_state(declaration.constructor_args[0])
        configuration['resource_budget'] = budget_projection(declaration.constructor_args[0], bounds)
        if declaration.constructor_args[0].request_policy_ref is not None:
            configuration['request_policy_ref'] = declaration.constructor_args[0].request_policy_ref
    from demiflow.operators.lookup import LanceLookup
    if declaration.target is LanceLookup:
        from demiflow.execution.operator_bindings.predicate_state import predicate_policy
        _, mode, _ = predicate_policy(declaration.constructor_kwargs.get('when'))
        name, state = 'lookup', 'nonrecoverable' if mode == 'nonrecoverable' else 'adapter'
    return NativeVariant(name, configuration, state) if name is not None else None


def datasource_kind(datasource) -> str:
    """Ordinary datasource declarations use the common task reader."""
    return 'datasource'


def is_key_only(source) -> bool:
    """Whether a Lance source was narrowed to its key columns."""
    from demiflow.execution.sources.lance_key_source import LanceKeySource
    return isinstance(source, LanceKeySource)


def narrow_to_keys(source, columns):
    """The key-only reading of a Lance source, for the excluded side of exclude_keys."""
    from demiflow.execution.sources.lance_key_source import LanceKeySource
    return LanceKeySource(replace(source.query, columns=tuple(columns)), request_policy=source.request_policy)


def key_exclusion_input(source, columns):
    """Describe the existing key-position capability without opening the source.

    Return its narrowed declaration and payload projection, or None when the
    ordinary anti join must retain the original full left input.
    """
    from demiflow.data.sources import LanceSource
    from demiflow.lance.model import LanceScanSpec
    if (type(source) is not LanceSource or type(source.query) is not LanceScanSpec
            or source.query.projection or source.native_options is not None):
        return None
    return narrow_to_keys(source, columns), tuple(source.query.columns)


def publishes_natively(sink) -> bool:
    """A datasink publishes through the common native output path."""
    return True




# A typed row encodes each JSON value as {"t": kind, "v": value}: at most nine times
# the value's canonical JSON bytes with its separator (one digit and a comma become
# '{"t":"int","v":1}' and a comma). Ten bounds that, plus the field it is stored in.
TYPED_ROW_EXPANSION = 10
OUTPUT_FIELD_BYTES = 4096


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
    from demiflow.collect.operators import SearchWeb
    if type(actor) is SearchWeb:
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


def graph_write_configuration(operation):
    """Read a sealed write capability without opening any target."""
    from demiflow.data.datasink import Datasink, FileWriteTarget
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.contracts.recovery_contract import document
    from demiflow.execution.outputs.sinks import check_write_declaration, describe_target
    from demiflow.errors import InvalidLanceRequest
    from demiflow.lance.model import LanceWriteSpec

    target = operation.target
    check_write_declaration(target, mode=operation.mode, on=operation.on,
                            when_not_matched=operation.when_not_matched)
    capabilities = describe_target(target, mode=operation.mode)
    scope = capabilities['commit_scope']
    from dataclasses import fields
    from demiflow.data.native_options import validate_stream_native_options
    from demiflow.planning.dataflow_compile import _plain
    validate_stream_native_options(operation.native_options)
    native = (None if operation.native_options is None else {
        field.name: _plain(getattr(operation.native_options, field.name))
        for field in fields(operation.native_options)})
    options = {'mode': operation.mode, 'commit_scope': scope, 'on': list(operation.on),
               'when_not_matched': operation.when_not_matched, 'native_options': native,
               'request_policy': operation.request_policy}
    if operation.when is not None and not capabilities['selection']:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Write target cannot select input rows')
    if operation.output_ref is not None and not capabilities['output_ref']:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Write target cannot provide a confirmed output reference')
    if operation.request_policy is not None and not capabilities['controlled_attempts']:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Write target cannot control its actual request attempts')
    if type(target) is FileWriteTarget:
        declaration, kind = target.declaration(), 'file'
    elif type(target) is LanceWriteSpec:
        from demiflow.execution.seal.program_identity import describe
        # Target-specific version/schema facts stay with the target. The
        # universal options are the same fixed values the target resolver uses.
        target = replace(target, mode=operation.mode, on=tuple(operation.on),
                         when_not_matched=operation.when_not_matched if operation.mode == 'merge' else None)
        if scope == 'batch':
            if (target.mode not in {'create', 'append', 'overwrite'} or target.schema is None
                    or target.storage_options or not target.uri.startswith('/')
                    or target.mode != 'create' and target.expected_version is None):
                raise DataflowError('UNSUPPORTED_CAPABILITY',
                    'Batch Lance write requires a local explicit schema and a fixed existing version or create')
            declaration, kind = describe(target), 'lance_batch'
        elif (target.mode == 'merge' and target.schema is not None
              and target.expected_version is not None and target.when_not_matched in {'error', 'ignore'}):
            from demiflow.lance.schema_merge import validate_schema_merge_declaration
            try:
                validate_schema_merge_declaration(target)
            except InvalidLanceRequest as exc:
                raise DataflowError('UNSUPPORTED_CAPABILITY', str(exc)) from exc
            declaration, kind = describe(target), 'lance_schema_merge'
        else:
            declaration, kind = describe(target), 'lance_whole'
    elif capabilities.get('reference_kind') == 'material':
        declaration, kind = target.recovery_identity(), 'material_batch'
    elif isinstance(target, Datasink):
        declaration, kind = target.recovery_identity(), 'datasink'
    else:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Graph write requires a supported passive target declaration')
    document(declaration)
    facts = {key: capabilities[key] for key in ('fixed_input_batch_rows', 'reference_kind') if key in capabilities}
    return {'target_kind': kind, 'target': declaration, **options, **facts,
            'write_selection': operation.when is not None, 'output_ref': operation.output_ref}


def bind_graph_write_schemas(graph, *, bounds):
    """Seal each write's known input schema, before its output_ref projection.

    Reuse the passive graph interpreter and original bounded schema codec.
    Unknown inputs stay absent; neither sources nor business callables run.
    Recovery consumes this original configuration, not a newly inferred schema.
    """
    from dataclasses import replace
    from demiflow.execution.compiler_support.dataflow_schema import node_schemas
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.contracts.record_schema import KEY, encode

    writes = {node.occurrence_id for node in graph.nodes if node.kernel.kind == 'WriteOp'}
    if not writes:
        return graph
    schemas = node_schemas(graph, bounds=bounds)
    inputs = {key: [] for key in writes}
    for edge in graph.edges:
        if edge.consumer in writes:
            inputs[edge.consumer].append(edge.producer)
    nodes, metadata_bytes = [], 0
    for node in graph.nodes:
        if node.occurrence_id in writes:
            parents = inputs[node.occurrence_id]
            if len(parents) != 1:
                raise DataflowError('INVALID_CONTRACT', 'Write schema requires its one original input')
            schema = schemas[parents[0]]
            if schema is not None:
                value = encode(schema, bounds=bounds)
                metadata_bytes += len(value)
                if metadata_bytes > bounds.max_control_bytes:
                    raise DataflowError('BUDGET_EXCEEDED', 'Write schema metadata exceeds control budget')
                node = replace(node, kernel=replace(node.kernel,
                    configuration={**thaw_json(node.kernel.configuration), KEY: value}))
        nodes.append(node)
    return replace(graph, nodes=tuple(nodes))


def native_operator_declaration(operation):
    from demiflow.execution.operator_bindings.dataflow_model_factory import native_model_declaration
    return native_model_declaration(operation)


def describe_operator(operation, *, bounds=None, projection='execution', describe_value=None):
    """Describe a cold operator through one closed, passive entry.

    execution returns the original factory/capability facts using supplied
    bounds. capability returns only its category, including unknown. The two
    identity projections preserve the original operation or nested value
    identity without constructing factories or calculating runtime budgets.
    describe_value is only the original neutral seal recursion, never a user
    callback. No projection starts an actor, opens a source or acquires a grant.
    """
    if projection not in {'execution', 'capability', 'operation_identity', 'value_identity'}:
        raise ValueError('Unknown operator description projection')
    if projection != 'execution':
        if bounds is not None:
            raise TypeError('Identity/capability projection does not accept runtime bounds')
        from demiflow.execution.operator_bindings import passive_facts
        if projection == 'capability':
            if describe_value is not None:
                raise TypeError('Capability projection does not accept identity recursion')
            return passive_facts._operation_capability(operation)
        from demiflow.execution.seal.program_identity import describe
        if describe_value is not describe:
            raise TypeError('Identity projection requires the original neutral identity recursion')
        if projection == 'operation_identity':
            return passive_facts._operation_facts(operation, describe_value=describe_value)
        return passive_facts._value_identity(operation)
    if bounds is None:
        raise TypeError('Execution projection requires bounds')
    if describe_value is not None:
        raise TypeError('Execution projection does not accept identity recursion')
    from .operator_policy import classify_operator_state, function_residency_kind

    declaration = native_operator_declaration(operation)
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
    concurrency = getattr(getattr(operation, 'stream_options', None) or operation, 'concurrency', 1)
    resource_bytes = request_resource_bytes(count=resource_count, concurrency=concurrency,
                                            row_bytes=bounds.max_row_bytes)
    return dict(declaration=declaration, model=model, variant=variant, state=state, ownership=ownership,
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


def _effect(spec, operation, ordinary_fetch, verified_read=False):
    if verified_read:
        return 'replayable_external'
    if spec.configuration.get('resource_budget') is not None:
        return 'replayable_external'
    if spec.effect != 'journaled':
        return spec.effect
    original_kind = type(operation).__name__
    if spec.kind == 'WriteOp' or original_kind in {
            'DeduplicateOp'}:
        return 'committing'
    if spec.kind in {'prompt', 'embedding'} or original_kind in {
            'SearchWebOp', 'VectorSearchOp'}:
        return 'replayable_external'
    return 'unknown_replay_forbidden'


def _distribution(spec):
    from demiflow.execution.contracts.distribution import HASH_FUNCTION

    config = spec.configuration
    output = {}
    for port in spec.inputs:
        kind, keys = 'unknown', ()
        if spec.kind in {'join', 'exclude_keys', 'reduce', 'groups'}:
            keys = (config.get('right_on') if spec.kind == 'join' and port.name == 'right' else None
                    ) or config.get('on') or config.get('keys') or ()
            kind = 'hash' if keys else 'unknown'
        elif port.ordering == 'global':
            kind = 'single'
        output[port.name] = dict(kind=kind, keys=list(keys),
            key_encoding_version='relational-key-v1' if keys else None,
            partition_function=HASH_FUNCTION if keys else None)
    return output


def _field_lineage(spec):
    config = spec.configuration
    if spec.kind == 'SelectColumnsOp':
        return {column: column for column in config['columns']}
    if spec.kind == 'RenameColumnsOp':
        names = config['names']
        if isinstance(names, Mapping) and len(set(names.values())) == len(names):
            return {new: old for old, new in names.items()}
    return None


def _cardinality(spec, ordinary_fetch):
    if spec.kind == 'MapOp' and spec.configuration.get('streaming_map'):
        return 'at_most_one'
    if ordinary_fetch or spec.kind in {'MapOp', 'SelectColumnsOp', 'DropColumnsOp', 'RenameColumnsOp',
                                      'WriteOp', 'union'}:
        return 'one'
    if spec.kind in {'FilterOp', 'RandomSampleOp', 'LimitOp', 'exclude_keys'}:
        return 'at_most_one'
    if spec.kind == 'FlatMapOp':
        return 'bounded_many'
    return 'unknown'


def operator_execution_fields(spec, *, operation=None, facts=None):
    """Project the actually selected kernel and its original passive proofs."""
    facts = facts or {}
    kind = spec.kind
    variant = facts.get('variant')
    fetch = variant is not None and variant.name == 'resource_material_output'
    native_material = (kind == 'MapOp' and variant is not None
                       and variant.configuration.get('material_output') is True)
    external_stores = facts.get('external_content_stores', ())
    if external_stores and kind != 'MapOp':
        raise DataflowError('UNSUPPORTED_CAPABILITY',
                           'External reader requires the registered MapOp material adapter')
    from demiflow.execution.contracts.dataflow_kinds import PROMPT_WORK_ADAPTER

    resident_prompt = (kind == 'prompt' and spec.state == 'none' and facts.get('prompt_residency')
                       and not spec.configuration.get('catch'))
    effect = _effect(spec, operation, fetch, bool(external_stores)
                     or variant is not None and variant.name == 'verified_read')
    if facts.get('explicit_request_resources'):
        effect = 'unknown_replay_forbidden'
    resident_embedding = (kind == 'embedding' and spec.state == 'none'
                          and facts.get('embedding_residency') is True
                          and effect in ('pure', 'replayable_external')
                          and not spec.configuration.get('catch'))
    if resident_embedding:
        from demiflow.execution.contracts.dataflow_kinds import EMBEDDING_WORK_ADAPTER
        adapter_variant = EMBEDDING_WORK_ADAPTER
    else:
        adapter_variant = (PROMPT_WORK_ADAPTER if resident_prompt else
                           'material_output' if native_material or external_stores else '')
    adapter = binding_adapter_for(kind, adapter_variant)
    if adapter is None:
        raise DataflowError('INVALID_CONTRACT', 'No trusted adapter for kernel ' + kind)
    roles = kind_records()[kind].roles
    fixed = ('batch_instance' in roles or 'batch_membership' in roles
             or kind == 'WriteOp' and spec.configuration.get('commit_scope') == 'batch')
    field_only = kind in {'SelectColumnsOp', 'DropColumnsOp', 'RenameColumnsOp'}
    state_owner = 'none'
    if spec.state != 'none':
        state_owner = 'partition' if facts.get('ownership') == 'partitionable' else 'semantic_owner'
    elif kind == 'reduce':
        state_owner = 'key'
    snapshot = ('none' if state_owner == 'none' else
                'unsupported' if spec.state == 'nonrecoverable' else 'quiescent')
    contract = dict(row_local=(fetch or field_only or resident_prompt) and state_owner == 'none' and not fixed,
        batch_membership='fixed' if fixed else 'row',
        state_ownership=state_owner,
        instance_scope=('instance' if resident_prompt or resident_embedding else
                        'shared_owner' if state_owner == 'semantic_owner' else 'work'),
        input_distribution=_distribution(spec), field_lineage=_field_lineage(spec),
        output_cardinality='one' if resident_prompt or resident_embedding else _cardinality(spec, fetch), snapshot_mode=snapshot,
        replay_equivalence='exact' if field_only else 'unproven')
    if 'native_input_view' in roles:
        contract['native_input'] = 'preserve_backing'
    from demiflow.execution.operator_bindings.checkpoint import pending_image_declaration, business_wait_declaration
    pending = pending_image_declaration(facts.get('declaration'), spec)
    if pending is not None:
        contract['pending_image'] = pending
    business_wait = business_wait_declaration(facts.get('declaration'), spec)
    if business_wait is not None:
        contract['business_wait'] = business_wait
    ordered = kind in {'SortOp', 'WriteOp'} or kind == 'union' and spec.configuration.get('ordered', False)
    fields = dict(execution_contract=contract, ordered_output=ordered, binding_adapter=adapter)
    if external_stores:
        from demiflow.execution.contracts.dataflow import thaw_json
        fields.update(external_content_stores=thaw_json(external_stores), material_output=True)
    resources = facts.get('explicit_request_resources')
    if resources is not None:
        from demiflow.execution.contracts.request_shares import request_policy_ref_set
        prior = spec.configuration.get('request_policy_refs', ())
        single = spec.configuration.get('request_policy_ref')
        refs = request_policy_ref_set(tuple(sorted(set(resources['policy_refs']) | set(prior)
                                                  | ({single} if single is not None else set()))))
        fields['explicit_request_resources'] = resources
        fields['request_policy_refs'] = list(refs)
    if kind == 'prompt' and spec.configuration.get('response_format') == 'image':
        fields['material_output'] = True
    if facts.get('driver_workspace_bytes'):
        fields['driver_workspace_bytes'] = facts['driver_workspace_bytes']
    if facts.get('request_budgets') is not None:
        fields['request_budgets'] = facts['request_budgets']
    if facts.get('driver_model_configuration') is not None:
        fields.update(facts['driver_model_configuration'])
    record_bytes, record_options = facts.get('response_record_facts', (0, None))
    if record_options is not None:
        from demiflow.execution.contracts.dataflow_codec import _json_config
        fields['options'] = {**_json_config(spec.configuration.get('options', {})),
                             'response_records': record_options}
    shared_bytes = operator_instance_resident_bytes(operation)
    instance_bytes = shared_bytes + record_bytes + facts.get('request_resource_bytes', 0)
    if instance_bytes:
        fields['instance_resident_bytes'] = instance_bytes
        # Only the exact original actor-owned cache is common to shared views.
        # Record/request auxiliaries remain separately bound to each occurrence.
        fields['shared_instance_resident_bytes'] = shared_bytes
    fetch_declaration = _ordinary_fetch_declaration(operation)
    if fetch_declaration is not None and fetch_declaration.policy.local is not None:
        fields['local_read_roots'] = [fetch_declaration.policy.local.root]
    from demiflow.data.plan import actor_owner
    from sys import modules
    receipts = modules.get('demiflow.collect.document_receipts')
    actor = actor_owner(getattr(getattr(operation, 'callable', None), 'target', None))
    if receipts is not None and type(actor) is receipts.ReadDocumentReceipt and actor.run_ref is not None:
        fields['local_read_roots'] = [actor.run_ref.directory]

    return fields, effect


def native_input_workspace_bound(spec, layout_bound, *, bounds):
    """Bound conversion by the original sealed non-materializing adapter.

    Transport owns the input layout, shell and pin. The unary implementation
    returns the exact Record without reading its payload, so this fact grants
    no body allocation and removes no transport or output ownership. Other
    adapters (including column projection and arbitrary UDFs) still materialize
    their business inputs and provide no such proof.
    """
    from demiflow.execution.contracts.buffer_layout import FrozenRowLayoutBound
    from demiflow.execution.contracts.operator_execution import validate_execution_contract

    validate_execution_contract(spec)
    contract = spec.configuration.get('execution_contract', {})
    if contract.get('native_input') != 'preserve_backing':
        return None
    if (type(layout_bound) is not FrozenRowLayoutBound
            or any(type(value) is not int or not 0 <= value <= 2**63 - 1
                   for value in (layout_bound.encoded_bytes, layout_bound.metadata_bytes,
                                 layout_bound.backing_bytes))):
        raise DataflowError('INVALID_CONTRACT', 'Native input requires its original finite layout bound')
    return 0


def graph_write_declaration(operation):
    """Return the cold ordinary write predicate factory without instantiating it."""
    from demiflow.execution.operator_bindings.write_selection import write_declaration
    return write_declaration(operation)


def graph_write_state(operation):
    """Query the ordinary write predicate's passive semantic state policy."""
    from demiflow.execution.operator_bindings.write_selection import write_state
    return write_state(operation)


def write_publication_workspace(operation, *, input_bytes):
    """Return approved target-owned publication bytes without constructing a sink."""
    from demiflow.collect.document_library_target import DocumentLibraryTarget, document_publication_workspace
    if type(operation.target) is DocumentLibraryTarget:
        return document_publication_workspace(operation.target, input_bytes=input_bytes)
    return 0
