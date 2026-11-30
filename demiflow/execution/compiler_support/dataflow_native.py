"""Which native declaration is this? Answered next to the classes that define it.

The plan compiler needs to know a few facts about native declarations: which
factory a validated declaration names, whether a datasource is a queue, whether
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

# The model factories the compiler lowers through a model path.
ROUTED_PROMPT = 'routed_prompt'
PROMPT = 'prompt'
CACHE = 'cache'
# Service declarations that add configuration to an ordinary kernel.
ACQUISITION = 'acquisition'
PRODUCER = 'producer'
SEARCH = 'search'
STREAM_WRITE = 'stream_write'                     # passive RPC factory, no user predicate
STREAM_WRITE_PREDICATE = 'stream_write_predicate'  # the same factory carrying a user predicate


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
        from demiflow.data.plan import AsyncMapOp

        args = callable_spec.constructor_args
        if (type(operation) is not AsyncMapOp or len(args) != 1
                or type(args[0]) is not fetch.FetchDeclaration
                or callable_spec.constructor_kwargs or callable_spec.call_args or callable_spec.call_kwargs
                or operation.execution != 'inline' or operation.concurrency != args[0].concurrency):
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
    if declaration is None:
        return None
    name, configuration = None, {}
    from demiflow.execution.native_queue.dataflow_acquisition_call import AcquisitionCall
    from demiflow.execution.native_queue.dataflow_acquisition_call import ProducerCall
    if declaration.target is AcquisitionCall:
        name = ACQUISITION
        configuration['native_operation'] = declaration.constructor_args[0]
        if configuration['native_operation'] == 'acquire':
            actor = getattr(operation.callable.target, '__self__', operation.callable.target)
            from demiflow.execution.native_queue.dataflow_fetch import fetch_declaration_key
            configuration['native_key'] = fetch_declaration_key(actor)
    if declaration.target is ProducerCall:
        name = PRODUCER
        configuration['native_operation'] = 'producer'
    from demiflow.execution.operator_bindings.dataflow_search import NativeSearchCall
    if declaration.target is NativeSearchCall:
        name = SEARCH
        configuration['native_operation'] = 'search'
        configuration['native_key'] = declaration.constructor_args[0]
    from demiflow.execution.native_queue.dataflow_stream_lance import StreamLanceFactory
    if declaration.target is StreamLanceFactory:
        # With no predicate this is the verified passive RPC factory, not the
        # original driver writer object. A user predicate has unproven state.
        name = STREAM_WRITE if declaration.constructor_args[1] is None else STREAM_WRITE_PREDICATE
    return NativeVariant(name, configuration) if name is not None else None


def datasource_kind(datasource) -> str:
    """The source kind of a datasource: a queue, a queue history, or an ordinary datasource."""
    from demiflow.execution.native_queue.queue_source import QueueDatasource
    from demiflow.execution.sources.queue_history import QueueHistoryDatasource
    if type(datasource) is QueueDatasource:
        return 'queue'
    if type(datasource) is QueueHistoryDatasource:
        return 'queue_history'
    return 'datasource'


def is_key_only(source) -> bool:
    """Whether a Lance source was narrowed to its key columns."""
    from demiflow.execution.sources.lance_key_source import LanceKeySource
    return isinstance(source, LanceKeySource)


def narrow_to_keys(source, columns):
    """The key-only reading of a Lance source, for the excluded side of exclude_keys."""
    from demiflow.execution.sources.lance_key_source import LanceKeySource
    return LanceKeySource(replace(source.query, columns=tuple(columns)))


def publishes_natively(sink) -> bool:
    """Whether a datasink terminal publishes through the native path.

    Queue tasks were settled by their original authority already; that terminal
    only publishes the result manifest, without Arrow.
    """
    from demiflow.execution.native_queue.queue_sinks import QueueResultSink
    return not isinstance(sink, QueueResultSink)


def validate_terminal_write_declaration(request) -> None:
    """Check the output module's passive target declaration before opening input."""
    from demiflow.execution.outputs.sinks import terminal_write_target

    terminal_write_target(request)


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
        return TYPED_ROW_EXPANSION * fetch.policy.max_receipt_bytes + OUTPUT_FIELD_BYTES
    import types
    from demiflow.data.plan import CallableSpec
    declaration = getattr(operation, 'callable', None)
    if not isinstance(declaration, CallableSpec):
        return None
    target = declaration.target
    actor = target.__self__ if type(target) is types.MethodType else target
    from demiflow.execution.native_queue.raw_fetch import RawFetch, raw_fetch_facts
    if type(actor) is RawFetch:
        # The fetch actor appends one receipt to the row and checks it with
        # document(receipt, max_receipt_bytes) before returning it; object
        # bytes stay in the object store.
        policy = next(resource['policy'] for resource in raw_fetch_facts(actor)['resources']
                      if resource['kind'] == 'network')
        return TYPED_ROW_EXPANSION * policy['max_receipt_bytes'] + OUTPUT_FIELD_BYTES
    from demiflow.collect.operators import SearchWeb
    if type(actor) is SearchWeb:
        # The whole returned row is the response committed through the native
        # search sink, which checks it with document(row, response_bytes(...)).
        from demiflow.collect.search_contract import response_bytes
        return TYPED_ROW_EXPANSION * response_bytes(row_bytes) + OUTPUT_FIELD_BYTES
    from demiflow.operator_llm.runtime import PromptActor
    if type(actor) is PromptActor:
        # A plain text prompt bounds its one appended field by its response cap.
        bound = actor.appended_bytes_bound()
        return None if bound is None else TYPED_ROW_EXPANSION * bound + OUTPUT_FIELD_BYTES
    return None


def collect_fixed_residency(operation, *, concurrency):
    """Fixed native collect workspace, counted once per actual concurrent call.

    Only exact platform actors supply facts. Never probe attributes of an
    unknown callable or execute its constructor while compiling a plan.
    """
    fetch = _ordinary_fetch_declaration(operation)
    if fetch is not None:
        return concurrency * (9 * 65536 + 2 * fetch.policy.chunk_bytes)
    import types
    from demiflow.data.plan import CallableSpec
    declaration = getattr(operation, 'callable', None)
    if not isinstance(declaration, CallableSpec):
        return 0
    target = declaration.target
    actor = target.__self__ if type(target) is types.MethodType else target
    if actor is None or type(actor) in (types.FunctionType, types.BuiltinFunctionType):
        return 0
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
    from demiflow.data.datasink import FileWriteTarget
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.contracts.recovery_contract import document
    from demiflow.execution.outputs.sinks import describe_target
    from demiflow.errors import InvalidLanceRequest
    from demiflow.lance.model import LanceWriteSpec

    target = operation.target
    options = {'mode': operation.mode, 'commit_scope': operation.commit_scope,
               'request_policy': operation.request_policy}
    capabilities = describe_target(target, mode=operation.mode, commit_scope=operation.commit_scope)
    if operation.request_policy is not None and not capabilities['controlled_attempts']:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Write target cannot control its actual request attempts')
    if type(target) is FileWriteTarget:
        declaration, kind = target.declaration(), 'file'
    elif type(target) is LanceWriteSpec:
        from demiflow.execution.seal.program_identity import describe
        if operation.commit_scope == 'batch':
            if (target.mode not in {'create', 'append', 'overwrite'} or target.schema is None
                    or target.storage_options or not target.uri.startswith('/')
                    or target.mode != 'create' and target.expected_version is None):
                raise DataflowError('UNSUPPORTED_CAPABILITY',
                    'Batch Lance write requires a local explicit schema and a fixed existing version or create')
            declaration, kind = describe(target), 'lance_batch'
        else:
            from demiflow.lance.schema_merge import validate_schema_merge_declaration
            try:
                validate_schema_merge_declaration(target)
            except InvalidLanceRequest as exc:
                raise DataflowError('UNSUPPORTED_CAPABILITY', str(exc)) from exc
            declaration, kind = describe(target), 'lance_schema_merge'
    else:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Graph write requires a supported passive target declaration')
    document(declaration)
    return {'target_kind': kind, 'target': declaration, **options}
