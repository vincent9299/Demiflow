"""Passive operator facts for the existing deployment preflight.

These queries neither grant work nor load programs. Hosts verify the sealed
plan and exact program pin before querying its passive declaration, and retain
all actual environment values within their original ephemeral deployment scope.
"""
from __future__ import annotations


def environment_preflight_allowed(kernel) -> bool:
    """Allow only the original platform model declarations to be loaded for env facts.

    The input is a KernelSpec from the verified sealed graph, never a user
    object. Unknown/general UDFs are ineligible before payload deserialization.
    This does not authorize execution or add a second capability declaration.
    """
    from demiflow.execution.contracts.dataflow import KernelSpec
    return type(kernel) is KernelSpec and kernel.kind in {'prompt', 'agent', 'embedding'}


def bundle_environment_names(bundle_root) -> tuple[str, ...]:
    """Read required names from the original bundle's passive operator configs.

    Reuses source-closure/YAML inspection; never imports the business entry,
    instantiates a factory or reads secret values. Storage connector names are
    independently provided by their existing source/target deployment owner.
    """
    from demiflow.operator_llm import load_referenced_prompt_packs
    packs = load_referenced_prompt_packs(bundle_root)
    return tuple(sorted({name for pack in packs.values() for name in pack.required_environment_names}))


def require_environment_names(missing) -> None:
    """Preserve the operator's public preflight error using only missing names.

    The host supplies its sorted absence facts; values remain with that host.
    No caller needs to interpret a model layout or know its exception class.
    """
    if missing:
        from demiflow.operator_llm.errors import PromptProviderUnavailableError
        raise PromptProviderUnavailableError(
            'Operator LLM requires environment variables: ' + ', '.join(missing))


def declaration_distributions(spec, *, depth=0) -> tuple[str, ...]:
    """Optional distributions required by an actual cold platform declaration.

    Uses exact factory identities from the compiled program declarations. It
    never constructs a factory, imports an optional package, or interprets a
    business class as a provider. Unknown UDF imports remain the original
    project dependency closure's responsibility. Wrapper traversal is bounded.
    """
    from types import FunctionType, MethodType
    from demiflow.data.plan import CallableSpec
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    if type(spec) is not CallableSpec or type(spec.target) is FunctionType:
        return ()
    if depth > 4:
        raise DataflowError('BUDGET_EXCEEDED', 'Operator dependency declaration exceeds wrapper depth')
    from .dataflow_model_factory import CacheFactory, PromptFactory, RoutedPromptFactory, EmbeddingFactory
    args = spec.constructor_args
    if spec.target is CacheFactory:
        if len(args) != 5:
            raise DataflowError('INVALID_CONTRACT', 'Invalid cache dependency declaration')
        return declaration_distributions(args[0], depth=depth + 1)
    if spec.target is RoutedPromptFactory:
        children = args[0] if len(args) == 5 else None
        if (type(children) is not dict or not 1 <= len(children) <= 32
                or any(type(child) is not CallableSpec or child.target is not PromptFactory
                       for child in children.values())):
            raise DataflowError('INVALID_CONTRACT', 'Invalid routed prompt dependency declaration')
        return tuple(sorted({name for child in children.values()
                             for name in declaration_distributions(child, depth=depth + 1)}))
    if spec.target is PromptFactory:
        from demiflow.operator_llm.declaration import PromptCallSpec
        if len(args) != 2 or type(args[0]) is not PromptCallSpec or type(args[1]) is not dict:
            raise DataflowError('INVALID_CONTRACT', 'Invalid prompt dependency declaration')
        operation, settings = args
        prompt = operation.config.prompt_definitions[operation.prompt_name]
        from demiflow.operator_llm.tokens import budget_declaration
        budget = budget_declaration(settings.get('token_budget'))
        # Same native optional dependencies as the owner's authoring facts;
        # only the consumed prompt and its actual constructor settings count.
        # A prompt answered by a fitted model sends no request and imports no HTTP library.
        from demiflow.operator_llm.model import MANAGED_MODEL_TRANSPORT
        http = set() if prompt.model.transport == MANAGED_MODEL_TRANSPORT else {'httpx', 'requests'}
        return tuple(sorted(http
            | ({'pillow'} if prompt.response_format == 'image' else set())
            | ({'tiktoken'} if budget and budget['unit'] == 'tokens' else set())))
    if spec.target is EmbeddingFactory:
        if len(args) != 2 or type(args[0]) is not dict:
            raise DataflowError('INVALID_CONTRACT', 'Invalid embedding dependency declaration')
        return ('httpx', 'pillow') if 'image' in args[0]['inputs'] else ('httpx',)
    # These ordinary native functions retain their exact original actor in
    # the compiled CallableSpec. Read its type only, never its live attributes.
    from demiflow.collect.image_resize import EncodeImage
    from demiflow.collect.wiki_syntax import ParseWikitext
    owner = spec.target.__self__ if type(spec.target) is MethodType else spec.target
    if owner is EncodeImage or type(owner) is EncodeImage:
        return ('pillow',)
    if owner is ParseWikitext or type(owner) is ParseWikitext:
        return ('mwparserfromhell',)
    return ()


def prepare_program_declarations(kernel) -> None:
    """Initialize fixed platform declarations for an authenticated KernelSpec.

    Recipe bytes never choose an import. The sealed engine kind selects this
    closed catalog before passive reconstruction; no user factory, constructor,
    service or resource admission runs here. Optional search dependencies are
    loaded only for that actual kernel, including during original replay.
    """
    from demiflow.execution.contracts.dataflow import KernelSpec
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    if type(kernel) is not KernelSpec:
        raise DataflowError('INVALID_CONTRACT', 'Program declarations require a sealed KernelSpec')
    if kernel.kind in {'MapOp', 'BoundMapOp', 'FlatMapOp', 'FilterOp', 'DeduplicateOp', 'MapBatchesOp'}:
        from demiflow.collect import fetch_declaration, reading, documents
        from demiflow import objects
        from demiflow.operators import admission, lookup
        from demiflow.operator_llm import parser, tokens
    if kernel.kind == 'embedding':
        from demiflow.embeddings import model
    if kernel.kind == 'SearchWebOp':
        from . import dataflow_search
        from demiflow.collect import operators, session, web, search_routes, search_sessions, proxy_policy
        from demiflow.collect.native_search import config
