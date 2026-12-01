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
