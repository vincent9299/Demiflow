"""Passive operator declaration materials for engine and host presentation.

Only this owner interprets Prompt/cache/route layouts. It borrows declarations,
never constructs actors, loads files or starts requests; generic observers own
their display budgets, redaction and compiled graph presentation.
"""
from __future__ import annotations

from dataclasses import dataclass
from types import FunctionType
from typing import Any, Literal, TYPE_CHECKING

if TYPE_CHECKING:
    from demiflow.execution.contracts.dataflow import ProgramDeclaration
    from demiflow.operator_llm.model import PromptDefinition


@dataclass(frozen=True)
class PromptMaterial:
    """Borrowed selected definition and original bindings; never a runtime actor."""
    name: str
    definition: PromptDefinition
    # Preserve the actual declaration shape; do not normalize/copy bindings here.
    inputs: Any
    output: str | None
    outputs: Any
    max_requests: int | None
    predicate: FunctionType | None


@dataclass(frozen=True)
class ProgramPromptMaterials:
    """Finite display result for one compiled occurrence, including honest absence."""
    occurrence_id: str
    state: Literal['none', 'available', 'unavailable']
    prompts: tuple[PromptMaterial, ...] = ()
    reason: str | None = None

    @property
    def implementation_predicates(self) -> tuple[FunctionType, ...]:
        """Borrow the bounded selected predicates for generic source presentation."""
        return tuple(item.predicate for item in self.prompts if item.predicate is not None)


def program_prompt_materials(declaration: ProgramDeclaration, *, max_depth=4, max_prompts=32):
    """Read selected compiled prompts without loading files or invoking user code.

    Bounds apply before traversal/allocation: depth <= 4, emitted prompts <= 32,
    total visited wrappers <= 161, route/name <= 2048 characters, and at most 256
    definitions per pack. Large template/schema values are retained by reference;
    the host still owns text/JSON budgets and redaction. Oversize/unknown native
    layouts report unavailable materials without rejecting the compiled graph.
    """
    from demiflow.execution.contracts.dataflow import ProgramDeclaration
    from demiflow.data.plan import CallableSpec
    from demiflow.operator_llm.declaration import PromptCallSpec
    from demiflow.operator_llm.model import PromptPack, PromptDefinition
    from demiflow.execution.compiler_support.dataflow_native import model_variant, CACHE, ROUTED_PROMPT, PROMPT

    if type(declaration) is not ProgramDeclaration:
        raise TypeError('program_prompt_materials requires a compiled ProgramDeclaration')
    if type(max_depth) is not int or not 0 <= max_depth <= 4:
        raise ValueError('Prompt material max_depth must be in 0..4')
    if type(max_prompts) is not int or not 1 <= max_prompts <= 32:
        raise ValueError('Prompt material max_prompts must be in 1..32')

    prompts = []
    visits = 0

    def visit(spec, depth=0, prefix=''):
        nonlocal visits
        visits += 1
        if depth > max_depth or visits > max_prompts * (max_depth + 1) + 1:
            raise ValueError('The Prompt declaration exceeds the display traversal budget.')
        if type(spec) is not CallableSpec:
            return
        variant = model_variant(spec)
        if variant is None:
            return
        args = spec.constructor_args
        if type(args) is not tuple or not args:
            raise ValueError('The native Prompt declaration material is unavailable.')
        if variant == CACHE:
            visit(args[0], depth + 1, prefix)
        elif variant == ROUTED_PROMPT:
            children = args[0]
            if type(children) is not dict or len(children) > max_prompts:
                raise ValueError('The Prompt route exceeds the display budget or its declaration is unavailable.')
            for route, child in children.items():
                if type(route) is not str or len(prefix) + len(route) + 1 > 2048:
                    raise ValueError('The Prompt route name exceeds the display budget.')
                visit(child, depth + 1, prefix + route + '/')
        elif variant == PROMPT:
            operation = args[0]
            if type(operation) is not PromptCallSpec or type(operation.config) is not PromptPack:
                raise ValueError('The native Prompt declaration material is unavailable.')
            definitions = operation.config.prompts
            if type(definitions) is not tuple or len(definitions) > 256 or len(prompts) >= max_prompts:
                raise ValueError('The number of Prompt definitions exceeds the display budget.')
            name = operation.prompt_name
            if type(name) is not str or len(prefix) + len(name) > 2048:
                raise ValueError('The Prompt name exceeds the display budget.')
            # Avoid building the whole pack's prompt_definitions mapping. This
            # selects from the exact pack the compiler already validated.
            selected = None
            for definition in definitions:
                if type(definition) is not PromptDefinition:
                    raise ValueError('The compiled Prompt definition material is unavailable.')
                if definition.name == name:
                    selected = definition
            if selected is None:
                raise ValueError('The compiled Prompt definition material is unavailable.')
            settings = args[1] if len(args) > 1 and type(args[1]) is dict else {}
            predicate = settings.get('when')
            prompts.append(PromptMaterial(prefix + name, selected, operation.inputs, operation.output,
                operation.outputs, operation.max_requests, predicate if type(predicate) is FunctionType else None))

    try:
        visit(declaration.callable_spec)
    except ValueError as exc:
        return ProgramPromptMaterials(declaration.occurrence_id, 'unavailable', reason=str(exc))
    return ProgramPromptMaterials(declaration.occurrence_id, 'available' if prompts else 'none', tuple(prompts))


