"""Shared Engineering & SDK Context assembly (`runtime.context`)."""
from __future__ import annotations

from pathlib import Path
from typing import Any, Literal, Sequence

from demiflow.forge.api_reference import (
    MODULES,
    REFERENCE_BYTES,
    api_markdown,
    build_reference,
    discover_project_sdk_symbols,
    flow_api_summaries,
    module_symbol_index,
    render_reference,
    sdk_identity,
    select_apis,
)
from demiflow.forge.context import (
    assemble,
    authoritative_source_paths,
    build_context,
    flow_summary,
    render_context,
)
from demiflow.forge.project_rules import (
    GUIDE_DIGEST,
    GUIDE_RESOURCE,
    ROLE_DIRS,
    ROLE_TOPICS,
    RULES_ID,
    TOPICS,
    guidance,
)

REVIEW_GUIDE = Path(__file__).resolve().parents[2] / 'standards' / 'pipeline-review.md'


def collect_project_facts(
    root: str | Path,
    *,
    python: str | Path | None = None,
    allowed_roots: Sequence[Path] | None = None,
    denied_paths: Sequence[Path] = (),
) -> dict[str, Any]:
    return build_context(root, python=python, allowed_roots=allowed_roots, denied_paths=denied_paths)


def assemble_context(
    root: str | Path,
    *,
    role: Literal['developer', 'readonly'] = 'developer',
    goal: str = '',
    python: str | Path | None = None,
    include_overview: bool = True,
    allowed_roots: Sequence[Path] | None = None,
    denied_paths: Sequence[Path] = (),
    extra_notes: Sequence[str] = (),
) -> dict[str, Any]:
    facts = collect_project_facts(
        root, python=python, allowed_roots=allowed_roots, denied_paths=denied_paths
    )
    guide_text = REVIEW_GUIDE.read_text(encoding='utf-8') if role == 'readonly' and REVIEW_GUIDE.is_file() else ''
    overview = render_context(facts) if include_overview else ''
    parts = [p for p in (overview, guide_text, *extra_notes) if p]
    return {
        'text': '\n\n'.join(parts),
        'facts': facts,
        'rules_id': RULES_ID,
        'guide_digest': GUIDE_DIGEST,
        'sdk': {'identity': sdk_identity()},
    }
