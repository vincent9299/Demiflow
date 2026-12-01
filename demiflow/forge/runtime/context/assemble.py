"""Role-based engineering context assembly for developer and readonly review sessions (`runtime.context.assemble`)."""
from __future__ import annotations

from dataclasses import asdict, dataclass
from hashlib import sha256
from pathlib import Path
from typing import Any, Literal, Sequence

from demiflow.forge.io import read_file
from demiflow.forge.project_io import safe_path
from demiflow.forge.schema import ForgeError, integer, reject
from demiflow.forge.wire import digest, wire
from .facts import build_context, collect_project_facts, render_context
from .rules_meta import (
    GUIDE_DIGEST,
    GUIDE_RESOURCE,
    REVIEW_GUIDE_DIGEST,
    REVIEW_GUIDE_RESOURCE,
    RULES_ID,
    TOPICS,
    guidance,
    read_authoring_guide_text,
    read_review_guide_text,
    read_skill_text,
    rules_basis,
)
from .session_update import changes_cursor, grant_basis, grant_notice, skill_basis


@dataclass(frozen=True)
class ContextLimits:
    """Bounded context and session resource limits owned by Forge."""

    active: int = 2
    sessions: int = 256
    turns: int = 128
    event_bytes: int = 65536
    events_per_turn: int = 20000
    output_bytes: int = 16 * 1024**2
    session_bytes: int = 64 * 1024**2
    project_bytes: int = 256 * 1024**2
    global_bytes: int = 512 * 1024**2
    database_bytes: int = 768 * 1024**2
    control_reserve: int = 16 * 1024**2
    provider_bytes: int = 256 * 1024**2
    private_total_bytes: int = 512 * 1024**2
    turn_seconds: int = 0
    review_seconds: int = 1800
    input_seconds: int = 600
    rss_bytes: int = 2 * 1024**3
    processes: int = 32
    frame_bytes: int = 1024**2
    stderr_bytes: int = 256 * 1024
    context_bytes: int = 128 * 1024
    context_total: int = 512 * 1024

    @classmethod
    def parse(cls, value: dict[str, Any]) -> ContextLimits:
        defaults = asdict(cls())
        if type(value) is not dict or value.keys() - defaults.keys():
            reject('Unknown development resource limit', 'invalid_request')
        ceilings = {
            **defaults,
            'context_bytes': 512 * 1024,
            'rss_bytes': 8 * 1024**3,
            'turn_seconds': 86400,
            'review_seconds': 3600,
        }
        for key, number in value.items():
            integer(number, 0 if key == 'turn_seconds' else 1, ceilings[key])
        result = cls(**value)
        if result.context_bytes > result.context_total:
            reject('Initial development context exceeds total context budget', 'invalid_request')
        if result.database_bytes < 128 * 1024:
            reject('Development database budget must cover at least 32 SQLite pages', 'invalid_request')
        if not result.output_bytes <= result.session_bytes <= result.project_bytes <= result.global_bytes:
            reject('Development byte budgets are inconsistent', 'invalid_request')
        return result


Limits = ContextLimits


def authoritative_source_paths(project):
    """Resolve authoritative AGENTS.md and explicit project source paths for a coding session."""
    root = Path(project['root'])
    paths = []
    parents = reversed((root, *root.parents)) if project['kind'] == 'platform' else (root,)
    for parent in parents:
        candidate = parent / 'AGENTS.md'
        if candidate.is_file():
            paths.append(candidate)
    for relative in project['writes']:
        candidate = safe_path(root, relative, missing=True)
        if not candidate.is_dir():
            candidate = candidate.parent
        while candidate != root and root in candidate.parents:
            agents = candidate / 'AGENTS.md'
            if agents.is_file() and agents not in paths:
                paths.append(agents)
            candidate = candidate.parent
    paths.extend(safe_path(root, p) for p in project['sources'])
    return list(dict.fromkeys(paths))


def assemble(
    project,
    requirement,
    limits=None,
    *,
    execution_mode='trusted_local',
    input_access=False,
    coding=None,
    delivery_review=False,
    previous_review=None,
    include_overview=True,
    allowed_roots=None,
    denied_paths=(),
    rules_update=None,
    write_scope=None,
    session_update=None,
):
    """Assemble authoritative project guidance, Turn-1 overview (P1-1), Forge Skill, and SDK manifest.

    ``rules_update`` records the authoring-rule update a resumed agent receives with this turn's message
    (``rules_meta.rules_update`` summary); ``coding_guidance.rules_basis`` is what the agent holds afterwards.

    ``write_scope`` (``runtime.session.session_write_scope`` facts) closes the instructions with what the turn may
    change (``session_update.grant_notice``); ``grant_basis`` records it. ``session_update`` records what a resumed
    agent was told before its message (``session_update.session_update`` summary); ``coding_guidance`` also records
    the skill parts and the platform-change cursor the agent holds afterwards.
    """
    if limits is None:
        limits = ContextLimits()
    root = Path(project['root'])
    sources, pages, used = [], [], 0

    def append(source_id, path, raw, *, binding=None, sha=None, origin='authoritative_file'):
        nonlocal used
        used += len(raw.encode())
        if used > limits.context_bytes or len(pages) >= 32:
            reject('Required context exceeds initial byte/page budget; split the task explicitly', 'resource_limit')
        sources.append(dict(
            kind=project['kind'],
            source_id=source_id,
            canonical_path=str(path),
            sha256=sha or sha256(raw.encode()).hexdigest(),
            version=binding,
            required=True,
            bytes=len(raw.encode()),
            delivery='prepared',
            origin=origin,
        ))
        pages.append(raw)

    for path in authoritative_source_paths(project):
        raw = read_file(path).decode('utf-8')
        append(str(path), path, '# Source: ' + str(path) + '\n' + raw,
               sha=sha256(raw.encode()).hexdigest())
    guidance_summary = None
    if coding is not None:
        facts = build_context(
            root,
            reference=coding,
            exclude=project.get('protected', ()),
            python=project.get('python'),
            allowed_roots=allowed_roots,
            denied_paths=denied_paths,
        )
        if facts['status'] != 'ready':
            reject('Forge coding context incomplete: ' + '; '.join(
                item['detail'] for item in facts['diagnostics']), 'resource_limit')
        facts_digest = digest(facts)
        sdk = facts['sdk']
        guidance_summary = dict(
            sdk_revision=sdk['sdk_revision'],
            catalog_id=sdk['catalog_id'],
            rules_id=facts['rules_id'],
            rules_basis=rules_basis(),
            skill_basis=skill_basis(),
            changes_cursor=changes_cursor(),
            symbols=[item['id'] for item in sdk['apis']],
            sources=[{key: item[key] for key in ('origin', 'path', 'sha256')}
                     for item in facts['sources']],
        )
        if include_overview:
            overview_text = render_context(facts)
            if used + len(overview_text.encode()) + 16384 <= limits.context_bytes:
                append('forge-project-overview', root, overview_text, binding=facts_digest, origin='forge_context')
        skill_text = read_skill_text()
        append('forge-skill', root, skill_text, binding=facts_digest, origin='forge_skill')
        if previous_review:
            append(
                'forge-pipeline-review',
                root,
                '本会话上次独立评审，当时的源码及报告仅供本轮复核：\n' + wire(previous_review).decode(),
                origin='forge_review_result',
            )
    if write_scope is not None:
        append('forge-write-scope', root, grant_notice(write_scope), origin='forge_grant')
    grant = {key: project[key] for key in ('kind', 'phase', 'writes', 'watch', 'non_goals', 'authorization')}
    manifest = dict(kind=project['kind'], grant=grant, requirement=requirement, sources=sources, bytes=used)
    if guidance_summary is not None:
        manifest['coding_guidance'] = guidance_summary
    if rules_update is not None:
        manifest['rules_update'] = rules_update
    if write_scope is not None:
        manifest['grant_basis'] = grant_basis(write_scope)
    if session_update is not None:
        manifest['session_update'] = session_update
    if input_access:
        manifest['input_access'] = 'conversation_readonly'
    prompt = '\n\n'.join(pages) if pages else ('实际项目目录：' + str(root) + '\n')
    if len(prompt.encode()) > limits.context_bytes:
        reject('Context with trusted header exceeds initial budget', 'resource_limit')
    manifest['digest'] = digest(manifest)
    return manifest, prompt


def assemble_context(
    root: str | Path,
    *,
    role: Literal['developer', 'readonly'] = 'developer',
    goal: str = '',
    python: str | Path | None = None,
    include_overview: bool = True,
    reference: dict[str, Any] | None = None,
    exclude: Sequence[str] = (),
    allowed_roots: Sequence[Path] | None = None,
    denied_paths: Sequence[Path] = (),
    extra_notes: Sequence[str] = (),
) -> dict[str, Any]:
    """Assemble role-specific engineering context for `developer` or `readonly` (review) sessions."""
    if role not in ('developer', 'readonly'):
        raise ForgeError(f'Unknown context role: {role!r}; expected developer or readonly', code='invalid_request')

    facts = collect_project_facts(
        root,
        python=python,
        reference=reference,
        exclude=exclude,
        allowed_roots=allowed_roots,
        denied_paths=denied_paths,
    )
    parts: list[str] = []
    if goal and goal.strip():
        heading = '## 本轮开发目标' if role == 'developer' else '## 本轮评审业务目标'
        parts.append(f'{heading}\n{goal.strip()}')

    if include_overview:
        parts.append(render_context(facts))

    if role == 'developer':
        parts.append(read_skill_text())
        authoring_rules, _ = guidance(topics=())
        rules_block = '## 核心开发条款速览（' + GUIDE_RESOURCE + '）\n' + '\n'.join(
            f"- {r['id']}：{r['text']}" for r in authoring_rules
        )
        parts.append(rules_block)
        selected_guide_digest = GUIDE_DIGEST
    else:
        all_rules, _ = guidance(topics=TOPICS)
        parts.append(
            '## Forge 工程条款（' + GUIDE_RESOURCE + '）\n'
            + '\n'.join(f"- {r['id']}：{r['text']}" for r in all_rules)
        )
        parts.append(read_review_guide_text())
        selected_guide_digest = REVIEW_GUIDE_DIGEST

    for note in (extra_notes or ()):
        if isinstance(note, str) and note.strip():
            parts.append(note.strip())

    sdk_facts = facts.get('sdk') or {}
    return {
        'text': '\n\n'.join(p for p in parts if p),
        'facts': facts,
        'rules_id': facts['rules_id'],
        'guide_digest': selected_guide_digest,
        'authoring_guide_digest': GUIDE_DIGEST,
        'review_guide_digest': REVIEW_GUIDE_DIGEST,
        'sdk': {
            **sdk_facts,
            'identity': sdk_facts.get('sdk_revision'),
        },
    }


__all__ = [
    'ContextLimits',
    'GUIDE_RESOURCE',
    'Limits',
    'REVIEW_GUIDE_RESOURCE',
    'assemble',
    'assemble_context',
    'authoritative_source_paths',
    'read_authoring_guide_text',
]
