"""Pure static Forge authoring rule metadata and guide loaders (`runtime.context.rules_meta`).

Zero upward dependencies: never imports `demiflow.execution`, `pipeline_check`,
`development`, `project_rules`, or `demiflow.workbench`.
"""
from __future__ import annotations

from hashlib import sha256
from pathlib import Path
import re

from demiflow.forge.platform import PUBLIC_MODULES, content_digest
from demiflow.forge.platform_environment import read_bounded
from demiflow.forge.schema import ForgeError

FORGE_ROOT = Path(__file__).resolve().parents[2]
_SDK_ROOT = FORGE_ROOT.parent


def discover_public_sdk_modules(*, include_unlisted: bool = False) -> tuple[str, ...]:
    """Return active public SDK modules, including `demiflow.training` whenever public."""
    candidates = (
        'demiflow.data',
        'demiflow.training',
        'demiflow.execution',
        'demiflow.operator_llm',
        'demiflow.objects',
        'demiflow.agent',
    )
    active: list[str] = []
    for mod in candidates:
        if mod in PUBLIC_MODULES:
            active.append(mod)
            continue
        if include_unlisted:
            rel = mod.removeprefix('demiflow.').replace('.', '/')
            if (_SDK_ROOT / f'{rel}.py').is_file() or (_SDK_ROOT / rel / '__init__.py').is_file():
                active.append(mod)
    return tuple(active)


SDK_MODULES = discover_public_sdk_modules(include_unlisted=False)
ROLE_DIRS = ('flows', 'operators', 'prompts', 'configs', 'workflows')
ALLOWED_ROOT_DIRS = frozenset({
    'flows', 'operators', 'prompts', 'configs', 'workflows',
    'notebooks', 'data', 'logs', 'docs', 'tests', 'runs',
})
ROLE_TOPICS = {'flows': 'flow', 'operators': 'operator', 'prompts': 'prompt', 'workflows': 'workflow'}
TOPICS = tuple(ROLE_TOPICS.values())
GUIDE_RESOURCE = 'standards/pipeline-authoring.md'
REVIEW_GUIDE_RESOURCE = 'standards/pipeline-review.md'
SKILL_RESOURCE = 'skills/demiforge/SKILL.md'


def _read_guide():
    path = FORGE_ROOT / GUIDE_RESOURCE
    raw = read_bounded(path, 64 * 1024)
    text = raw.decode('utf-8')
    sections = re.split(r'^## (\w+)\s*$', text, flags=re.MULTILINE)
    if tuple(sections[1::2]) != ('core', *TOPICS):
        raise ForgeError('Authoring guide has invalid topic headings')
    rules, notes = [], []
    for topic, body in zip(sections[1::2], sections[2::2]):
        items = re.split(r'^### ([^\n]+)$', body, flags=re.MULTILINE)
        for heading, section_text in zip(items[1::2], items[2::2]):
            source = f'{GUIDE_RESOURCE}#{topic}'
            if heading == '建议与示例':
                notes.append(dict(topic=topic, text=section_text.strip(), source=source))
            elif re.fullmatch(r'DF-\d{2}', heading):
                if any(rule['id'] == heading for rule in rules):
                    raise ForgeError('Duplicate authoring rule: ' + heading)
                rules.append(dict(topic=topic, id=heading, text=section_text.strip(), source=source))
            else:
                raise ForgeError('Unknown authoring guide heading: ' + heading)
    return text, rules, notes, sha256(raw).hexdigest()


def _read_review_guide():
    path = FORGE_ROOT / REVIEW_GUIDE_RESOURCE
    raw = read_bounded(path, 64 * 1024)
    return raw.decode('utf-8'), sha256(raw).hexdigest()


_GUIDE_TEXT, _RULES, _NOTES, GUIDE_DIGEST = _read_guide()
_REVIEW_GUIDE_TEXT, REVIEW_GUIDE_DIGEST = _read_review_guide()
RULES_ID = content_digest([(item['id'], item['text']) for item in _RULES])


def guidance(*, topics=()):
    selected = {'core', *topics}
    if selected.difference(('core', *TOPICS)):
        raise ForgeError('Unknown authoring topic', code='invalid_request')
    return (
        [dict(item) for item in _RULES if item['topic'] in selected],
        [dict(item) for item in _NOTES if item['topic'] in selected],
    )


def read_authoring_guide_text() -> str:
    return read_bounded(FORGE_ROOT / GUIDE_RESOURCE, 64 * 1024).decode('utf-8')


def read_review_guide_text() -> str:
    return read_bounded(FORGE_ROOT / REVIEW_GUIDE_RESOURCE, 64 * 1024).decode('utf-8')


def read_skill_text() -> str:
    return read_bounded(FORGE_ROOT / SKILL_RESOURCE, 64 * 1024).decode('utf-8')


__all__ = [
    'ALLOWED_ROOT_DIRS',
    'FORGE_ROOT',
    'GUIDE_DIGEST',
    'GUIDE_RESOURCE',
    'REVIEW_GUIDE_DIGEST',
    'REVIEW_GUIDE_RESOURCE',
    'ROLE_DIRS',
    'ROLE_TOPICS',
    'RULES_ID',
    'SDK_MODULES',
    'SKILL_RESOURCE',
    'TOPICS',
    'discover_public_sdk_modules',
    'guidance',
    'read_authoring_guide_text',
    'read_review_guide_text',
    'read_skill_text',
]
