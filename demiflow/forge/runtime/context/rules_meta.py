"""Pure static Forge authoring rule metadata and guide loaders (`runtime.context.rules_meta`).

Zero upward dependencies: never imports `demiflow.execution`, `pipeline_check`,
`development`, `project_rules`, or `demiflow.workbench`.
"""
from __future__ import annotations

from hashlib import sha256
from pathlib import Path
import re

from demiflow.forge.platform import SDK_MODULES, content_digest, discover_public_sdk_modules
from demiflow.forge.platform_environment import read_bounded
from demiflow.forge.project import ASSET_DIRS, ROLE_DIRS
from demiflow.forge.schema import ForgeError

FORGE_ROOT = Path(__file__).resolve().parents[2]
ALLOWED_ROOT_DIRS = frozenset({
    'flows', 'operators', 'prompts', 'configs', 'workflows',
    *ASSET_DIRS, 'data', 'logs', 'docs', 'tests', 'runs',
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


def rules_basis():
    """Per-rule digests of the current authoring rules: what an agent holds once it has received them."""
    return {item['id']: sha256(item['text'].encode('utf-8')).hexdigest()[:16] for item in _RULES}


def rules_update(delivered):
    """The authoring-rule update a resumed session's agent needs, or ``None`` when it holds the current rules.

    An agent's first turn points it to the current rules (its skill sends it to them before it writes code; the
    overview names their version). ``delivered`` says what it has been told since:
    ``{'basis': {...}}``, the per-rule digests recorded with its latest acknowledged turn, or ``{'rules_id': ...}``,
    the version its first turn carried for sessions recorded before bases existed (``None`` when no turn is known
    to have arrived); individual changes are then unknown and every current rule is restated. An empty ``delivered``
    sends nothing. The result holds the text to put before the turn's message and a summary for the turn's context
    record.
    """
    if not delivered:
        return None
    current = rules_basis()
    if type(delivered.get('basis')) is dict:
        basis = delivered['basis']
        changed = [item for item in _RULES if basis.get(item['id']) != current[item['id']]]
        removed = sorted(set(basis) - set(current))
        complete = False
        if not changed and not removed:
            return None
    elif 'rules_id' in delivered and delivered['rules_id'] != RULES_ID:
        basis, changed, removed, complete = {}, list(_RULES), [], True
    else:
        return None
    lead = (f'本会话开始后，开发指南（{GUIDE_RESOURCE}）的强制条款有更新，无法确定具体是哪几条，以下是全部现行条款。'
            if complete else f'本会话开始后，开发指南（{GUIDE_RESOURCE}）以下强制条款有更新。')
    lines = ['## 开发规则已更新', '', lead + '从本轮起按这些条款执行；本会话此前写下的代码与之不符的，一并改正。']
    for item in changed:
        label = '' if complete else '（更新）' if item['id'] in basis else '（新增）'
        lines.extend(['', f"### {item['id']}{label}", item['text']])
    if removed:
        lines.extend(['', '已删除的条款：' + '、'.join(removed) + '。'])
    summary = dict(rules_id=RULES_ID, changed=[item['id'] for item in changed], removed=removed, complete=complete)
    return dict(text='\n'.join(lines), summary=summary)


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
    'rules_basis',
    'rules_update',
]
