"""What a development session's agent is told before a message, beyond the message (`runtime.context.session_update`).

An agent receives the platform guidance with its session's first turn: the Forge skill (which sends it to the
authoring rules before it writes code), the project overview with the rules version, and what the turn may change. A
session can stay open across platform releases and grant changes, so each later turn first tells the agent what
changed since the guidance it holds:

- what this turn may change, whenever that differs from what the agent was last told (``grant_notice``);
- the authoring rules that changed (``rules_meta.rules_update``);
- the parts of the skill that changed (``skill_sections``);
- the platform changes that affect development (``standards/platform-changes.md``);
- the session's latest independent review (``review_page``), when it is not the one the agent was last given.

Each turn records what its agent holds once the message arrived (``session_update(...)['basis']``); the next turn
compares against the latest acknowledged record (``Store.delivered_guidance``). Zero upward dependencies, like
``rules_meta``.
"""
from __future__ import annotations

from hashlib import sha256
import re

from demiflow.forge.platform_environment import read_bounded
from demiflow.forge.schema import ForgeError
from demiflow.forge.wire import digest, wire
from .rules_meta import FORGE_ROOT, SKILL_RESOURCE, read_skill_text, rules_update

CHANGES_RESOURCE = 'standards/platform-changes.md'
UPDATE_BYTES = 8 * 1024
STEPS_HEADING = '按步骤选工具'
MESSAGE_BOUNDARY = '---\n以下是用户本轮的消息：'
_PHASES = {'implementation': '实现阶段', 'design': '方案设计阶段'}
_ENTRY = re.compile(r'^## (PC-(\d{3})) · (\d{4}-\d{2}-\d{2}) · (\S+)[ \t]*$', re.MULTILINE)


def _skill_body(text):
    if text.startswith('---\n'):
        end = text.find('\n---\n', 4)
        if end < 0:
            raise ForgeError('Forge skill front matter is not terminated')
        text = text[end + 5:]
    return text.strip('\n')


def skill_sections(text=None):
    """The skill's parts in order, ``[(key, text)]``, the units a skill update is made of.

    The introduction (``说明``); under "按步骤选工具", each numbered step keyed by its bold title, so renumbering is no
    change, plus the text before and after the steps; every other section as a whole, keyed by its heading.
    """
    body = _skill_body(read_skill_text() if text is None else text)
    parts = re.split(r'^## (.+)$', body, flags=re.MULTILINE)
    sections = [('说明', parts[0].strip())]
    for heading, section in zip(parts[1::2], parts[2::2]):
        heading = heading.strip()
        if heading != STEPS_HEADING:
            sections.append((heading, f'## {heading}\n\n{section.strip()}'))
            continue
        lead, steps, tail = [], [], []
        for line in section.strip('\n').splitlines():
            if not tail and re.match(r'\d+\. ', line):
                steps.append([line])
            elif steps and not tail and (not line.strip() or line[:1] in (' ', '\t')):
                steps[-1].append(line)
            elif steps:
                tail.append(line)
            else:
                lead.append(line)
        if '\n'.join(lead).strip():
            sections.append((f'{heading} · 开头', '\n'.join(lead).strip()))
        for step in steps:
            title = re.match(r'\d+\. (?:\*\*(.+?)\*\*|(.{1,40}))', step[0])
            sections.append((f'{heading} · {(title.group(1) or title.group(2)).strip()}', '\n'.join(step).rstrip()))
        if '\n'.join(tail).strip():
            sections.append((f'{heading} · 结尾', '\n'.join(tail).strip()))
    keys = [key for key, _ in sections]
    if len(set(keys)) != len(keys) or not all(text for _, text in sections):
        raise ForgeError('Forge skill parts must have distinct titles and text')
    return sections


def _read_changes():
    text = read_bounded(FORGE_ROOT / CHANGES_RESOURCE, 64 * 1024).decode('utf-8')
    matches = list(_ENTRY.finditer(text))
    if len(re.findall(r'^## ', text, flags=re.MULTILINE)) != len(matches):
        raise ForgeError('Platform changes have a heading that is not an entry')
    entries = []
    for index, match in enumerate(matches):
        end = matches[index + 1].start() if index + 1 < len(matches) else len(text)
        entry = dict(id=match.group(1), number=int(match.group(2)), date=match.group(3), version=match.group(4),
                     text=text[match.end():end].strip())
        if entry['number'] != index + 1 or not entry['text'] or entries and entry['date'] < entries[-1]['date']:
            raise ForgeError('Platform changes must be numbered from PC-001 in date order, each with text')
        entries.append(entry)
    return text, entries


_SKILL_TEXT = read_skill_text()
SKILL_DIGEST = sha256(_SKILL_TEXT.encode()).hexdigest()  # what the first turn's 'forge-skill' source records
_SKILL_SECTIONS = skill_sections(_SKILL_TEXT)
_CHANGES_TEXT, _CHANGES = _read_changes()


def skill_basis():
    """Per-part digests of the current skill: what an agent holds once it has received it."""
    return {key: sha256(text.encode()).hexdigest()[:16] for key, text in _SKILL_SECTIONS}


def skill_text():
    """The current skill without its front matter (``forge context --topic skill``)."""
    return _skill_body(_SKILL_TEXT)


def platform_changes():
    """The platform changes that affect development, oldest first (``forge context --topic changes``)."""
    return [dict(item) for item in _CHANGES]


def changes_cursor():
    """The latest platform change: an agent told of every change up to it holds this cursor."""
    return _CHANGES[-1]['id'] if _CHANGES else None


def grant_basis(scope):
    """Digest of the write-scope facts a grant notice describes; a different digest is a different notice."""
    return digest({key: scope[key] for key in ('root', 'mode', 'kind', 'phase', 'write_policy', 'paths', 'protected')})


def grant_notice(scope):
    """What this turn may change, from ``runtime.session.session_write_scope`` facts (the grant the session enforces)."""
    phase = _PHASES.get(scope['phase'], scope['phase'])
    listed = '、'.join(f'`{name}`' for name in scope['protected'])
    lines = ['## 本轮写权限', '']
    if scope['write_policy'] == 'project_root':
        lines.append(f"本轮可写整个项目目录 `{scope['root']}`（{phase}）以及 `$TMPDIR`。")
    elif scope['paths']:
        lines.append(f"本轮在项目目录 `{scope['root']}` 中只可写授权列出的以下路径（{phase}）以及 `$TMPDIR`："
                     + '、'.join(f'`{path}`' for path in scope['paths']) + '。项目里的其他文件只读。')
        lines.append('需要改动范围以外的文件时，先向用户说明原因，由用户调整项目授权，不要另找可写的位置。')
    else:
        lines.append(f"本轮项目目录 `{scope['root']}` 只读（{phase}）：可以读代码、运行检查并回答，只有 `$TMPDIR` 可写。")
        lines.append('需要改代码时，先向用户说明要改什么，由用户确认并调整项目授权，不要另找可写的位置。')
    lines.append(f'以下路径始终只读，其中的依赖、登记与环境变量示例经对应的 `demiflow forge` 命令更新：{listed}，以及其他 `.env.*` 文件。')
    if scope['mode'] == 'restricted':
        lines.append('写入被拒绝（Permission denied）说明超出了上述范围，不是文件系统故障。')
    else:
        lines.append('可信本地模式没有系统级隔离：轮末核验按上述范围执行，越出范围的修改会使本轮失败。')
    return '\n'.join(lines)


def _skill_part(delivered):
    """The skill parts a resumed agent lacks: ``(changed [(key, text, label)], removed, complete)`` or None."""
    delivered = delivered or {}
    current = skill_basis()
    if type(delivered.get('basis')) is dict:
        basis = delivered['basis']
        changed = [(key, text, '（更新）' if key in basis else '（新增）')
                   for key, text in _SKILL_SECTIONS if basis.get(key) != current[key]]
        removed = sorted(set(basis) - set(current))
        return (changed, removed, False) if changed or removed else None
    if delivered.get('sha256') == SKILL_DIGEST:
        return None
    return [(key, text, '') for key, text in _SKILL_SECTIONS], [], True


def _changes_part(delivered):
    delivered = delivered or {}
    if 'cursor' in delivered:
        cursor = delivered['cursor']
        held = int(cursor[3:]) if type(cursor) is str and re.fullmatch(r'PC-\d{3}', cursor) else 0
        return [item for item in _CHANGES if item['number'] > held]
    if type(delivered.get('since')) is str:
        return [item for item in _CHANGES if item['date'] >= delivered['since']]
    return []


def review_page(review):
    """The session's latest independent review as an author turn carries it (``Store.recent_review``).

    An agent whose session starts with the turn receives it with its instructions (``assemble``); a resumed agent
    receives it before the message (``session_update``). Both read the same page, so its digest identifies the review
    an agent holds.
    """
    return '## 上次独立评审\n\n本会话上次独立评审的结论与依据，当时的源码及报告仅供本轮复核：\n' + wire(review).decode()


def _first_line(text, limit=120):
    line = next((line.strip() for line in text.splitlines() if line.strip()), '')
    return line if len(line) <= limit else line[:limit - 1] + '…'


def session_update(delivered, *, scope=None, resumed=True, coding=True, review=None):
    """What this turn's message carries before the user's text, and what its agent then holds.

    ``delivered`` is ``Store.delivered_guidance(session)``: what the latest acknowledged turns recorded. ``scope`` is
    the turn's write scope (``runtime.session.session_write_scope`` facts). Only a resumed agent gets an update: an
    agent whose session starts with this turn receives the current skill, rules version and write scope with its
    instructions (``assemble``). ``coding`` is False for a session without Forge coding guidance, which is told only
    its write scope. ``review`` is the session's latest independent review (``Store.recent_review``) or None; a resumed
    agent is given it, after the other parts, unless it is the review the agent was last given (``delivered['review']``,
    the digest of that ``review_page``).

    The write scope and the mandatory rules always come in full. Past ``UPDATE_BYTES`` the skill parts, then the
    platform changes, are only named, with the ``forge context`` command that shows them: a platform change is written
    to overturn conclusions drawn under the old platform, the skill is there to be read again.

    Returns ``text`` (empty when nothing is due), ``rules`` (the ``rules_meta.rules_update`` summary or None),
    ``summary`` for the turn's context record and ``basis``: the skill parts, platform-change cursor and write-scope
    digest the agent holds once the message arrived, and the digest of the review page when a review is given.
    """
    basis = dict(grant=None if scope is None else grant_basis(scope))
    if coding:
        basis.update(skill=skill_basis(), changes=changes_cursor())
    page = None if review is None else review_page(review)
    if page is not None:
        basis['review'] = sha256(page.encode()).hexdigest()
    summary = dict(grant=False, skill=[], skill_removed=[], skill_complete=False, changes=[], review=False,
                   condensed=[], bytes=0)
    parts, rules = [], None  # [name, text, shorter text or None], in the order they are told
    if resumed and delivered is not None:
        if scope is not None and delivered.get('grant') != basis['grant']:
            parts.append(['grant', grant_notice(scope), None])
            summary['grant'] = True
        if coding:
            update = rules_update(delivered.get('rules'))
            if update is not None:
                rules = update['summary']
                parts.append(['rules', update['text'], None])
            skill = _skill_part(delivered.get('skill'))
            if skill is not None:
                changed, removed, complete = skill
                summary.update(skill=[key for key, _, _ in changed], skill_removed=removed, skill_complete=complete)
                lead = (f'本会话开始后，Forge 技能说明（{SKILL_RESOURCE}）有更新，无法确定具体是哪几部分，以下是现行全文。'
                        if complete else f'本会话开始后，Forge 技能说明（{SKILL_RESOURCE}）以下部分有更新。')
                lines = ['## Forge 技能说明已更新', '', lead + '从本轮起按新说明执行。']
                if complete:
                    lines.extend(['', skill_text()])
                else:
                    for key, text, label in changed:
                        lines.extend(['', f'### {key}{label}', text])
                if removed:
                    lines.extend(['', '已删除的部分：' + '、'.join(removed) + '。'])
                parts.append(['skill', '\n'.join(lines), '## Forge 技能说明已更新\n\n'
                              + ('技能说明有更新。' if complete else '以下部分有更新：' + '、'.join(summary['skill']) + '。')
                              + '从本轮起按新说明执行，全文：`demiflow forge context --root . --topic skill`。'])
            changes = _changes_part(delivered.get('changes'))
            if changes:
                summary['changes'] = [item['id'] for item in changes]
                lines = ['## 平台变化', '', '本会话开始后，平台有以下影响开发方式的变化。此前因旧的平台限制得出的结论'
                         '（包括写进 README 或文档的已知限制），请按这些变化复核。']
                for item in changes:
                    lines.extend(['', f"### {item['id']} · {item['date']} · {item['version']}", item['text']])
                parts.append(['changes', '\n'.join(lines), '## 平台变化\n\n本会话开始后，平台有以下影响开发方式的变化，'
                              '请按这些变化复核受影响的旧结论：\n'
                              + '\n'.join(f"- {item['id']}（{item['version']}）：{_first_line(item['text'])}" for item in changes)
                              + '\n全文：`demiflow forge context --root . --topic changes`。'])
        if page is not None and (delivered or {}).get('review') != basis['review']:
            parts.append(['review', page, None])
            summary['review'] = True
    for name in ('skill', 'changes'):
        if len('\n\n'.join(part[1] for part in parts).encode()) <= UPDATE_BYTES:
            break
        for part in parts:
            if part[0] == name:
                part[1] = part[2]
                summary['condensed'].append(name)
    text = '\n\n'.join([part[1] for part in parts] + [MESSAGE_BOUNDARY]) if parts else ''
    summary['bytes'] = len(text.encode())
    return dict(text=text, rules=rules, summary=summary, basis=basis)


__all__ = [
    'CHANGES_RESOURCE',
    'MESSAGE_BOUNDARY',
    'SKILL_DIGEST',
    'UPDATE_BYTES',
    'changes_cursor',
    'grant_basis',
    'grant_notice',
    'platform_changes',
    'review_page',
    'session_update',
    'skill_basis',
    'skill_sections',
    'skill_text',
]
