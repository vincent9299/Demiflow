"""A resumed session's agent is told what changed since its guidance: write scope, rules, skill, platform changes,
and the latest review it was not yet given."""
from hashlib import sha256
import json
import time

import pytest

from demiflow.forge.development import turn_write_scope
from demiflow.forge.runtime.context import session_update as su
from demiflow.forge.runtime.context.rules_meta import RULES_ID, rules_basis

from test_forge_development_chat import wait_turn
from test_forge_development_chat_http import app

STEP = '按步骤选工具 · 业务测试'


def _scope(tmp_path, **grant):
    project = {**dict(root=str(tmp_path), kind='pipeline', phase='implementation', writes=[]), **grant}
    return turn_write_scope(project, mode='restricted')


def _held(**parts):
    current = dict(rules={'basis': rules_basis()}, skill={'basis': su.skill_basis()},
                   changes={'cursor': su.changes_cursor()}, grant=None)
    return {**current, **parts}


def test_skill_parts_are_keyed_by_title_so_renumbering_is_no_change():
    text = ('---\nname: x\n---\n\n# Skill\n\nIntro.\n\n## 按步骤选工具\n\n1. **甲**：做甲。\n   - 细节。\n'
            '2. **乙**：做乙。\n\n收尾一句。\n\n## 红线\n\n- 不做丙。\n')
    renumbered = text.replace('1. **甲**', '5. **甲**')
    assert [key for key, _ in su.skill_sections(text)] == [
        '说明', '按步骤选工具 · 甲', '按步骤选工具 · 乙', '按步骤选工具 · 结尾', '红线']
    assert dict(su.skill_sections(text))['按步骤选工具 · 甲'] == '1. **甲**：做甲。\n   - 细节。'
    assert [key for key, _ in su.skill_sections(renumbered)] == [key for key, _ in su.skill_sections(text)]
    with pytest.raises(Exception, match='distinct titles'):
        su.skill_sections(text.replace('**乙**', '**甲**'))
    current = dict(su.skill_sections())
    assert STEP in current and 'PATH 上的 `python` / `pytest`' in current[STEP]
    assert su.skill_text().startswith('# DemiForge 项目开发')


def test_platform_changes_are_numbered_in_date_order():
    entries = su.platform_changes()
    assert [item['id'] for item in entries] == [f'PC-{n:03d}' for n in range(1, len(entries) + 1)]
    assert [item['date'] for item in entries] == sorted(item['date'] for item in entries)
    assert all(item['text'] and item['version'].startswith('main-') for item in entries)
    assert su.changes_cursor() == entries[-1]['id']
    assert next(item for item in entries if item['version'] == 'main-20261129-1')['text'].startswith(
        '`demiflow forge dep vendor` 接受省略 `__init__.py` 的子包')


def test_an_agent_holding_the_current_guidance_is_told_nothing(tmp_path):
    scope = _scope(tmp_path)
    update = su.session_update(_held(grant=su.grant_basis(scope)), scope=scope)
    assert update['text'] == '' and update['rules'] is None
    assert update['basis'] == dict(grant=su.grant_basis(scope), skill=su.skill_basis(), changes=su.changes_cursor())
    first = su.session_update(_held(), scope=scope, resumed=False)
    assert first['text'] == '' and first['basis'] == update['basis']


def test_resumed_agent_gets_each_changed_part_with_the_user_message_marked(tmp_path, monkeypatch):
    scope = _scope(tmp_path)
    # Order and selection only: the newest platform changes grow with every release, and the size limit has its
    # own test below.
    monkeypatch.setattr(su, 'UPDATE_BYTES', 64 * 1024)
    stale_skill = {**su.skill_basis(), STEP: 'older', '已删除的一步': 'x'}
    earlier = su.platform_changes()[-3]['id']
    update = su.session_update(_held(rules={'basis': {**rules_basis(), 'DF-08': 'older'}}, skill={'basis': stale_skill},
                                     changes={'cursor': earlier}), scope=scope)
    text = update['text']
    assert text.index('## 本轮写权限') < text.index('## 开发规则已更新') < text.index('## Forge 技能说明已更新') < text.index('## 平台变化')
    assert f'### {STEP}（更新）\n7. **业务测试**' in text and '已删除的部分：已删除的一步。' in text
    assert '### 按步骤选工具 · 了解项目' not in text
    later = [item['id'] for item in su.platform_changes()[-2:]]
    assert all(f'### {pc} · ' in text for pc in later) and f'### {earlier} · ' not in text
    assert text.endswith('\n\n' + su.MESSAGE_BOUNDARY)
    assert update['rules'] == dict(rules_id=RULES_ID, changed=['DF-08'], removed=[], complete=False)
    assert update['summary'] == dict(grant=True, skill=[STEP], skill_removed=['已删除的一步'], skill_complete=False,
                                     changes=later, review=False, condensed=[], bytes=len(text.encode()))


def test_resumed_agent_is_given_the_latest_review_once_after_the_other_parts(tmp_path):
    scope = _scope(tmp_path)
    review = dict(turn_id='t-earlier', status='invalid', details=['发现阻断项', dict(field='findings', item=dict(
        severity='blocking', path='flows/report.py', impact='报告行数校验与分组不符'))])
    page = su.review_page(review)
    digest = sha256(page.encode()).hexdigest()
    told = su.session_update(_held(grant=su.grant_basis(_scope(tmp_path, phase='design'))), scope=scope, review=review)
    text = told['text']
    assert told['summary']['review'] and told['basis']['review'] == digest
    assert text.index('## 本轮写权限') < text.index('## 上次独立评审') < text.index(su.MESSAGE_BOUNDARY)
    assert page in text and '报告行数校验与分组不符' in text
    held = su.session_update(_held(grant=su.grant_basis(scope), review=digest), scope=scope, review=review)
    assert held['text'] == '' and not held['summary']['review'] and held['basis']['review'] == digest
    first = su.session_update(_held(), scope=scope, resumed=False, review=review)
    assert first['text'] == '' and not first['summary']['review']  # the instructions carry it (assemble)
    newer = su.session_update(_held(grant=su.grant_basis(scope), review=digest), scope=scope,
                              review={**review, 'turn_id': 't-later'})
    assert newer['summary']['review'] and newer['text'].endswith(su.MESSAGE_BOUNDARY)


def test_session_from_before_skill_bases_gets_the_whole_skill_and_changes_since_it_began(tmp_path, monkeypatch):
    scope = _scope(tmp_path)
    held = _held(skill={'sha256': 'older'}, changes={'since': '2026-11-27'}, grant=su.grant_basis(scope))
    monkeypatch.setattr(su, 'UPDATE_BYTES', 64 * 1024)
    update = su.session_update(held, scope=scope)
    assert update['summary']['skill_complete'] and su.skill_text() in update['text']
    assert update['summary']['changes'] == [item['id'] for item in su.platform_changes()]
    assert su.session_update(_held(skill={'sha256': su.SKILL_DIGEST}), scope=scope, coding=True)['summary']['skill'] == []
    assert su.session_update(_held(changes={'since': '2099-01-01'}), scope=scope)['summary']['changes'] == []
    # Past the size limit the skill, then the platform changes, are named with the command that shows them.
    monkeypatch.setattr(su, 'UPDATE_BYTES', 100)
    condensed = su.session_update({**held, 'rules': {'basis': {**rules_basis(), 'DF-08': 'older'}}}, scope=scope)
    text = condensed['text']
    assert condensed['summary']['condensed'] == ['skill', 'changes']
    assert '`demiflow forge context --root . --topic changes`' in text and '`demiflow forge context --root . --topic skill`' in text
    assert su.skill_text() not in text and '### DF-08（更新）' in text  # the rules always come in full


def test_grant_notice_describes_the_scope_the_sandbox_enforces(tmp_path):
    from demiflow.forge.runtime.sandbox.policy import build_development_sandbox_spec

    (tmp_path / 'docs').mkdir()
    home = tmp_path.parent / (tmp_path.name + '-home')
    home.mkdir()
    for grant, policy, paths in ((dict(), 'project_root', []),
                                 (dict(phase='design', writes=['docs', 'notes/plan.md']), 'scoped', ['docs']),
                                 (dict(phase='design', writes=[]), 'scoped', [])):
        scope = _scope(tmp_path, **grant)
        spec = build_development_sandbox_spec(tmp_path, private_home=home, writes=grant.get('writes', ()),
                                              phase=grant.get('phase', 'implementation'))
        assert (scope['write_policy'], scope['paths']) == (policy, paths) == (
            spec.write_policy, sorted(p[len(str(tmp_path)) + 1:] for p in spec.write_paths if p != str(tmp_path)))
        notice = su.grant_notice(scope)
        assert notice.startswith('## 本轮写权限\n') and f'`{tmp_path}`' in notice and '`workspace.json`' in notice
        assert 'Permission denied' in notice
    assert '本轮可写整个项目目录' in su.grant_notice(_scope(tmp_path))
    assert '只可写授权列出的以下路径（方案设计阶段）以及 `$TMPDIR`：`docs`。' in su.grant_notice(
        _scope(tmp_path, phase='design', writes=['docs', 'notes/plan.md']))
    assert '只读（方案设计阶段）' in su.grant_notice(_scope(tmp_path, phase='design'))
    local = turn_write_scope(dict(root=str(tmp_path), kind='platform', phase='implementation',
                                  writes=['src', 'notes/plan.md']), mode='trusted_local')
    assert local['paths'] == ['notes/plan.md', 'src'] and '轮末核验' in su.grant_notice(local)
    scope = _scope(tmp_path)
    assert su.grant_basis(scope) != su.grant_basis(_scope(tmp_path, phase='design', writes=['docs']))
    told = su.session_update(_held(grant=su.grant_basis(_scope(tmp_path, phase='design'))), scope=scope)
    assert told['summary']['grant'] and told['text'].startswith('## 本轮写权限\n')
    platform = su.session_update(dict(grant=None), scope=scope, coding=False)
    assert platform['basis'] == dict(grant=su.grant_basis(scope)) and platform['summary']['grant']


def _turn(service, workspace, root, session, revision, text):
    turn = service.start_project(workspace, root, session, f'send-{revision}', revision, text)
    done = wait_turn(service, turn['id'])
    assert done['state'] == 'completed' and done['dispatch'] == 'acknowledged', done['result']
    return done, json.loads(done['context']), (service.root / session / 'received-request.txt').read_text()


def _rewrite(service, turn_id, change):
    with service.store.connect(write=True) as db:
        manifest = json.loads(db.execute('SELECT context FROM turns WHERE id=?', (turn_id,)).fetchone()[0])
        change(manifest)
        db.execute('UPDATE turns SET context=? WHERE id=?', (json.dumps(manifest), turn_id))


def test_first_turn_instructions_carry_the_write_scope_and_later_turns_only_what_changed(tmp_path):
    with app(tmp_path, guided=True) as (server, workspace, root):
        service = server.development
        session = service.create_project(workspace, root, 'updates', 'codex')['id']
        first, manifest, request = _turn(service, workspace, root, session, 0, 'Explain this project (0)')
        assert request == 'Explain this project (0)'
        source = next(item for item in manifest['sources'] if item['source_id'] == 'forge-write-scope')
        assert source['origin'] == 'forge_grant'
        scope = turn_write_scope(service.project(workspace, root), mode='trusted_local')
        assert manifest['grant_basis'] == su.grant_basis(scope) and 'session_update' not in manifest
        assert manifest['coding_guidance']['skill_basis'] == su.skill_basis()
        assert manifest['coding_guidance']['changes_cursor'] == su.changes_cursor()
        assert service.store.delivered_guidance(session) == dict(
            rules={'basis': rules_basis()}, skill={'basis': su.skill_basis()},
            changes={'cursor': su.changes_cursor()}, grant=su.grant_basis(scope), review=None)

        def older(manifest):
            manifest['grant_basis'] = 'older'
            manifest['coding_guidance']['skill_basis'][STEP] = 'older'
            manifest['coding_guidance']['changes_cursor'] = su.platform_changes()[-2]['id']

        _rewrite(service, first['id'], older)
        _, manifest, request = _turn(service, workspace, root, session, 1, 'Fix the answer flow')
        assert request.startswith('## 本轮写权限\n') and f'### {STEP}（更新）' in request
        assert f"### {su.changes_cursor()} · " in request and '## 开发规则已更新' not in request
        assert request.endswith(su.MESSAGE_BOUNDARY + '\n\nFix the answer flow')
        assert manifest['session_update']['grant'] and manifest['session_update']['skill'] == [STEP]
        assert manifest['session_update']['changes'] == [su.changes_cursor()]
        _, manifest, request = _turn(service, workspace, root, session, 2, 'Thanks')
        assert request == 'Thanks' and 'session_update' not in manifest


def test_session_recorded_before_this_release_is_brought_up_to_date_once(tmp_path):
    with app(tmp_path, guided=True) as (server, workspace, root):
        service = server.development
        session = service.create_project(workspace, root, 'legacy', 'codex')['id']
        first, _, _ = _turn(service, workspace, root, session, 0, 'Explain this project (0)')

        def legacy(manifest):
            del manifest['grant_basis']
            del manifest['coding_guidance']['skill_basis']
            del manifest['coding_guidance']['changes_cursor']
            next(item for item in manifest['sources'] if item['source_id'] == 'forge-skill')['sha256'] = 'older'

        _rewrite(service, first['id'], legacy)
        began = time.mktime((2026, 11, 27, 14, 33, 2, 0, 0, -1))
        with service.store.connect(write=True) as db:
            db.execute('UPDATE sessions SET created=? WHERE id=?', (began, session))
        held = service.store.delivered_guidance(session)
        assert held['skill'] == {'sha256': 'older'} and held['changes'] == {'since': '2026-11-27'}
        assert held['grant'] is None
        _, manifest, request = _turn(service, workspace, root, session, 1, 'Continue')
        assert request.startswith('## 本轮写权限\n') and request.endswith('\n\nContinue')
        summary = manifest['session_update']
        assert summary['grant'] and summary['skill_complete']
        assert summary['changes'] == [item['id'] for item in su.platform_changes()]
        assert len(request.encode()) < su.UPDATE_BYTES + 2048
        _, _, request = _turn(service, workspace, root, session, 2, 'Again')
        assert request == 'Again'


def _review(service, turn_id, reason):
    result = json.loads(service.store.turn(turn_id)['result'] or '{}')
    service.store.update(turn_id, result=json.dumps({**result, 'pipeline_review': 'invalid', 'review_reason': reason}))
    service.store.event(turn_id, 'review.detail', dict(field='findings', item=dict(
        severity='blocking', path='flows/report.py', impact=reason)))


def test_a_review_reaches_the_resumed_agent_with_the_next_message_once(tmp_path):
    with app(tmp_path, guided=True) as (server, workspace, root):
        service = server.development
        session = service.create_project(workspace, root, 'reviews', 'codex')['id']
        first, manifest, _ = _turn(service, workspace, root, session, 0, 'Build the report (0)')
        assert not any(item['source_id'] == 'forge-pipeline-review' for item in manifest['sources'])
        _review(service, first['id'], '报告行数校验与分组不符')
        _, manifest, request = _turn(service, workspace, root, session, 1, '请处理评审提出的问题')
        page = su.review_page(service.store.recent_review(session))
        assert page in request and request.index(page) < request.index(su.MESSAGE_BOUNDARY)
        assert request.endswith(su.MESSAGE_BOUNDARY + '\n\n请处理评审提出的问题')
        source = next(item for item in manifest['sources'] if item['source_id'] == 'forge-pipeline-review')
        assert source['sha256'] == sha256(page.encode()).hexdigest() and manifest['session_update']['review']
        assert service.store.delivered_guidance(session)['review'] == source['sha256']
        second, manifest, request = _turn(service, workspace, root, session, 2, 'Thanks')
        assert request == 'Thanks' and 'session_update' not in manifest
        assert not any(item['source_id'] == 'forge-pipeline-review' for item in manifest['sources'])
        _review(service, second['id'], '答题节点依赖未授权的训练节点')
        _, _, request = _turn(service, workspace, root, session, 3, 'Again')
        assert '答题节点依赖未授权的训练节点' in request and '报告行数校验与分组不符' not in request
