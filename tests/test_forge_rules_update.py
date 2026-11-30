"""Authoring-rule updates reach agents of sessions opened under older rules (rules_meta.rules_update)."""
import json

from demiflow.forge.runtime.context.rules_meta import RULES_ID, guidance, rules_basis, rules_update

from test_forge_development_chat import wait_turn
from test_forge_development_chat_http import app

ALL_RULES = [item['id'] for item in guidance(topics=('flow', 'operator', 'prompt', 'workflow'))[0]]


def test_update_names_changed_new_and_removed_rules():
    current = rules_basis()
    assert set(current) == set(ALL_RULES) and rules_update(None) is None
    assert rules_update({'basis': dict(current)}) is None and rules_update({'rules_id': RULES_ID}) is None
    stale = {**current, 'DF-08': 'stale', 'DF-99': 'gone'}
    del stale['DF-01']
    update = rules_update({'basis': stale})
    assert update['summary'] == dict(rules_id=RULES_ID, changed=['DF-01', 'DF-08'], removed=['DF-99'], complete=False)
    text = update['text']
    assert text.startswith('## 开发规则已更新\n') and '### DF-01（新增）' in text and '### DF-08（更新）' in text
    assert '已删除的条款：DF-99。' in text and '### DF-02' not in text
    df08 = next(item['text'] for item in guidance(topics=())[0] if item['id'] == 'DF-08')
    assert df08 in text


def test_sessions_recorded_before_bases_get_every_current_rule():
    update = rules_update({'rules_id': 'older-rules'})
    assert update['summary']['complete'] is True and update['summary']['changed'] == ALL_RULES
    assert rules_update({'rules_id': None})['summary'] == update['summary'] and rules_update({}) is None
    assert all(f'### {rule}\n' in update['text'] for rule in ALL_RULES) and '（更新）' not in update['text']


def _turn(service, workspace, root, session, revision, text):
    turn = service.start_project(workspace, root, session, f'send-{revision}', revision, text)
    done = wait_turn(service, turn['id'])
    assert done['state'] == 'completed' and done['dispatch'] == 'acknowledged', done['result']
    return done, (service.root / session / 'received-request.txt').read_text()


def _rewrite_context(service, turn_id, change):
    with service.store.connect(write=True) as db:
        manifest = json.loads(db.execute('SELECT context FROM turns WHERE id=?', (turn_id,)).fetchone()[0])
        change(manifest['coding_guidance'])
        db.execute('UPDATE turns SET context=? WHERE id=?', (json.dumps(manifest), turn_id))


def test_resumed_turn_carries_the_rules_that_changed_since_the_session_began(tmp_path):
    with app(tmp_path, guided=True) as (server, workspace, root):
        service = server.development
        session = service.create_project(workspace, root, 'rules', 'codex')['id']
        first, request = _turn(service, workspace, root, session, 0, 'Explain this project (0)')
        assert request == 'Explain this project (0)'
        assert json.loads(first['context'])['coding_guidance']['rules_basis'] == rules_basis()
        # The session began under a guide whose DF-08 differed.
        _rewrite_context(service, first['id'], lambda guidance: guidance['rules_basis'].update({'DF-08': 'older'}))
        second, request = _turn(service, workspace, root, session, 1, 'Fix the answer flow')
        assert request.startswith('## 开发规则已更新\n') and '### DF-08（更新）' in request
        assert request.endswith('\n\nFix the answer flow')
        manifest = json.loads(second['context'])
        assert manifest['rules_update'] == dict(rules_id=RULES_ID, changed=['DF-08'], removed=[], complete=False)
        assert manifest['requirement'] == 'Fix the answer flow'
        _, request = _turn(service, workspace, root, session, 2, 'Thanks')
        assert request == 'Thanks'


def test_session_recorded_before_bases_gets_the_full_rules_once(tmp_path):
    with app(tmp_path, guided=True) as (server, workspace, root):
        service = server.development
        session = service.create_project(workspace, root, 'legacy', 'codex')['id']
        first, _ = _turn(service, workspace, root, session, 0, 'Explain this project (0)')

        def legacy(guidance):
            del guidance['rules_basis']
            guidance['rules_id'] = 'older-rules'

        _rewrite_context(service, first['id'], legacy)
        second, request = _turn(service, workspace, root, session, 1, 'Continue')
        assert all(f'### {rule}\n' in request for rule in ALL_RULES) and request.endswith('\n\nContinue')
        assert json.loads(second['context'])['rules_update']['complete'] is True
        _, request = _turn(service, workspace, root, session, 2, 'Again')
        assert request == 'Again'
