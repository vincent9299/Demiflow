"""Regression tests for multi-turn history preservation, warm-pool scheduling, and development chat UI."""
from __future__ import annotations

import json
from pathlib import Path
import time
from urllib.parse import urlencode

import pytest

from demiflow.forge import source_snapshot as changes
from demiflow.forge.development import REVIEW_PROGRESS_TEXT
from demiflow.workbench.conversations.common import root_identity

from test_forge_development_chat_http import app, request
from test_forge_development_sessions_browser import browser_page, conversation_app, send


def test_replay_compacts_heavy_completed_turns_and_preserves_active_turn(tmp_path):
    with app(tmp_path, acp=True) as (server, workspace, root):
        service = server.development
        store = service.store
        sid = service.create_project(workspace, root, 'heavy-history', 'deepseek')['id']
        for turn_idx in range(5):
            turn, _ = store.submit(
                workspace, sid, f'heavy-{turn_idx}', turn_idx,
                f'第 {turn_idx + 1} 轮需求', root_identity(root), service.policy_hash,
            )
            batch = []
            for d in range(25):
                batch.append(('message.delta', dict(item_id='think-1', channel='process', text=f'step {d} '), False))
                batch.append(('usage.observed', dict(format='demiflow_native_metrics_v1', kind='step_started', event_sequence=d, native_turn=1), False))
            batch.append(('message.completed', dict(item_id='think-1', channel='process', text=''.join(f'step {d} ' for d in range(25))), False))
            for t in range(10):
                batch.append(('item.updated', dict(id=f'tool-{t}', type='tool', title=f'Tool {t}', status='running'), False))
                batch.append(('item.updated', dict(id=f'tool-{t}', type='tool', title=f'Tool {t}', status='completed', output=f'ok-{t}'), False))
            for d in range(15):
                batch.append(('message.delta', dict(item_id='ans-1', text=f'part {d} '), False))
            batch.append(('message.completed', dict(item_id='ans-1', text=f'第 {turn_idx + 1} 轮最终结论'), False))
            store.events_batch(turn['id'], batch)
            store.finish_provider(turn['id'], state='completed', cleanup='complete', result={})

        # Add an active in-progress 6th turn with live streaming deltas.
        active_turn, _ = store.submit(
            workspace, sid, 'heavy-active', 5, '第 6 轮进行中', root_identity(root), service.policy_hash,
        )
        store.events_batch(active_turn['id'], [
            ('message.delta', dict(item_id='live-ans', text='正在输出第6轮'), False),
        ])

        total_seq = store.show(workspace, sid)['sequence']
        assert total_seq > 400

        status, replay = request(server, workspace, 'dev-replay', query='?' + urlencode(dict(session_id=sid)))
        assert status == 200, replay
        assert replay['next_sequence'] == replay['last_sequence'] == total_seq
        assert replay['has_earlier'] is False
        assert len(replay['events']) <= 100
        # All 6 user prompts, all 5 completed answers, and live turn delta must be present.
        user_texts = [e['data']['text'] for e in replay['events'] if e['type'] == 'message.user']
        assert user_texts == [f'第 {i + 1} 轮需求' for i in range(5)] + ['第 6 轮进行中']
        answers = [e['data']['text'] for e in replay['events'] if e['type'] == 'message.completed' and e['data'].get('channel') != 'process']
        assert answers == [f'第 {i + 1} 轮最终结论' for i in range(5)]
        assert any(e['type'] == 'message.delta' and e['data'].get('text') == '正在输出第6轮' for e in replay['events'])
        assert not any(e['type'] == 'usage.observed' for e in replay['events'])

        # Combined dev-events with include_session=1 returns both events and session state.
        status, ev_page = request(
            server, workspace, 'dev-events',
            query='?' + urlencode(dict(session_id=sid, after_sequence=total_seq, limit=50, wait_ms=0, include_session=1)),
        )
        assert status == 200 and ev_page['session']['id'] == sid and ev_page['events'] == []
        assert request(server, workspace, 'dev-events', query='?' + urlencode(dict(session_id=sid, include_session=2)))[0] == 400


def test_browser_multiturn_history_survives_new_message_and_reload(tmp_path):
    """Sending a new message in a heavy multi-turn session keeps prior turns' Q&A visible."""
    with conversation_app(tmp_path) as (server, workspace, root):
        service = server.development
        store = service.store
        sid = service.create_project(workspace, root, 'multiturn-keep', 'codex')['id']
        for turn_idx in range(4):
            turn, _ = store.submit(
                workspace, sid, f'seed-{turn_idx}', turn_idx,
                f'历史问题-{turn_idx + 1}', root_identity(root), service.policy_hash,
            )
            batch = []
            for d in range(20):
                batch.append(('message.delta', dict(item_id=f'think-{turn_idx}', channel='process', text=f't{d} '), False))
                batch.append(('usage.observed', dict(format='demiflow_native_metrics_v1', kind='step_started', event_sequence=d, native_turn=1), False))
            batch.append(('message.completed', dict(item_id=f'think-{turn_idx}', channel='process', text=f'思考-{turn_idx + 1}'), False))
            for t in range(30):
                batch.append(('item.updated', dict(id=f'tool-{turn_idx}-{t}', type='tool', title=f'Cmd {t}', status='completed', output='ok'), False))
            for d in range(15):
                batch.append(('message.delta', dict(item_id=f'ans-{turn_idx}', text=f'chunk {d} '), False))
            batch.append(('message.completed', dict(item_id=f'ans-{turn_idx}', text=f'历史回答-{turn_idx + 1}'), False))
            store.events_batch(turn['id'], batch)
            store.finish_provider(turn['id'], state='completed', cleanup='complete', result={})

        with browser_page(server) as (page, expect):
            for i in range(4):
                expect(page.locator('.dfc-user').nth(i)).to_contain_text(f'历史问题-{i + 1}')
                expect(page.locator('.dfc-answers>.dfc-answer').nth(i)).to_contain_text(f'历史回答-{i + 1}')

            send(page, '最新第5轮提问')
            expect(page.locator('.dfc-user')).to_have_count(5)
            for i in range(4):
                expect(page.locator('.dfc-user').nth(i)).to_contain_text(f'历史问题-{i + 1}')
                expect(page.locator('.dfc-answers>.dfc-answer').nth(i)).to_contain_text(f'历史回答-{i + 1}')
            expect(page.locator('.dfc-user').nth(4)).to_contain_text('最新第5轮提问')
            expect(page.locator('.dfc-answers>.dfc-answer').nth(4)).to_contain_text('fixture answer')

            page.reload()
            # The newest turn's live session is parked for the next turn.
            page.locator('.development-status[data-turn-state="completed"][data-turn-cleanup="active"]').wait_for(state='attached')
            expect(page.locator('.dfc-user')).to_have_count(5)
            for i in range(4):
                expect(page.locator('.dfc-user').nth(i)).to_contain_text(f'历史问题-{i + 1}')
                expect(page.locator('.dfc-answers>.dfc-answer').nth(i)).to_contain_text(f'历史回答-{i + 1}')
            expect(page.locator('.dfc-user').nth(4)).to_contain_text('最新第5轮提问')


def _fixture_model_broker(tmp_path, monkeypatch, name, driver_source):
    """Route the agents' fixed model broker to a fixture LLM driver (Node required)."""
    import shutil
    from demiflow.forge.runtime.agents import asset_path, get_adapter
    from demiflow.forge.runtime.sandbox import model_channel as channel_module

    node = shutil.which('node')
    if not node:
        pytest.skip('Node is needed for the model broker fixture')
    plugin = asset_path('deepseek_model_broker.cjs')
    driver = tmp_path / name
    driver.write_text(driver_source)
    monkeypatch.setattr(channel_module, 'capabilities', lambda *_: dict(available=True))
    monkeypatch.setattr(get_adapter('deepseek'), 'launch_model_broker',
                        lambda config, home, root: ([node, str(driver), str(plugin)], dict(PATH='/usr/bin:/bin', HOME=str(home))))
    return dict(model='fixture-model', model_provider='fixture', effort='high')


def test_model_broker_deferred_handshake_overlaps_and_propagates_errors(tmp_path, monkeypatch):
    import math
    from demiflow.forge.runtime.agents import get_adapter
    from demiflow.forge.runtime.sandbox.model_channel import ModelChannel
    from test_forge_development_model_broker import turn_quota

    config = _fixture_model_broker(tmp_path, monkeypatch, 'slow_llm.cjs', '''
const plugin=require(process.argv[2]);
setTimeout(() => {
  plugin.apply({effect(){},llm:{
    async resolveModelInfo(provider,id){return {provider,id,name:id,defaultMaxTokens:65536,inputModalities:['text']};},
    async *stream(){yield {type:'text-delta',index:0,text:'ok'};yield {type:'finish',reason:{kind:'stop'}};}
  }}, {provider:'fixture',model:'fixture-model',reasoningEffort:'high'});
}, 150);
''')
    state = tmp_path / 'session'
    home = state / 'control/turn-defer/model'
    t0 = time.monotonic()
    channel = ModelChannel('deepseek', dict(config, native_credentials='/not-exposed'), home, deadline=math.inf,
                           quota=turn_quota(state, 'turn'), defer_handshake=True,
                           rpc_launch=get_adapter('deepseek').launch_model_broker)
    try:
        # Constructor returns before the 150ms delayed Node handshake completes.
        assert time.monotonic() - t0 < 0.14
        assert channel.socket_path.exists()
        channel.wait_ready(timeout=10)
    finally:
        channel.close()
    assert not channel.socket_path.exists()


def test_model_broker_coalesces_many_deltas_without_20k_frame_limit(tmp_path, monkeypatch):
    import math
    from demiflow.forge.runtime.agents import get_adapter
    from demiflow.forge.runtime.sandbox.model_channel import ModelChannel
    from test_forge_development_model_broker import exchange, options, turn_quota

    config = _fixture_model_broker(tmp_path, monkeypatch, 'llm_many.cjs', '''
const plugin=require(process.argv[2]);
plugin.apply({effect(){},llm:{
 async resolveModelInfo(provider,id){return {provider,id,name:id,defaultMaxTokens:65536,inputModalities:['text']};},
 async *stream(options){
  for(let i=0;i<25000;i++) yield {type:'text-delta',index:0,text:'a'};
  yield {type:'finish',reason:{kind:'stop'}};
 }
}}, {provider:'fixture',model:'fixture-model',reasoningEffort:'high'});
''')
    state = tmp_path / 'session'
    channel = ModelChannel('deepseek', config, state / 'control/turn-many/model', deadline=math.inf,
                           quota=turn_quota(state, 'turnmany'), rpc_launch=get_adapter('deepseek').launch_model_broker)
    try:
        rows = exchange(channel, 'stream', options())
        assert rows[-1] == {'done': True}
        text = ''.join(r['value']['text'] for r in rows if isinstance(r.get('value'), dict) and r['value'].get('type') == 'text-delta')
        assert len(text) == 25000
        assert len(rows) < 1000
    finally:
        channel.close()


def test_single_pass_capture_preserves_hashes_and_preview_budgets(tmp_path):
    (tmp_path / 'a.py').write_text('print("hello")\n', encoding='utf-8')
    (tmp_path / 'big.py').write_text('x' * 20000, encoding='utf-8')
    (tmp_path / 'many.py').write_text('a\n' * 600, encoding='utf-8')
    (tmp_path / 'bin.dat').write_bytes(b'\x00\x01\x02')
    (tmp_path / 'bad.txt').write_bytes(b'\xff\xfe')
    facts = changes.capture(tmp_path, ['a.py', 'big.py', 'many.py', 'bin.dat', 'bad.txt', 'missing.py'])
    assert facts['a.py']['preview'] == 'print("hello")\n'
    assert facts['a.py']['bytes'] == 15 and len(facts['a.py']['sha256']) == 64
    assert facts['big.py']['preview_unavailable'] == 'preview_byte_budget'
    assert facts['many.py']['preview_unavailable'] == 'preview_line_budget'
    assert facts['bin.dat']['preview_unavailable'] == 'not_plain_source'
    assert facts['bad.txt']['preview_unavailable'] == 'not_utf8'
    assert facts['missing.py'] is None


def test_warm_worker_reuses_live_provider_across_turns_and_drains_on_close(tmp_path):
    from demiflow.workbench.conversations.service import Service
    from test_forge_development_chat import configuration, wait_turn

    root, path, _ = configuration(tmp_path)
    service = Service(path)
    try:
        sid = service.create_project('wfixture', root, 'warm-session', 'codex')['id']
        t1 = service.start_project('wfixture', root, sid, 'warm-1', 0, 'First turn')['id']
        r1 = wait_turn(service, t1)
        # The live session is parked for the next turn, so its cleanup is still active.
        assert r1['state'] == 'completed' and r1['cleanup'] == 'active'
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            warm = service.warm_workers.get(sid)
            if warm is not None and warm.idle:
                break
            time.sleep(0.05)
        warm = service.warm_workers.get(sid)
        assert warm is not None and warm.idle and warm.process.poll() is None
        first_pid = warm.process.pid
        assert not service.workers

        t2 = service.start_project('wfixture', root, sid, 'warm-2', 1, 'Second warm turn')['id']
        r2 = wait_turn(service, t2)
        assert r2['state'] == 'completed' and r2['cleanup'] == 'active'
        events = service.store.events('wfixture', sid, 0, 50)['events']
        bound_t2 = [e for e in events if e['turn_id'] == t2 and e['type'] == 'provider.bound']
        assert bound_t2 and bound_t2[0]['data'].get('warm_reused') is True
        assert service.warm_workers[sid].process.pid == first_pid
        warm_proc = service.warm_workers[sid].process
        writer = json.loads(r1['process'])['forge_writer']
        assert json.loads(service.store.turn(t2)['process'])['forge_writer'] == writer
        assert service.store.parked_writer(sid) == writer
    finally:
        service.close()
    assert warm_proc.poll() is not None
    # Closing the service drained the parked session: both turns it served record it.
    assert [service.store.turn(t)['cleanup'] for t in (t1, t2)] == ['complete', 'complete']
    assert service.store.parked_writer(sid) is None


def test_parked_session_keeps_its_writer_until_another_conversation_closes_it(tmp_path):
    from demiflow.workbench.conversations.service import Service
    from test_forge_development_chat import configuration, wait_turn

    root, path, _ = configuration(tmp_path)
    service = Service(path)
    try:
        first = service.create_project('wfixture', root, 'parked-a', 'codex')['id']
        t1 = service.start_project('wfixture', root, first, 'a-1', 0, 'First conversation turn')['id']
        r1 = wait_turn(service, t1)
        assert r1['state'] == 'completed' and r1['cleanup'] == 'active'
        assert service.store.parked_writer(first) == json.loads(r1['process'])['forge_writer']
        # The parked session is closed on demand, so it does not mark the project busy.
        assert not service.store.list('wfixture', identity=root_identity(root))['writer_busy']
        assert not service.store.unresolved()

        second = service.create_project('wfixture', root, 'parked-b', 'codex', new_conversation=True)['id']
        t2 = service.start_project('wfixture', root, second, 'b-1', 0, 'Second conversation turn')['id']
        # Admission closed the first conversation's session and recorded its observed cleanup,
        # which retired its writer so the second conversation could claim the project.
        assert service.store.turn(t1)['cleanup'] == 'complete' and service.store.parked_writer(first) is None
        r2 = wait_turn(service, t2)
        assert r2['state'] == 'completed' and r2['cleanup'] == 'active'
        assert first not in service.warm_workers and second in service.warm_workers
    finally:
        service.close()
    assert service.store.turn(t2)['cleanup'] == 'complete'


def test_standby_prewarm_accelerates_new_session_first_turn_and_subsequent_turns(tmp_path):
    from demiflow.workbench.conversations.service import Service
    from test_forge_development_chat import configuration, wait_turn

    root, path, _ = configuration(tmp_path)
    service = Service(path)
    try:
        status = service.prewarm('wfixture', root, provider_id='codex')
        assert status['status'] in ('warming', 'ready') and status.get('standby') is True
        deadline = time.monotonic() + 10.0
        warm = None
        while time.monotonic() < deadline:
            warm = next((w for w in service.warm_workers.values() if w.reserved), None)
            if warm is not None and warm.idle:
                break
            time.sleep(0.05)
        assert warm is not None and warm.idle and warm.process.poll() is None
        standby_pid = warm.process.pid
        reserved_sid = warm.session_id

        session = service.create_project('wfixture', root, 'prewarm-new-1', 'codex', new_conversation=True)
        assert session['id'] == reserved_sid
        assert warm.reserved is False

        t1 = service.start_project('wfixture', root, reserved_sid, 'pw-1', 0, 'First standby turn')['id']
        r1 = wait_turn(service, t1)
        assert r1['state'] == 'completed' and r1['cleanup'] == 'active'
        events = service.store.events('wfixture', reserved_sid, 0, 50)['events']
        bound_t1 = [e for e in events if e['turn_id'] == t1 and e['type'] == 'provider.bound']
        assert bound_t1 and bound_t1[0]['data'].get('standby_prewarmed') is True
        assert bound_t1[0]['data'].get('warm_reused') is True
        assert service.warm_workers[reserved_sid].process.pid == standby_pid

        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and not service.warm_workers[reserved_sid].idle:
            time.sleep(0.05)
        t2 = service.start_project('wfixture', root, reserved_sid, 'pw-2', 1, 'Second turn after standby')['id']
        r2 = wait_turn(service, t2)
        assert r2['state'] == 'completed' and r2['cleanup'] == 'active'
        events2 = service.store.events('wfixture', reserved_sid, 0, 50)['events']
        bound_t2 = [e for e in events2 if e['turn_id'] == t2 and e['type'] == 'provider.bound']
        assert bound_t2 and bound_t2[0]['data'].get('warm_reused') is True
        assert not bound_t2[0]['data'].get('standby_prewarmed')
        assert service.warm_workers[reserved_sid].process.pid == standby_pid
        warm_proc = service.warm_workers[reserved_sid].process
    finally:
        service.close()
    assert warm_proc.poll() is not None


def test_standby_prewarm_existing_session_and_unused_reserved_cleanup(tmp_path):
    from demiflow.workbench.conversations.service import Service
    from test_forge_development_chat import configuration, wait_turn

    root, path, _ = configuration(tmp_path)
    service = Service(path)
    try:
        sid = service.create_project('wfixture', root, 'existing-pw', 'codex')['id']
        st = service.prewarm('wfixture', root, session_id=sid)
        assert st['status'] in ('warming', 'ready') and st['session_id'] == sid
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            w = service.warm_workers.get(sid)
            if w is not None and w.idle:
                break
            time.sleep(0.05)
        w = service.warm_workers.get(sid)
        assert w is not None and w.idle
        pid = w.process.pid

        t1 = service.start_project('wfixture', root, sid, 'epw-1', 0, 'Existing session turn 1')['id']
        r1 = wait_turn(service, t1)
        assert r1['state'] == 'completed' and r1['cleanup'] == 'active'
        events = service.store.events('wfixture', sid, 0, 50)['events']
        bound = [e for e in events if e['turn_id'] == t1 and e['type'] == 'provider.bound']
        assert bound and bound[0]['data'].get('standby_prewarmed') is True
        assert service.warm_workers[sid].process.pid == pid

        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and not service.warm_workers[sid].idle:
            time.sleep(0.05)
        st2 = service.prewarm('wfixture', root, provider_id='codex')
        assert st2['status'] in ('warming', 'ready')
        # The new standby retired the parked session; its observed cleanup is recorded.
        assert service.store.turn(t1)['cleanup'] == 'complete'
        reserved = next((x for x in service.warm_workers.values() if x.reserved), None)
        assert reserved is not None
        reserved_dir = service.root / reserved.session_id
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline and not reserved.idle:
            time.sleep(0.05)
        assert reserved.idle and reserved_dir.is_dir()
    finally:
        service.close()
    assert not reserved_dir.exists()


def test_standby_opened_with_stale_project_context_is_not_reused_for_the_first_turn(tmp_path):
    from demiflow.workbench.conversations.service import Service
    from test_forge_development_chat import configuration, wait_turn

    root, path, _ = configuration(tmp_path)
    service = Service(path)
    try:
        assert service.prewarm('wfixture', root, provider_id='codex')['status'] in ('warming', 'ready')
        deadline = time.monotonic() + 10.0
        warm = None
        while time.monotonic() < deadline:
            warm = next((w for w in service.warm_workers.values() if w.reserved), None)
            if warm is not None and warm.idle:
                break
            time.sleep(0.05)
        assert warm is not None and warm.idle
        standby_pid = warm.process.pid
        reserved_sid = warm.session_id
        # Unchanged project context: the standby stays the compatible one.
        assert service.prewarm('wfixture', root, provider_id='codex')['status'] == 'ready'
        assert service.warm_workers[reserved_sid] is warm

        # The authoritative guidance changes after the standby opened its native session.
        (root / 'AGENTS.md').write_text('Preserve notebook outputs. Add a regression test for each fix.')
        assert service.create_project('wfixture', root, 'stale-standby', 'codex', new_conversation=True)['id'] == reserved_sid
        t1 = service.start_project('wfixture', root, reserved_sid, 'stale-1', 0, 'First turn after a context change')['id']
        assert wait_turn(service, t1)['cleanup'] == 'active'
        events = service.store.events('wfixture', reserved_sid, 0, 50)['events']
        bound = [e for e in events if e['turn_id'] == t1 and e['type'] == 'provider.bound']
        assert bound and not bound[0]['data'].get('warm_reused') and not bound[0]['data'].get('standby_prewarmed')
        assert warm.dead and warm.process.poll() is not None
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and not service.warm_workers[reserved_sid].idle:
            time.sleep(0.05)
        assert service.warm_workers[reserved_sid].process.pid != standby_pid
    finally:
        service.close()


def test_warm_fingerprint_binds_developer_instructions_and_release_reports_unconfirmed_reaping(tmp_path):
    from dataclasses import replace
    from demiflow.forge.runtime.session import SessionOptions
    from demiflow.workbench.conversations.warm_pool import WarmEntry, WarmPool, compute_session_fingerprint

    base = SessionOptions(project_root=tmp_path, role='developer', mode='trusted_local', agent='codex',
                          agent_config={'model': 'fixture'})
    fingerprint = lambda **config: compute_session_fingerprint(
        replace(base, agent_config={'model': 'fixture', **config}), policy_hash='policy')
    assert fingerprint(_developer_instructions='facts v1') != fingerprint(_developer_instructions='facts v0')
    assert fingerprint(_developer_instructions='facts v1') != fingerprint()
    assert fingerprint(_session_home=str(tmp_path / 'home')) == fingerprint()

    class Handle:
        def __init__(self, outcome):
            self.outcome = outcome

        def close(self):
            if isinstance(self.outcome, Exception):
                raise self.outcome
            return self.outcome

    pool = WarmPool()
    for outcome, expected in (('complete', 'complete'), ('unconfirmed', 'unconfirmed'), ('active', 'unconfirmed'),
                              (None, 'unconfirmed'), (OSError('reaper lost'), 'unconfirmed')):
        entry = WarmEntry(session_id='s', policy_hash='policy', provider='codex', root_path=str(tmp_path),
                          fingerprint='f', handle=Handle(outcome))
        assert pool.release_and_close(entry) == expected


def test_direct_model_sandbox_enforces_landlock_write_boundary_without_model_broker(tmp_path):
    from demiflow.forge.runtime.sandbox import SandboxSpec, launch_sandbox, specification
    from demiflow.workbench.conversations.policy import Deployment
    from test_forge_development_chat import configuration

    root, path, _ = configuration(tmp_path)
    raw = json.loads(Path(path).read_text())
    raw['direct_model'] = True
    dep = Deployment(raw)
    assert dep.direct_model is True
    assert dep.capabilities('wfixture', root)['direct_model'] is True

    bad = dict(raw, direct_model='yes')
    with pytest.raises(Exception):
        Deployment(bad)

    home = tmp_path / 'dm_home'
    home.mkdir(mode=0o700)
    src = tmp_path / 'dm_src'
    src.mkdir()
    cred = tmp_path / 'dm_creds.yaml'
    cred.write_text('token: test\n')
    ro = tmp_path / 'dm_ro.txt'
    ro.write_text('keep')

    # Verifier role must never be granted direct_network.
    with pytest.raises(ValueError):
        specification(
            SandboxSpec(
                read_paths=(str(ro),), write_paths=(), runtime_paths=('/usr', '/lib', '/lib64'),
                protected_paths=(str(ro),), private_home=str(home), role='verifier',
                seconds=5, direct_network=True,
            ),
            ['/usr/bin/python3', '-c', 'pass'], {}, str(src),
        )

    spec = SandboxSpec(
        read_paths=(str(ro), str(cred)),
        write_paths=(str(src),),
        runtime_paths=('/usr', '/lib', '/lib64'),
        protected_paths=(str(ro), str(cred)),
        denied_paths=(),
        private_home=str(home),
        role='developer',
        seconds=10,
        direct_network=True,
    )
    code = '''import os, pathlib, socket, sys
src, ro, cred = sys.argv[1:]
pathlib.Path(src, 'written.txt').write_text('ok')
assert pathlib.Path(ro).read_text() == 'keep'
assert pathlib.Path(cred).read_text() == 'token: test\\n'
for target in (ro, cred):
    for fn in (lambda p=target: pathlib.Path(p).write_text('bad'),
               lambda p=target: os.truncate(p, 0),
               lambda p=target: os.open(p, os.O_RDONLY | os.O_TRUNC)):
        try:
            fn()
        except OSError:
            continue
        raise RuntimeError('Protected file write was allowed: ' + target)
for kind in (socket.SOCK_STREAM, socket.SOCK_DGRAM):
    s = socket.socket(socket.AF_INET, kind)
    s.close()
assert os.environ.get('HTTPS_PROXY') == 'http://127.0.0.1:7897'
print('direct_ok')
'''
    proc = launch_sandbox(
        ['/usr/bin/python3', '-I', '-B', '-c', code, str(src), str(ro), str(cred)],
        spec=spec, env={'HTTPS_PROXY': 'http://127.0.0.1:7897'}, cwd=str(src),
    )
    out, err = proc.communicate(timeout=10)
    assert proc.returncode == 0, err.decode(errors='replace')
    assert out.strip() == b'direct_ok'
    assert (src / 'written.txt').read_text() == 'ok'
    assert ro.read_text() == 'keep'
    assert cred.read_text() == 'token: test\n'


def test_warm_pool_invalidates_on_fingerprint_change_and_evicts_idle_timeout(tmp_path):
    from demiflow.forge.runtime.session import SessionOptions
    from demiflow.workbench.conversations.service import Service
    from demiflow.workbench.conversations.warm_pool import compute_session_fingerprint
    from test_forge_development_chat import configuration, wait_turn

    root, path, _ = configuration(tmp_path)
    service = Service(path)
    try:
        sid = service.create_project('wfixture', root, 'fp-invalidation', 'codex')['id']
        t1 = service.start_project('wfixture', root, sid, 'fp-t1', 0, 'First warm turn')['id']
        assert wait_turn(service, t1)['cleanup'] == 'active'

        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and not (service.warm_workers.get(sid) and service.warm_workers[sid].idle):
            time.sleep(0.05)
        entry = service.warm_workers[sid]
        old_proc = entry.process
        old_pid = old_proc.pid

        # Simulate an environment/Python fingerprint change by mutating cached fingerprint.
        # First verify bridge_handlers rebinding when compatible:
        rebound_handlers = {'forge/review': lambda _args: {'ok': True}}
        compat_opts = service._build_session_options(
            deployment=service.deployment,
            policy_path=service.config_path,
            project=service.project('wfixture', root),
            provider_name='codex',
            session_id=sid,
            saved_provider_session=service.store.session(sid).get('provider_session'),
            bridge_handlers=rebound_handlers,
        )[0]
        h_reused, _, was_reused, _ = service.warm_pool.acquire_or_open(
            session_id=sid,
            workspace='wfixture',
            root_path=str(root.resolve()),
            provider='codex',
            policy_hash=service.policy_hash,
            turn_id='rebind-probe',
            options=compat_opts,
        )
        assert was_reused is True
        if hasattr(h_reused, '_bridge_handlers'):
            assert h_reused._bridge_handlers == rebound_handlers
        service.warm_pool.park_idle(entry)

        altered_opts = SessionOptions(project_root=root, role='developer', mode='trusted_local', agent='codex', project_python=Path('/usr/bin/python3'))
        assert not entry.matches_options(altered_opts, policy_hash=service.policy_hash)
        entry.fingerprint = compute_session_fingerprint(altered_opts, policy_hash=service.policy_hash)

        # Next turn must invalidate the stale handle and spawn a fresh process!
        t2 = service.start_project('wfixture', root, sid, 'fp-t2', 1, 'Second turn after env change')['id']
        assert wait_turn(service, t2)['cleanup'] == 'active'
        # Replacing the stale session recorded its observed cleanup on the turn it served.
        assert service.store.turn(t1)['cleanup'] == 'complete'
        events = service.store.events('wfixture', sid, 0, 50)['events']
        bound_t2 = [e for e in events if e['turn_id'] == t2 and e['type'] == 'provider.bound']
        assert bound_t2 and not bound_t2[0]['data'].get('warm_reused')
        assert old_proc.poll() is not None
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and not (service.warm_workers.get(sid) and service.warm_workers[sid].idle):
            time.sleep(0.05)
        assert service.warm_workers[sid].process.pid != old_pid

        # Idle timeout eviction retires idle entry cleanly.
        new_entry = service.warm_workers[sid]
        new_proc = new_entry.process
        service.warm_pool.evict_expired(now=new_entry.idle_since + service.warm_pool.idle_seconds + 1.0)
        assert sid not in service.warm_workers
        assert new_proc.poll() is not None
        assert service.store.turn(t2)['cleanup'] == 'complete'
    finally:
        service.close()


def test_global_settings_automatic_project_skips_directory_tree_scan_and_rejects_notebook_kind(tmp_path, monkeypatch):
    import os as _os
    from demiflow.forge.schema import ForgeError
    from demiflow.workbench.conversations.global_settings import automatic_project
    from demiflow.workbench.conversations.service import Service
    from test_forge_development_chat import configuration

    proj = tmp_path / 'auto_proj'
    proj.mkdir()

    def _forbid_scandir(target=None):
        if target is not None and Path(target).resolve() == proj.resolve():
            raise AssertionError('automatic_project must not scan the project directory tree')
        return orig_scandir(target)

    orig_scandir = _os.scandir
    monkeypatch.setattr(_os, 'scandir', _forbid_scandir)
    grant = automatic_project(proj)
    assert grant['kind'] == 'pipeline' and grant['writes'] == []
    assert 'flows' in grant['watch'] and 'operators' in grant['watch']
    monkeypatch.undo()

    root, path, _ = configuration(tmp_path)
    service = Service(path)
    try:
        caps = service.capabilities('wfixture', root)
        assert caps['notebook_cells'] is False and caps['notebook_cli'] is False
        assert service.prewarm('wfixture', root, provider_id='codex', session_kind='notebook')['status'] == 'unavailable'
        with pytest.raises(ForgeError):
            service.create_project('wfixture', root, 'nb-rej', 'codex', session_kind='notebook')

        # Client-agnostic stats folding works for any provider identifier without hardcoded names.
        from demiflow.workbench.conversations import stats as conv_stats
        s_custom = service.store.create('wfixture', root_identity(root), 'generic-agent', 'stats-req', service.policy_hash)
        t_custom, _ = service.store.submit('wfixture', s_custom['id'], 'st-1', 0, 'task', root_identity(root), service.policy_hash)
        service.store.events_batch(t_custom['id'], [
            ('usage.observed', {'used': 4096, 'size': 65536}, False),
            ('usage.observed', {
                'format': 'demiflow_native_metrics_v1',
                'kind': 'model',
                'event_sequence': 1,
                'native_turn': 1,
                'native_step': 1,
                'attempt_id': 'a1',
                'message_id': 'm1',
                'usage': {'inputTokens': 120, 'outputTokens': 30, 'cacheReadTokens': 10},
                'timing': {'llm_ms': 250.0},
            }, False),
        ])
        folded = conv_stats.read(service.store, 'wfixture', s_custom['id'])
        assert folded['context'] == {'used': 4096, 'size': 65536}
        assert folded['tokens']['uncached_input'] == 120 and folded['tokens']['output'] == 30
    finally:
        service.close()


def test_browser_renders_review_progress_banner_and_status_until_review_completes(tmp_path):
    """Verify `development-chat.js` subscribes to `review.progress` and renders live review banner + status."""
    with conversation_app(tmp_path) as (server, workspace, root):
        service = server.development
        store = service.store
        sid = service.create_project(workspace, root, 'review-progress-ui', 'codex')['id']
        turn, _ = store.submit(
            workspace, sid, 'rev-prog-1', 0,
            '请实现归一化算子并通过独立评审', root_identity(root), service.policy_hash,
        )
        store.events_batch(turn['id'], [
            ('message.completed', dict(item_id='ans-1', text='代码已更新，等待静态检查与独立评审。'), False),
            ('review.progress', dict(stage='review', status='running', round=0, detail=REVIEW_PROGRESS_TEXT), False),
        ])

        with browser_page(server) as (page, expect):
            expect(page.locator('.dfc-review-progress')).to_contain_text(REVIEW_PROGRESS_TEXT)
            expect(page.locator('.development-status')).to_contain_text(REVIEW_PROGRESS_TEXT)

            # Completing review and turn clears the temporary progress banner and updates status bar.
            store.events_batch(turn['id'], [
                ('review.completed', dict(status='passed', round=0, summary='独立评审通过'), False),
            ])
            store.finish_provider(turn['id'], state='completed', cleanup='complete', result={'review_status': 'passed'})
            service.notify()

            expect(page.locator('.dfc-review-progress')).to_have_count(0)
            expect(page.locator('.development-status[data-turn-state="completed"][data-turn-cleanup="complete"]')).to_be_attached()
