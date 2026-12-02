"""Development invariants with small resource budgets and protocol fixtures."""
from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import time

import pytest

from demiflow.forge.schema import ForgeError
from demiflow.forge.wire import decode
from demiflow.workbench.conversations.common import root_identity
from demiflow.workbench.conversations.policy import Deployment, Limits
from demiflow.workbench.conversations.service import Service, connect
from demiflow.workbench.conversations.store import Store, finished


def configuration(tmp_path):
    root = tmp_path / 'project'
    root.mkdir()
    (root / 'AGENTS.md').write_text('Preserve notebook outputs. Use existing tests.')
    (root / 'code.py').write_text('# initial dirty bytes\n')
    state = tmp_path / 'state'
    fixture = Path(__file__).with_name('devchat_fake_provider.py')
    executable = tmp_path / 'fake-codex'
    executable.write_text('#!' + sys.executable + '\nimport runpy\nrunpy.run_path(' + repr(str(fixture)) + ',run_name="__main__")\n')
    executable.chmod(0o700)
    config = dict(
        format='demiflow_development_deployment_v1',
        mode='trusted_local',
        state_root=str(state),
        projects={
            'wfixture': dict(
                root=str(root),
                kind='platform',
                phase='implementation',
                writes=['code.py'],
                watch=['code.py'],
                sources=['AGENTS.md'],
                non_goals=['production'],
                authorization='Explicit fixture implementation',
            )
        },
        providers={'codex': dict(executable=str(executable), version='0.164.0', model='fixture', effort='xhigh')},
        host_budget=dict(
            memory_bytes=8 * 1024**3,
            run_memory_bytes=0,
            other_memory_bytes=1024**3,
            disk_bytes=4 * 1024**3,
            run_disk_bytes=0,
            other_disk_bytes=256 * 1024**2,
            device_path=str(tmp_path),
        ),
        limits=dict(turn_seconds=20, input_seconds=10, output_bytes=256 * 1024, events_per_turn=100),
    )
    path = tmp_path / 'deployment.json'
    path.write_text(json.dumps(config))
    return root, path, config


def wait_turn(service, tid, terminal=True):
    """Wait until the turn finished (drained, or its live session parked) or asks for input."""
    until = time.monotonic() + 15
    while time.monotonic() < until:
        value = service.store.turn(tid)
        if finished(value) if terminal else value['state'] == 'waiting_input':
            return value
        time.sleep(.05)
    raise AssertionError(service.store.turn(tid))


def test_service_retains_public_contract_without_claim_cell_command_and_human_only_followups(tmp_path):
    required_methods = (
        'seal_policy', 'binding', 'current_hash', 'session_policy', 'project', 'capabilities',
        'create', 'conversation', 'create_project', 'prewarm', 'sessions', 'start_project',
        'steer', 'enqueue', 'change_queue', 'compact', 'start', 'notify', 'wait_update',
        'show', 'input', 'cancel', 'recover', 'close',
    )
    for method_name in required_methods:
        assert callable(getattr(Service, method_name, None)), method_name
    assert callable(connect)
    assert not hasattr(Service, 'claim_cell_command')

    store = Store(tmp_path / 'human-queue', Limits(), initialize=True)
    proj = tmp_path / 'p'
    proj.mkdir()
    ident = root_identity(proj)
    sess = store.create('w', ident, 'codex', 'r1', 'pol')
    t1, _ = store.submit('w', sess['id'], 's1', 0, 'task', ident, 'pol')
    with pytest.raises(ForgeError, match='human messages only'):
        store.enqueue('w', sess['id'], t1['id'], 'forge-auto', 'auto prompt', forge_options={'origin': 'forge'})


def test_legacy_scheduler_rework_followups_are_kept_but_never_shown_or_dispatched(tmp_path):
    state = tmp_path / 'legacy-chat'
    store = Store(state, Limits(), initialize=True)
    proj = tmp_path / 'p'
    proj.mkdir()
    ident = root_identity(proj)
    sid = store.create('w', ident, 'codex', 'r1', 'pol')['id']
    t1, _ = store.submit('w', sid, 's1', 0, 'task', ident, 'pol')
    with store.connect(write=True) as db:
        # A database written by the retired scheduler: a committed receipt that
        # scheduled one rework, its unlabelled queued rework and a labelled one.
        db.execute("UPDATE turns SET state='completed',cleanup='complete',dispatch='acknowledged',result=? WHERE id=?",
                   (json.dumps({'auto_rework': {'scheduled': True}}), t1['id']))
        db.execute('INSERT INTO followups(session,submission,origin_turn,text) VALUES(?,?,?,?)',
                   (sid, 'forge-rework-' + t1['id'], t1['id'], 'legacy rework prompt'))
        db.execute('INSERT INTO followups(session,submission,origin_turn,text,forge_options) VALUES(?,?,?,?,?)',
                   (sid, 'forge-rework-r-older', t1['id'], 'labelled rework prompt', json.dumps({'origin': 'forge'})))
    store.enqueue('w', sid, t1['id'], 'human-1', 'human follow-up')

    reopened = Store(state, Limits(), initialize=True)
    with reopened.connect() as db:
        rows = {row['submission']: json.loads(row['forge_options'])
                for row in db.execute('SELECT submission,forge_options FROM followups')}
    assert set(rows) == {'forge-rework-' + t1['id'], 'forge-rework-r-older', 'human-1'}
    assert rows['forge-rework-' + t1['id']]['origin'] == 'forge' and rows['forge-rework-' + t1['id']]['legacy'] is True
    queued = reopened.show('w', sid)['queued_messages']
    assert [item['submission'] for item in queued] == ['human-1']

    # Legacy rows neither block the human queue head nor get consumed with it.
    reopened.hold_queue(sid, 'paused')
    reopened.change_queue('w', sid, 'human-1', 'resume')
    revision = reopened.show('w', sid)['revision']
    turn, created = reopened.submit('w', sid, 'human-1', revision, 'human follow-up', ident, 'pol')
    assert created and turn['text'] == 'human follow-up'
    with reopened.connect() as db:
        left = {row[0] for row in db.execute('SELECT submission FROM followups')}
    assert left == {'forge-rework-' + t1['id'], 'forge-rework-r-older'}
    assert reopened.show('w', sid)['queued_messages'] == []


def test_defaults_off_and_partition_scope(tmp_path, monkeypatch):
    monkeypatch.setattr(
        'demiflow.workbench.conversations.policy.execution_facts',
        lambda _: dict(available=False, filesystem_enforcement='unverified', reason='fixture unavailable'),
    )
    root, path, value = configuration(tmp_path)
    value['mode'] = 'restricted'
    deployment = Deployment(value)
    assert not deployment.capabilities('wfixture', root)['start']
    assert deployment.capabilities('wfixture', root)['filesystem_enforcement'] == 'unverified'
    value['host_budget']['memory_bytes'] = 1
    with pytest.raises(ForgeError, match='partition'):
        Deployment({
            **value,
            'projects': {'wfixture': {k: v for k, v in value['projects']['wfixture'].items() if k != 'identity'}},
        })


def test_service_turn_idempotency_history_and_resume(tmp_path):
    root, path, _ = configuration(tmp_path)
    service = Service(path)
    try:
        session = service.create('wfixture', root, 'create-1', 'codex')
        sid = session['id']
        assert service.create('wfixture', root, 'create-1', 'codex')['id'] == sid
        assert not service.workers
        turn = service.start('wfixture', root, sid, 'send-1', 0, 'A small normal task')
        duplicate = service.start('wfixture', root, sid, 'send-1', 0, 'A small normal task')
        assert duplicate['id'] == turn['id']
        with pytest.raises(ForgeError, match='different text'):
            service.start('wfixture', root, sid, 'send-1', 0, 'different')
        done = wait_turn(service, turn['id'])
        assert done['state'] == 'completed', done
        assert done['delivery'] == 'acknowledged' and done['dispatch'] == 'acknowledged'
        page = service.store.events('wfixture', sid)
        assert [e['sequence'] for e in page['events']] == list(range(1, len(page['events']) + 1))
        assert any(e['type'] == 'message.completed' for e in page['events'])
        assert not service.store.events('wfixture', sid, page['next_sequence'])['events']
        next_turn = service.start('wfixture', root, sid, 'send-2', 1, 'Continue')
        assert wait_turn(service, next_turn['id'])['state'] == 'completed'
        assert (root / 'code.py').read_text() == '# initial dirty bytes\n'
    finally:
        service.close()


def test_input_identity_expiry_and_single_answer(tmp_path):
    root, path, _ = configuration(tmp_path)
    service = Service(path)
    try:
        sid = service.create('wfixture', root, 'c', 'codex')['id']
        tid = service.start('wfixture', root, sid, 's', 0, 'input')['id']
        wait_turn(service, tid, False)
        pending = service.store.pending(tid)[0]
        with pytest.raises(ForgeError):
            service.input('wfixture', root, sid, tid, pending['id'], 'wrong', {'q1': 'yes'})
        with pytest.raises(ForgeError):
            service.input('wfixture', root, sid, tid, pending['id'], pending['digest'], {})
        service.input('wfixture', root, sid, tid, pending['id'], pending['digest'], {'q1': 'yes'})
        with pytest.raises(ForgeError):
            service.input('wfixture', root, sid, tid, pending['id'], pending['digest'], {'q1': 'no'})
        assert wait_turn(service, tid)['state'] == 'completed'
    finally:
        service.close()


def test_cancel_detached_child_does_not_kill_sentinel(tmp_path):
    root, path, _ = configuration(tmp_path)
    service = Service(path)
    sentinel = subprocess.Popen([sys.executable, '-c', 'import time;time.sleep(60)'])
    try:
        sid = service.create('wfixture', root, 'c', 'codex')['id']
        tid = service.start('wfixture', root, sid, 's', 0, 'hang')['id']
        until = time.monotonic() + 10
        while service.store.turn(tid)['state'] != 'running' and time.monotonic() < until:
            time.sleep(.05)
        time.sleep(.2)
        process = json.loads(service.store.turn(tid)['process'])['supervisor']['pid']
        from demiflow.resources.process_observation import descendants
        children = set(descendants(process))
        assert len(children) >= 2
        stop = service.cancel('wfixture', root, sid, tid, 'stop')
        assert service.cancel('wfixture', root, sid, tid, 'stop-again')['stop_at'] == stop['stop_at']
        result = wait_turn(service, tid)
        assert result['state'] == 'cancelled' and result['cleanup'] == 'complete'
        assert sentinel.poll() is None
        assert not any(Path('/proc', str(p)).exists() for p in children)
    finally:
        service.close()
        sentinel.terminate()
        sentinel.wait()


def test_flood_and_connection_loss_leave_truthful_results(tmp_path):
    root, path, _ = configuration(tmp_path)
    service = Service(path)
    try:
        sid = service.create('wfixture', root, 'c', 'codex')['id']
        tid = service.start('wfixture', root, sid, 's', 0, 'flood')['id']
        result = wait_turn(service, tid)
        assert result['state'] == 'failed', result
        assert result['bytes'] < 400 * 1024
        tid = service.start('wfixture', root, sid, 's2', 1, 'disconnect')['id']
        result = wait_turn(service, tid)
        assert result['state'] == 'interrupted', result
        assert result['dispatch'] == 'acknowledged'
    finally:
        service.close()


def test_a_full_private_directory_ends_the_turn_naming_its_budget(tmp_path):
    root, path, config = configuration(tmp_path)
    config['limits'].update(provider_bytes=1024**2, private_total_bytes=128 * 1024**2)
    path.write_text(json.dumps(config))
    service = Service(path)
    try:
        sid = service.create('wfixture', root, 'c', 'codex')['id']
        tid = service.start('wfixture', root, sid, 's', 0, 'fill home')['id']
        result = wait_turn(service, tid)
        assert result['state'] == 'failed', result
        reason = json.loads(service.store.turn(tid)['result'])['reason']
        assert 'Provider private directory exceeded sampled budget' in reason
        assert 'MiB of 1 MiB, $TMPDIR included' in reason
    finally:
        service.close()


def test_thinking_beyond_the_turn_event_budget_completes_with_whole_blocks(tmp_path):
    root, path, _ = configuration(tmp_path)
    service = Service(path)
    try:
        sid = service.create('wfixture', root, 'c', 'codex')['id']
        tid = service.start('wfixture', root, sid, 's', 0, 'thinking flood')['id']
        result = wait_turn(service, tid)
        assert result['state'] == 'completed', result
        with service.store.connect() as db:
            events = [json.loads(body) for (body,) in db.execute(
                'SELECT body FROM events WHERE turn=? ORDER BY sequence', (tid,))]
        kinds = [event['type'] for event in events]
        assert kinds.count('stream.truncated') == 1 and result['events'] == len(events) <= 100 + 32
        completed = {event['data']['item_id']: event['data']['text'] for event in events if event['type'] == 'message.completed'}
        assert completed['reason:summary:0'] == ''.join(f'a{index};' for index in range(300))
        assert completed['reason:summary:1'] == ''.join(f'b{index};' for index in range(300))
        assert completed['answer'] == 'fixture answer <script>unsafe</script>'
    finally:
        service.close()


def test_json_depth_duplicate_and_capacity(tmp_path):
    for raw in [b'{"x":1,"x":2}', b'{"x":' + b'[' * 65 + b'0' + b']' * 65 + b'}']:
        with pytest.raises(ValueError):
            decode(raw)
    limits = Limits(sessions=1)
    store = Store(tmp_path / 'private', limits, initialize=True)
    root = tmp_path / 'root'
    root.mkdir()
    store.create('w', root_identity(root), 'codex', 'c', 'policy')
    with pytest.raises(ForgeError, match='count'):
        store.create('w', root_identity(root), 'codex', 'c2', 'policy')


def test_source_bytes_notebook_symlink_and_context_overflow(tmp_path):
    from demiflow.forge.runtime.context import assemble
    from demiflow.workbench.conversations.common import snapshot

    root, path, value = configuration(tmp_path)
    notebook = root / 'large.ipynb'
    notebook.write_text(json.dumps({'cells': [{'outputs': [{'text': 'x' * 200000}]}]}))
    before = notebook.read_bytes()
    first = snapshot(root, ['large.ipynb'])
    assert first['large.ipynb']['bytes'] == len(before) and notebook.read_bytes() == before
    with pytest.raises(ForgeError, match='byte budget'):
        snapshot(root, ['large.ipynb'], max_bytes=1024)
    (root / 'link').symlink_to(notebook)
    with pytest.raises(ForgeError, match='links'):
        snapshot(root, ['link'])
    with pytest.raises(ForgeError, match='context'):
        assemble(value['projects']['wfixture'], 'requirement', Limits(context_bytes=10))


def test_restart_unknown_and_root_replacement_preserve_lease(tmp_path):
    root, path, _ = configuration(tmp_path)
    service = Service(path)
    sid = service.create('wfixture', root, 'c', 'codex')['id']
    pending, _ = service.store.submit('wfixture', sid, 's', 0, 'not dispatched', root_identity(root), service.policy_hash)
    service.store.update(pending['id'], launch_phase='unknown')
    service.close()
    service = Service(path)
    try:
        recovered = service.recover('wfixture', root, sid, 1)
        assert recovered['recovery']['status'] == 'ownership_unknown'
        assert recovered['turn']['dispatch'] == 'not_sent'
        with pytest.raises(ForgeError, match='writer'):
            service.start('wfixture', root, sid, 's2', 1, 'continue')
        moved = root.with_name('old')
        root.rename(moved)
        root.mkdir()
        with pytest.raises(ForgeError, match='identity'):
            service.create('wfixture', root, 'c2', 'codex')
    finally:
        service.close()


def test_shared_json_primitive_preserves_row_client_budget_exception():
    from demiflow.agent_transport import encode, strict_json
    from demiflow.operator_llm.codex_agent import _encode, _strict_json
    from demiflow.operator_llm.errors import PromptBudgetExceededError

    payload = {'text': '\\"中文', 'items': [1, None, True]}
    assert _encode(payload, 1024) == encode(payload, 1024)
    assert _strict_json(encode(payload, 1024)) == strict_json(encode(payload, 1024))
    with pytest.raises(PromptBudgetExceededError):
        _encode(payload, 1)
    with pytest.raises(ValueError):
        encode(payload, 1)


def test_overlap_and_two_project_total_capacity(tmp_path):
    root, path, value = configuration(tmp_path)
    other = tmp_path / 'other'
    other.mkdir()
    (other / 'AGENTS.md').write_text('other')
    (other / 'code.py').write_text('# other')
    value['projects']['other'] = dict(value['projects']['wfixture'], root=str(other))
    value['projects']['alias'] = dict(value['projects']['wfixture'])
    path.write_text(json.dumps(value))
    service = Service(path)
    try:
        a = service.create('wfixture', root, 'a', 'codex')['id']
        b = service.create('other', other, 'b', 'codex')['id']
        alias = service.create('alias', root, 'c', 'codex')['id']
        t = service.start('wfixture', root, a, 's', 0, 'hang')
        with pytest.raises(ForgeError, match='writer'):
            service.start('alias', root, alias, 's', 0, 'normal')
        other_turn = service.start('other', other, b, 's', 0, 'hang')
        assert len(service.workers) == 2
        service.cancel('wfixture', root, a, t['id'], 'stop')
        assert wait_turn(service, t['id'])['cleanup'] == 'complete'
        assert service.store.turn(other_turn['id'])['cleanup'] != 'complete'
        service.cancel('other', other, b, other_turn['id'], 'stop')
        assert wait_turn(service, other_turn['id'])['cleanup'] == 'complete'
    finally:
        service.close()


def test_disk_admission_preserves_source_and_cleanup_reservation(tmp_path, monkeypatch):
    from types import SimpleNamespace

    root, path, _ = configuration(tmp_path)
    service = Service(path)
    try:
        sid = service.create('wfixture', root, 'c', 'codex')['id']
        monkeypatch.setattr(os, 'statvfs', lambda _: SimpleNamespace(f_bavail=0, f_frsize=4096))
        with pytest.raises(ForgeError, match='free space'):
            service.start('wfixture', root, sid, 's', 0, 'normal')
        assert not service.workers and service.store.show('wfixture', sid)['turn'] is None
        assert (service.root / 'control.reserve').stat().st_size == service.deployment.limits.control_reserve
        assert (root / 'code.py').read_text() == '# initial dirty bytes\n'
    finally:
        service.close()


def test_bounded_diff_and_wide_file_hash_preservation(tmp_path):
    from demiflow.forge.source_snapshot import capture, differences

    root = tmp_path / 'project'
    root.mkdir()
    (root / 'source.py').write_text('value = 1\n')
    (root / 'wide.json').write_text('x' * 20000)
    before = capture(root, ['source.py', 'wide.json'])
    assert before['wide.json']['preview_unavailable'] == 'preview_byte_budget'
    (root / 'source.py').write_text('value = 2\n')
    (root / 'wide.json').write_text('y' * 20000)
    diff = list(differences(before, capture(root, ['source.py', 'wide.json']), ['source.py']))
    assert '+value = 2' in diff[0]['diff']
    assert not diff[1]['within_scope'] and diff[1]['diff_unavailable']
    assert diff[1]['before']['sha256'] != diff[1]['after']['sha256']


def test_parent_exit_drains_only_owned_development_unit(tmp_path):
    root, path, _ = configuration(tmp_path)
    marker = tmp_path / 'started.json'
    script = tmp_path / 'service_parent.py'
    script.write_text('''import json,sys,time
from pathlib import Path
sys.path.insert(0,sys.argv[3])
sys.path.insert(0,str(Path(sys.argv[3])/'tests'))
import test_forge_development_chat
from demiflow.workbench.conversations.service import Service
service=Service(sys.argv[1]);root=Path(service.deployment.projects['wfixture']['root'])
sid=service.create('wfixture',root,'c','codex')['id']
tid=service.start('wfixture',root,sid,'s',0,'hang')['id']
while service.store.turn(tid)['state']!='running':time.sleep(.05)
time.sleep(.2)
Path(sys.argv[2]).write_text(json.dumps({'sid':sid,'tid':tid}))
time.sleep(60)
''')
    parent = subprocess.Popen([sys.executable, '-B', str(script), str(path), str(marker), str(Path(__file__).resolve().parents[1])])
    sentinel = subprocess.Popen([sys.executable, '-c', 'import time;time.sleep(60)'])
    fw_key = None
    try:
        deadline = time.monotonic() + 10
        while not marker.exists() and time.monotonic() < deadline:
            time.sleep(.05)
        ids = json.loads(marker.read_text())
        store = Store(tmp_path / 'state', Limits())
        proc_meta = json.loads(store.turn(ids['tid'])['process'])
        fw_key = proc_meta.get('forge_writer')
        identity = proc_meta['supervisor']
        from demiflow.resources.process_observation import descendants
        children = set(descendants(identity['pid'], include_owner=True))
        assert len(children) >= 2
        parent.kill()
        parent.wait()
        deadline = time.monotonic() + 10
        while any(Path('/proc', str(pid)).exists() for pid in children) and time.monotonic() < deadline:
            time.sleep(.05)
        assert sentinel.poll() is None
        assert not any(Path('/proc', str(pid)).exists() for pid in children)
        reopened = Service(path)
        try:
            assert reopened.store.turn(ids['tid'])['state'] == 'interrupted'
        finally:
            reopened.close()
    finally:
        if parent.poll() is None:
            parent.kill()
            parent.wait()
        if fw_key:
            from demiflow.forge.development.state import retire_writer
            retire_writer(fw_key, terminal=True, cleanup='complete')
        sentinel.terminate()
        sentinel.wait()


def test_steering_is_offered_only_by_clients_that_take_messages_into_a_running_turn(tmp_path):
    root, path, value = configuration(tmp_path)
    codex = Service(path)
    try:
        assert [(p['id'], p['steering']) for p in codex.capabilities('wfixture', root)['providers']] == [('codex', 'supported')]
    finally:
        codex.close()
    fixture = Path(__file__).with_name('devchat_fake_acp.py')
    executable = tmp_path / 'fake-acp'
    executable.write_text('#!' + sys.executable + '\nimport runpy\nrunpy.run_path(' + repr(str(fixture)) + ',run_name="__main__")\n')
    executable.chmod(0o700)
    value['providers'] = {'deepseek': dict(executable=str(executable), version='0.2.1-rc.2', model='fixture')}
    path.write_text(json.dumps(value))
    service = Service(path)
    original = service.capabilities

    def fixture_capabilities(*args):
        caps = original(*args)
        caps['providers'][0]['available'] = True
        return caps

    service.capabilities = fixture_capabilities
    try:
        assert [(p['id'], p['steering']) for p in service.capabilities('wfixture', root)['providers']] == [
            ('deepseek', 'unsupported')]
        sid = service.create('wfixture', root, 'acp', 'deepseek')['id']
        tid = service.start('wfixture', root, sid, 'hold', 0, 'public process fixture')['id']
        until = time.monotonic() + 15
        while service.store.turn(tid)['state'] != 'running' and time.monotonic() < until:
            time.sleep(.05)
        with pytest.raises(ForgeError, match='不支持在本轮中插话'):
            service.steer('wfixture', root, sid, tid, 'steer-1', '先看输入表')
        assert not service.store.turn(tid)['has_steer']
        assert not [e for e in service.store.events('wfixture', sid)['events'] if e['type'] == 'message.steer']
        (root / 'release-process').touch()
        assert wait_turn(service, tid)['state'] == 'completed'
    finally:
        service.close()


def test_acp_close_failure_still_drains_detached_descendants(tmp_path):
    root, path, value = configuration(tmp_path)
    fixture = Path(__file__).with_name('devchat_fake_acp.py')
    executable = tmp_path / 'fake-acp'
    executable.write_text('#!' + sys.executable + '\nimport runpy\nrunpy.run_path(' + repr(str(fixture)) + ',run_name="__main__")\n')
    executable.chmod(0o700)
    value['providers'] = {'deepseek': dict(executable=str(executable), version='0.2.1-rc.2', model='fixture')}
    path.write_text(json.dumps(value))
    service = Service(path)
    original = service.capabilities

    def fixture_capabilities(*args):
        caps = original(*args)
        caps['providers'][0]['available'] = True
        return caps

    service.capabilities = fixture_capabilities
    sentinel = subprocess.Popen([sys.executable, '-c', 'import time;time.sleep(60)'])
    try:
        sid = service.create('wfixture', root, 'acp', 'deepseek')['id']
        tid = service.start('wfixture', root, sid, 'close-failure', 0, 'Complete then reject close')['id']
        done = wait_turn(service, tid)
        # The session, with the descendant it detached, is parked for the next turn.
        assert done['cleanup'] == 'active', done
        assert done['state'] == 'completed', done
        assert sentinel.poll() is None
        assert service.recover('wfixture', root, sid, 1)['recovery']['can_continue']
        service.warm_pool.close_idle()
        assert service.store.turn(tid)['cleanup'] == 'complete'
        assert sentinel.poll() is None
    finally:
        service.close()
        sentinel.terminate()
        sentinel.wait(timeout=5)


def test_persistent_metadata_and_input_answers_are_charged(tmp_path):
    root, path, value = configuration(tmp_path)
    service = Service(path)
    try:
        sid = service.create('wfixture', root, 'metadata', 'codex')['id']
        tid = service.start('wfixture', root, sid, 'first', 0, 'input')['id']
        wait_turn(service, tid, False)
        pending = service.store.pending(tid)[0]
        service.input('wfixture', root, sid, tid, pending['id'], pending['digest'], {'q1': 'a' * 8192})
        wait_turn(service, tid)
        store = service.store
        with store.connect() as db:
            t = dict(db.execute('SELECT * FROM turns WHERE id=?', (tid,)).fetchone())
            p = dict(db.execute('SELECT * FROM pending WHERE turn=?', (tid,)).fetchone())
            expected = sum(len((t[k] or '').encode()) for k in ('text', 'context', 'baseline', 'process', 'result'))
            expected += len(p['request'].encode()) + len(p['answer'].encode())
        assert store.session(sid)['metadata_bytes'] == expected
        store.update(tid, context='x' * 800000)
        assert store.session(sid)['metadata_bytes'] == expected - len(t['context'].encode()) + 800000
        from dataclasses import replace
        reserve = store.turn(tid)['reserve']
        store.limits = replace(store.limits, session_bytes=reserve + store.session(sid)['bytes'] + 1000)
        with pytest.raises(ForgeError, match='history byte'):
            store.submit('wfixture', sid, 'second', 1, 'next', root_identity(root), service.policy_hash)
        assert store.turn(tid)['context'] == 'x' * 800000
    finally:
        service.close()


def test_sqlite_full_uses_reserve_and_keeps_committed_history(tmp_path):
    limits = Limits(database_bytes=128 * 1024, control_reserve=4096)
    store = Store(tmp_path / 'private-full', limits, initialize=True)
    root = tmp_path / 'root-full'
    root.mkdir()
    sid = store.create('w', root_identity(root), 'codex', 'c', 'p')['id']
    turn, _ = store.submit('w', sid, 's', 0, 'retained requirement', root_identity(root), 'p')
    with pytest.raises(ForgeError, match='database unavailable'):
        store.update(turn['id'], context='x' * 800000)
    assert (store.root / 'storage-pressure').exists()
    assert not (store.root / 'control.reserve').exists()
    assert store.turn(turn['id'])['text'] == 'retained requirement'
    assert store.turn(turn['id'])['context'] is None
    assert store.cancel('w', sid, turn['id'])['state'] == 'stopping'


def test_close_uses_liveness_pipe_when_cancel_storage_fails(tmp_path, monkeypatch):
    root, path, value = configuration(tmp_path)
    service = Service(path)
    sid = service.create('wfixture', root, 'close-storage', 'codex')['id']
    tid = service.start('wfixture', root, sid, 'first', 0, 'hang')['id']
    until = time.monotonic() + 10
    while service.store.turn(tid)['state'] != 'running' and time.monotonic() < until:
        time.sleep(.05)
    monkeypatch.setattr(service.store, 'cancel', lambda *a: (_ for _ in ()).throw(OSError('injected control write failure')))
    service.close()
    done = service.store.turn(tid)
    assert done['state'] == 'cancelled' and done['cleanup'] == 'complete', done


def test_close_releases_service_lock_after_cleanup_read_failure(tmp_path, monkeypatch):
    root, path, value = configuration(tmp_path)
    service = Service(path)
    sid = service.create('wfixture', root, 'close-read', 'codex')['id']
    tid = service.start('wfixture', root, sid, 'first', 0, 'hang')['id']
    until = time.monotonic() + 10
    while service.store.turn(tid)['state'] != 'running' and time.monotonic() < until:
        time.sleep(.05)
    monkeypatch.setattr(service.store, 'turn', lambda *a: (_ for _ in ()).throw(OSError('injected control read failure')))
    with pytest.raises(ForgeError, match='final cleanup state'):
        service.close()
    replacement = Service(path)
    try:
        assert replacement.store.turn(tid)['cleanup'] == 'complete'
        assert replacement.recover('wfixture', root, sid, 1)['recovery']['can_continue']
    finally:
        replacement.close()


def test_private_disk_counts_allocated_blocks_and_policy_history_is_bounded(tmp_path):
    from demiflow.workbench.conversations.common import directory_bytes
    import fcntl

    private = tmp_path / 'private-blocks'
    private.mkdir()
    for i in range(10):
        (private / str(i)).write_bytes(b'x')
    expected = sum(max(p.stat().st_size, p.stat().st_blocks * 512) for p in [private, *private.iterdir()])
    assert directory_bytes(private) == expected and expected > 10
    root, path, value = configuration(tmp_path)
    state = Path(value['state_root'])
    state.mkdir(mode=0o700)
    for i in range(32):
        (state / (str(i) + '.json')).write_text('{}')
    with pytest.raises(ForgeError, match='policy history is full'):
        Service(path)
    fd = os.open(state / 'service.lock', os.O_RDWR)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    finally:
        os.close(fd)


@pytest.mark.parametrize('removed', ['root', 'directory', 'file'])
def test_private_state_sampling_tolerates_owned_cleanup_without_losing_retained_bytes(tmp_path, monkeypatch, removed):
    """Review profile cleanup can overlap the supervisor's disk observation."""
    from contextlib import contextmanager
    import shutil
    from demiflow.workbench.conversations import common

    home = tmp_path / 'profile'
    home.mkdir()
    retained = home / 'retained'
    retained.write_bytes(b'x' * 65536)
    disappearing = home / 'storages'
    disappearing.mkdir()
    (disappearing / 'entry').write_bytes(b'ephemeral')
    original = common.os.scandir
    if removed == 'root':
        shutil.rmtree(home)
        assert common.directory_bytes(home) == 0
        return

    @contextmanager
    def scan(path):
        with original(path) as rows:
            def entries():
                for row in rows:
                    if removed == 'file' and Path(row.path) == disappearing / 'entry':
                        Path(row.path).unlink()
                    yield row
            yield entries()

    def eager_scan(path):
        if removed == 'directory' and Path(path) == disappearing:
            (disappearing / 'entry').unlink()
            disappearing.rmdir()
            return original(path)
        return scan(path)

    monkeypatch.setattr(common.os, 'scandir', eager_scan)
    assert common.directory_bytes(home) >= retained.stat().st_size
    assert retained.read_bytes() == b'x' * 65536


def test_private_directory_bytes_respects_caller_deadline_past_two_seconds(tmp_path, monkeypatch):
    from demiflow.workbench.conversations import common

    home = tmp_path / 'session-a'
    home.mkdir()
    (home / 'f1').write_bytes(b'abc')
    (home / 'f2').write_bytes(b'def')
    ticks = iter([100.0, 100.0, 103.5, 103.5, 103.5, 103.5, 103.5, 103.5])
    monkeypatch.setattr(common.time, 'monotonic', lambda: next(ticks, 103.5))
    size = common.directory_bytes(home, deadline=115.0)
    assert size >= 6


def test_private_state_links_that_stay_inside_are_counted_and_escapes_rejected(tmp_path):
    """pytest under TMPDIR (= the provider HOME) leaves `*current` links; one such link blocked every turn."""
    from demiflow.workbench.conversations.common import directory_bytes, private_directory_bytes

    state = tmp_path / 'state'
    session = state / 'session-a'
    runs = session / 'provider' / 'pytest-of-agent'
    (runs / 'pytest-0' / 'test_case0').mkdir(parents=True)
    (runs / 'pytest-current').symlink_to(runs / 'pytest-0', target_is_directory=True)
    (runs / 'pytest-0' / 'test_casecurrent').symlink_to('test_case0', target_is_directory=True)
    (state / 'session-b').mkdir()
    sizes = private_directory_bytes(state, entries=8)
    assert set(sizes) == {'session-a', 'session-b'} and sizes['session-a'] > 0
    outside = tmp_path / 'outside'
    outside.mkdir()
    for target in (outside, state / 'session-b', '../../../../outside'):
        link = runs / 'escape'
        link.symlink_to(target, target_is_directory=True)
        with pytest.raises(ForgeError, match='Unexpected link in private provider state: provider/pytest-of-agent/escape'):
            directory_bytes(session)
        link.unlink()


def test_automatic_grant_observes_and_reviews_edits_to_existing_root_files(tmp_path):
    """The automatic grant writes anywhere in the project root, so existing top-level files are observed."""
    from demiflow.workbench.conversations.global_settings import GlobalSettings

    root, path, _ = configuration(tmp_path)
    auto = tmp_path / 'auto'
    auto.mkdir()
    (auto / 'execute.py').write_text('print("original")\n')
    service = Service(path)
    inventory = {'projects': {'wfixture': {'root': str(root)}, 'wauto': {'root': str(auto)}}}
    settings = GlobalSettings(service, lambda: inventory)
    service.settings = settings
    try:
        settings.save(dict(expected=settings.public()['revision'], provider='codex', model='fixture-global', effort='high',
                           authentication='api_key', base_url='https://example.invalid/v1', api_key='fixture-private-key'))
        # The grant probes fixed names only; execute.py is not on its list.
        assert 'execute.py' not in service.project('wauto', auto)['watch']
        sid = service.create_project('wauto', auto, 'auto', 'codex')['id']
        tid = service.start('wauto', auto, sid, 'edit', 0, 'edit existing root file fixture', auto_review=True)['id']
        done = wait_turn(service, tid)
        events, after = [], 0
        while True:
            page = service.store.events('wauto', sid, after=after)
            events += page['events']
            if page['next_sequence'] == page['last_sequence']:
                break
            after = page['next_sequence']
        observed = [item for event in events if event['type'] == 'change.observed' for item in event['data']['files']]
        assert [(item['path'], item['within_scope']) for item in observed] == [('execute.py', True)], observed
        assert done['state'] == 'completed', done['result']
        # The observed edit reaches the independent review, which records its report.
        assert {'review.started', 'review.completed'} <= {event['type'] for event in events}
        assert 'pipeline_review' in json.loads(done['result'])
        assert (auto / 'execute.py').read_text() == 'print("edited")\n'
    finally:
        service.close()


def test_restart_records_unknown_cleanup_for_sessions_parked_by_a_dead_host(tmp_path):
    root, path, _ = configuration(tmp_path)
    service = Service(path)
    sid = service.create('wfixture', root, 'parked', 'codex')['id']
    turn, _ = service.store.submit('wfixture', sid, 's', 0, 'normal', root_identity(root), service.policy_hash)
    service.store.update(turn['id'], launch_phase='claimed')
    # The host parked this turn's live session and then died without closing it.
    service.store.finish_provider(turn['id'], state='completed', cleanup='active', result=dict(cleanup='active'))
    service.close()
    service = Service(path)
    try:
        saved = service.store.turn(turn['id'])
        assert saved['state'] == 'completed' and saved['cleanup'] == 'unknown'
        assert json.loads(saved['result'])['cleanup'] == 'unknown'
        assert not service.recover('wfixture', root, sid, 1)['recovery']['can_continue']
        with pytest.raises(ForgeError, match='writer'):
            service.start('wfixture', root, sid, 'next', 1, 'normal')
    finally:
        service.close()
