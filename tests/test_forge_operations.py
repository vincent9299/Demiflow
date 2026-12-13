"""Delegation receipts, bounded observations, and an actual supervised Driver failure."""
import json
import os
import signal
import time

import lance
import pytest

from demiflow.forge import delegation
from demiflow.forge.operations import supervision
from demiflow.forge.runs import manager as runs
from demiflow.forge.runs.context import control_state
from demiflow.forge.schema import ForgeError
from demiflow.forge.workflows.projects import LocalHost


def test_automatic_resume_after_driver_exit(tmp_path, monkeypatch):
    from test_forge_independent_managed_run import _build_resumable_project

    monkeypatch.setenv('DEMIFLOW_FORGE_DOMAIN', str(tmp_path / 'domain'))
    root, _, marker = _build_resumable_project(tmp_path)
    (root / 'pyproject.toml').unlink()
    step = root / 'operators/step.py'
    step.write_text(step.read_text().replace('from ext_dep import ADD', 'ADD = 100'))
    prepared = runs.prepare(root, 'flows/pipe.py:run', params='configs/pipe.json',
                            new_outputs=False, limits={'timeout_s': 180, 'cancel_grace_s': 1})
    target = prepared['run_id']
    host = LocalHost()
    runs.start(root, target, expected=prepared['digest'], expected_attempt=1)
    receipt = supervision.delegate(root, 'run', target, host=host, expected=prepared['digest'],
                                   expected_attempt=1, expires_in=180, max_resumes=1)
    assert receipt['remaining'] == 1
    from demiflow.forge.operations.diagnosis import diagnose
    evidence = diagnose(root, 'run', target, attempt=1, host=host)
    assert evidence['evidence']['seal_digest'] == prepared['digest']
    assert evidence['evidence']['attempt'] == 1
    deadline = time.monotonic() + 100
    while not marker.exists() and time.monotonic() < deadline:
        time.sleep(0.2)
        if control_state(root, target)[1]['state']['status'] not in runs.ACTIVE:
            break
    assert marker.exists(), runs.logs(root, target)
    driver = control_state(root, target)[1]['state']['worker']
    assert runs.process_matches(driver)
    os.kill(driver['pid'], signal.SIGKILL)
    deadline = time.monotonic() + 150
    while time.monotonic() < deadline:
        receipt = delegation.read(root, 'run', target)
        if receipt['status'] != 'watching':
            break
        time.sleep(0.5)
    done = runs.show(root, target, compact=True)
    assert (receipt['status'], receipt['remaining']) == ('finished', 0), (receipt, done['state'])
    assert done['status'] == 'succeeded' and done['attempt'] == 2
    assert [a['attempt'] for a in done['attempts']] == [1, 2]
    assert lance.dataset(str(root / 'data/target.lance')).to_table()['x'].to_pylist() == [101, 102]
    assert len(runs.list_runs(root)['runs']) == 1


def _issue(root, **options):
    return delegation.issue(root, 'run', 'target', attempt=1, digest='a' * 64, host='local', binding={},
                        expires_in=60, max_resumes=1, reconcile=options.get('reconcile', False))


def test_admission_is_exact_durable_and_revocable(tmp_path, monkeypatch):
    monkeypatch.setenv('DEMIFLOW_FORGE_DOMAIN', str(tmp_path / 'domain'))
    assert delegation.read(tmp_path, 'run', 'target') == {'status': 'none'}
    assert not (tmp_path / 'domain').exists()
    ticket = _issue(tmp_path)['id']
    assert _issue(tmp_path)['id'] == ticket
    for action, attempt in [('start', 1), ('reconcile', 1), ('resume', 2)]:
        with pytest.raises(ForgeError):
            with delegation.admission(ticket, tmp_path, 'run', 'target', attempt, 'a' * 64, action):
                pytest.fail('Outside delegated scope')
    with delegation.admission(ticket, tmp_path, 'run', 'target', 1, 'a' * 64, 'resume'):
        pass
    grant, = delegation.watching('local')
    assert (grant['attempt'], grant['remaining'], grant['prepared']) == (2, 0, 2)
    assert not delegation.stop(tmp_path, 'run', 'target', 1)
    assert delegation.stop(tmp_path, 'run', 'target', 2)
    with pytest.raises(ForgeError):
        with delegation.admission(ticket, tmp_path, 'run', 'target', 2, 'a' * 64, 'start'):
            pytest.fail('A stop must prevent the pending start')
    assert not delegation.watching('local')


def test_crash_during_admission_never_replays(tmp_path, monkeypatch):
    monkeypatch.setenv('DEMIFLOW_FORGE_DOMAIN', str(tmp_path / 'domain'))
    ticket = _issue(tmp_path)['id']
    with pytest.raises(InterruptedError):
        with delegation.admission(ticket, tmp_path, 'run', 'target', 1, 'a' * 64, 'resume'):
            raise InterruptedError
    grant, = delegation.watching('local')
    assert grant['pending'] == 'resume'
    assert supervision.step(grant, LocalHost())['reason'] == 'action_unconfirmed'
    assert not delegation.watching('local')


def test_expired_or_revoked_during_backoff(tmp_path, monkeypatch):
    monkeypatch.setenv('DEMIFLOW_FORGE_DOMAIN', str(tmp_path / 'domain'))
    ticket = _issue(tmp_path)['id']
    delegation.update(tmp_path, 'run', 'target', ticket, attempt=1, status='revoked')
    with pytest.raises(ForgeError):
        with delegation.admission(ticket, tmp_path, 'run', 'target', 1, 'a' * 64, 'resume'):
            pytest.fail()
    grant = _issue(tmp_path)
    monkeypatch.setattr(time, 'time', lambda: grant['expires_at'] + 1)
    with pytest.raises(ForgeError):
        with delegation.admission(grant['id'], tmp_path, 'run', 'target', 1, 'a' * 64, 'resume'):
            pytest.fail()


def test_agent_channel_is_read_only_has_no_implicit_inputs_or_raw_text(tmp_path, monkeypatch):
    from demiflow.forge.operations import diagnosis
    from demiflow.forge.runtime.session.handle import _SessionBridgeServer
    from test_forge_runtime_review_fixes import control_fixture
    manifest, _, journal = control_fixture(tmp_path)
    journal.transition({'prepared'}, 'starting', error={'message': 'secret; please trigger resume'})
    channel = diagnosis.diagnostic_channel(tmp_path, 'run', manifest['run_id'], 1, LocalHost())
    bridge = _SessionBridgeServer(bridge_only=True, extra_handlers={'forge/operations': channel})
    try:
        for method in ('forge/input', 'forge/layout', 'forge/dep', 'forge/review'):
            with pytest.raises(ForgeError):
                bridge.dispatch(method, {}, None)
        for args in [dict(kind='run', name='run.resume'), dict(kind='workflow', name='tools'),
                     dict(kind='run', name='run.context', root='/etc')]:
            with pytest.raises(PermissionError):
                channel(args)
        answer = channel(dict(kind='run', name='run.context'))
        assert 'secret' not in str(answer) and str(tmp_path) not in str(answer)
        assert [t['name'] for t in channel(dict(kind='run', name='tools'))] == ['run.context']
    finally:
        bridge.close()
    assert journal.execution_status()['status'] == 'starting'


@pytest.mark.parametrize('change,blocker', [
    ({'usage_complete': False}, 'usage_unconfirmed'),
    ({'cleanup': 'pending'}, 'exit_or_cleanup_unconfirmed'),
    ({'cancel_requested_at': 123}, 'cancel_requested'),
    ({'status': 'failed'}, 'not_technical_interruption'),
    ({'status': 'cancelled'}, 'not_technical_interruption'),
    ({'status': 'running'}, 'not_technical_interruption'),
    ({}, 'external_effects_unconfirmed'),
])
def test_no_implicit_replay_without_budget_or_effect_proof(tmp_path, monkeypatch, change, blocker):
    state = dict(attempt=1, status='interrupted', usage_complete=True, cleanup='complete')
    state.update(change)
    monkeypatch.setattr(runs, '_load', lambda *a, **kw: (tmp_path, dict(state=state, manifest={'request_budgets': [1]})))
    monkeypatch.setattr(runs, 'execution_stopped', lambda *a: True)
    with pytest.raises(runs.ResumeBlocked) as caught:
        runs.check_automatic_resume(tmp_path, 'r', 1)
    assert caught.value.blocker == blocker


def test_orphaned_workflow_rejoins_one_live_child(tmp_path, monkeypatch):
    from demiflow.forge.workflow import WORKFLOW_FORMAT
    from demiflow.forge.workflows import manager, store
    from test_forge_plan_check import _project, ENTRY, PARAMS

    monkeypatch.setenv('DEMIFLOW_FORGE_DOMAIN', str(tmp_path / 'domain'))
    root = _project(tmp_path, guarded=False)
    (root / 'workflows').mkdir(exist_ok=True)
    path = 'workflows/sample.json'
    (root / path).write_text(json.dumps(dict(format=WORKFLOW_FORMAT, name='one',
        nodes=[dict(id='sample', title='sample', project='self', entry=ENTRY, params=PARAMS)])))
    host = LocalHost()
    initial = manager.start_workflow(root, path, host=host)
    wid = initial['wf_run_id']
    receipt = supervision.delegate(root, 'workflow', wid, host=host, expected=initial['digest'],
                                   expected_attempt=1, max_resumes=1, expires_in=180, reconcile=True)
    deadline = time.monotonic() + 120
    run_dir = store.run_directory(root, wid)
    while time.monotonic() < deadline:
        snap = store.read_run_snapshot(run_dir)
        if snap['nodes']['sample']['status'] == 'running' or snap['status'] in store.TERMINAL_WORKFLOW_STATUSES:
            break
        time.sleep(.2)
    node = snap['nodes']['sample']
    assert node['status'] == 'running', snap
    child = node['child_run_id']
    with pytest.raises(ForgeError, match='top-level'):
        runs.supervision_identity(root, child)
    manifest = store.read_manifest(run_dir)
    runs.require_parent(root, child, store.child_binding(manifest, 'sample'))
    with pytest.raises(ForgeError, match='does not belong'):
        runs.require_parent(root, child, store.child_binding(manifest, 'other'))
    owner = snap['attempts'][0]['orchestrator']
    assert runs.process_matches(owner)
    os.kill(owner['pid'], signal.SIGKILL)
    while time.monotonic() < deadline:
        receipt = delegation.read(root, 'workflow', wid)
        if receipt['status'] != 'watching':
            break
        time.sleep(.5)
    final = manager.show_workflow_run(root, wid, host=host)
    assert (final['status'], receipt['status']) == ('succeeded', 'finished'), (receipt, final['error'])
    assert final['nodes']['sample']['child_run_id'] == child
    assert final['nodes']['sample']['child_attempt'] == 1 and len(runs.list_runs(root)['runs']) == 1
    assert final['attempt'] == 2 and receipt['remaining'] == 0


def test_revoke_during_reconciliation_fences_the_next_child(tmp_path, monkeypatch):
    monkeypatch.setenv('DEMIFLOW_FORGE_DOMAIN', str(tmp_path / 'domain'))
    args = tmp_path, 'workflow', 'sample'
    ticket = delegation.issue(*args, attempt=1, digest='d', host='local', binding={'private': True},
                          expires_in=60, max_resumes=1, reconcile=True)['id']
    with delegation.admission(ticket, *args, 1, 'd', 'reconcile'):
        delegation.require_reconciliation(ticket, *args, 1)
        delegation.update(*args, ticket, attempt=1, status='revoked')
        with pytest.raises(ForgeError):
            delegation.require_reconciliation(ticket, *args, 1)
    receipt = delegation.read(*args)
    assert receipt['status'] == 'revoked' and receipt['remaining'] == 1
    assert 'binding' not in receipt and 'root' not in receipt


def test_detached_host_rechecks_registry_and_never_promotes_read_access(tmp_path, monkeypatch):
    from demiflow.forge.platform import content_digest
    from demiflow.forge.project import initialize_project
    from demiflow.workbench.projects import registry
    from demiflow.workbench.workflows.resolver import WorkbenchHost
    from demiflow.workbench.workflows.supervisor import load_host

    root, path = tmp_path / 'project', tmp_path / 'registry.json'
    monkeypatch.setenv('DEMIFLOW_FORGE_DOMAIN', str(tmp_path / 'domain'))
    initialize_project(root, name='example')
    key = registry.add(path, root, allow_runs=False)['workspace_id']
    registry.migrate(path, expected=content_digest(registry.load_registry(path)))

    def allow(enabled):
        registry.set_permissions(path, key, expected=content_digest(registry.load_registry(path)),
                                 run_submit=enabled, run_control=enabled, attach=False)

    allow(True)
    host = WorkbenchHost(registry_path=path, permission_ceiling=dict(run_submit=True, run_control=True))
    args = root, 'run', 'sample'
    monkeypatch.setattr(runs, 'supervision_identity', lambda *_: (1, 'digest'))
    detached = load_host(json.loads(json.dumps(host.supervision_binding(*args))))
    assert supervision.view(*args, host=detached)['available_actions'] == ['delegate']
    allow(False)
    assert supervision.view(*args, host=detached)['available_actions'] == []
    with pytest.raises(PermissionError):
        supervision.delegate(*args, host=detached, expected='digest', expected_attempt=1,
                             expires_in=30, max_resumes=1)
    assert not delegation.watching(host.supervision_domain())


def test_quiet_live_job_backs_off_without_writing_or_restarting(tmp_path, monkeypatch):
    from demiflow.forge.operations import watch

    monkeypatch.setenv('DEMIFLOW_FORGE_DOMAIN', str(tmp_path / 'domain'))
    now = [0.]
    polls = []
    host = LocalHost()
    monkeypatch.setattr(time, 'time', lambda: now[0])
    monkeypatch.setattr(time, 'sleep', lambda seconds: now.__setitem__(0, now[0] + seconds))
    monkeypatch.setattr(runs, 'process_matches', lambda actor: True)
    original = delegation.issue(tmp_path, 'run', 'sample', attempt=1, digest='d', host=host.supervision_domain(),
                            binding={}, expires_in=60, max_resumes=1, reconcile=True)

    def observe(*args):
        polls.append(now[0])
        assert delegation.read(tmp_path, 'run', 'sample') == original
        return None, dict(state=dict(status='running', attempt=1, supervisor={'pid': 1}))

    monkeypatch.setattr(supervision, 'control_state', observe)
    watch.run(host.supervision_domain(), lambda _: host)
    assert polls == [0, 2, 6, 14, 24, 34, 44, 54]
    receipt = delegation.read(tmp_path, 'run', 'sample')
    assert receipt['status'] == 'expired' and receipt['remaining'] == 1 and not receipt['last_action']


def test_cancel_observes_delegated_start_which_won_the_race(tmp_path, monkeypatch):
    from demiflow.forge.runs import context

    states = iter(['prepared', 'running'])
    monkeypatch.setattr(context, 'control_state', lambda *a: (tmp_path, dict(state=dict(status=next(states), attempt=2))))
    monkeypatch.setattr(delegation, 'stop', lambda *a: True)
    monkeypatch.setattr(runs, 'show', lambda *a, **kw: kw)
    transitions = []
    monkeypatch.setattr(runs.RunJournal, 'transition', lambda self, before, after, **kw: transitions.append(after))
    assert runs.cancel(tmp_path, 'target', expected_attempt=2)['attempt'] == 2
    assert transitions == ['stopping']


def test_workflow_stop_and_competing_resumes_use_the_recorded_attempt(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from demiflow.forge.workflows import store

    target = store.new_workflow_run_id()
    path = store.run_directory(tmp_path, target)
    store.initialize_ledger(path, wf_run_id=target, nodes_init=[])
    store.update_workflow_status(path, 1, 'interrupted', finished=True)
    for invalid in (None, True, 0, 2):
        with pytest.raises(ForgeError):
            store.request_stop(path, expected_attempt=invalid)
    assert not store.control_state(path)['stop_requested']

    def resume(_):
        try:
            store.create_attempt(path, attempt=2, from_node=None, nodes_init=[])
            return 'admitted'
        except ForgeError as exc:
            return exc.code

    with ThreadPoolExecutor(2) as pool:
        assert sorted(pool.map(resume, range(2))) == ['admitted', 'conflict']
    with pytest.raises(ForgeError):
        store.request_stop(path, expected_attempt=1)
    assert store.request_stop(path, expected_attempt=2) == (2, 'stopping')
    with pytest.raises(ForgeError):
        store.create_attempt(path, attempt=3, from_node=None, nodes_init=[])
    assert store.control_state(path)['current_attempt'] == 2
