"""Engineering contracts for a workflow-only change and host-owned author capabilities."""
import json
from types import SimpleNamespace

import pytest

from demiflow.forge.runtime.context import build_context
from demiflow.forge.development import assess_turn, has_code_changes
from demiflow.forge.project import load_project
from demiflow.forge.project_workspace import register_workflow
from demiflow.forge.development.guard import capture_protected_files, enforce_protected_files
from demiflow.forge.review.evidence import capture_evidence, review_units, verify_evidence
from demiflow.forge.schema import ForgeError
from demiflow.forge.workflow import discover_workflows, validate_workflow
from demiflow.forge.runtime.sandbox.server import BridgeServer
from demiflow.workbench.projects import registry
from demiflow.workbench.workflows.resolver import registered_project_catalog, workflow_review_observations
from test_forge_development_loop import response_for
from test_forge_workflow import _make_project


ENTRY = 'flows/step_a.py:run'
PARAMS = 'configs/step_a.json'
PATH = 'workflows/draft.json'


def write_workflow(root, *, path=PATH, nodes=None, **fields):
    target = root / path
    target.parent.mkdir(exist_ok=True)
    doc = dict(format='demiflow_workflow_v1', name='验收编排',
               nodes=nodes or [dict(id='a', entry=ENTRY, params=PARAMS)], **fields)
    target.write_text(json.dumps(doc, indent=2, ensure_ascii=False))
    return doc


def test_authorized_registration_survives_then_restores_exact_published_version(tmp_path):
    root = _make_project(tmp_path/'project')
    write_workflow(root)
    snap = capture_protected_files(root)
    manifest = root/'workspace.json'
    original = manifest.read_bytes()
    active = SimpleNamespace(tid='first', epoch='grant-a', require_active=lambda:None)
    bridge = BridgeServer(active, project_root=root, protected_snapshot=snap)
    try:
        request = dict(action='register_workflow', path=PATH)
        manifest.write_bytes(original + b' ')
        with pytest.raises(ForgeError, match='outside the authorized'):
            bridge.dispatch('forge/layout', request, active)
        manifest.write_bytes(original)
        answer = bridge.dispatch('forge/layout', request, active)
        assert answer['status'] == 'registered'
        published = manifest.read_bytes()
        authorized = bridge.finish_turn()
        assert enforce_protected_files(root, snap, authorized) == []
        assert PATH in load_project(root)[1]['workflows']
        manifest.write_bytes(original)
        assert enforce_protected_files(root, snap, authorized) == ['workspace.json']
        assert manifest.read_bytes() == published
        later = SimpleNamespace(tid='second', epoch='grant-b', require_active=lambda:None)
        bridge.set_turn(later, catalog=lambda params: {'status': 'ok', 'projects': []})
        assert bridge.dispatch('forge/projects', {}, later)['status'] == 'ok'
        with pytest.raises(ForgeError):
            bridge.dispatch('forge/layout', request, active)
        with pytest.raises(ForgeError):
            bridge.dispatch('forge/layout', request, later)
    finally:
        bridge.close()


def _variant(root, name, **arguments):
    rel = f'configs/step_a_{name}.json'
    (root / rel).write_text(json.dumps({'output_table': {'kind': 'output', 'uri': f'data/a_{name}.lance'}, **arguments}))
    return rel


def test_an_entry_gains_and_loses_checked_parameter_files_over_the_bridge(tmp_path):
    from demiflow.forge.development.check import register_flow
    root = _make_project(tmp_path/'project')
    small, big, bad = _variant(root, 'small', scale=2), _variant(root, 'big', scale=9), _variant(root, 'bad', unknown=1)
    snap = capture_protected_files(root)
    active = SimpleNamespace(tid='turn', epoch='grant', require_active=lambda: None)
    bridge = BridgeServer(active, project_root=root, protected_snapshot=snap, register_flow=register_flow)

    def layout(**request):
        return bridge.dispatch('forge/layout', request, active)

    def bound():
        return load_project(root)[1]['entries'][ENTRY]

    try:
        assert layout(action='register_flow', entry=ENTRY, params=small)['status'] == 'registered'
        assert bound() == [PARAMS, small]
        with pytest.raises(ForgeError, match='several parameter files'):
            layout(action='register_flow', entry=ENTRY)
        with pytest.raises(ForgeError, match='verified native flow'):
            layout(action='register_flow', entry=ENTRY, params=bad)  # every pair is checked
        assert bound() == [PARAMS, small]
        rebound = layout(action='bind_params', entry=ENTRY, params=big, old_params=small)
        assert (rebound['status'], rebound['replaced'], bound()) == ('rebound', small, [PARAMS, big])
        with pytest.raises(ForgeError, match='several parameter files'):
            layout(action='bind_params', entry=ENTRY, params=small)
        assert layout(action='unregister_flow', entry=ENTRY, params=big)['bound'] == [PARAMS] == bound()
        published = (root/'workspace.json').read_bytes()
        authorized = bridge.finish_turn()
        assert enforce_protected_files(root, snap, authorized) == []  # the turn's own guard keeps them
        assert (root/'workspace.json').read_bytes() == published
    finally:
        bridge.close()


def test_registration_changes_keep_declared_workflow_nodes_runnable(tmp_path):
    from demiflow.forge.development.check import register_flow
    from demiflow.forge.project_workspace import unregister_flow
    root = _make_project(tmp_path/'project')
    small = _variant(root, 'small', scale=2)
    write_workflow(root, nodes=[dict(id='a', entry=ENTRY)])  # runs the entry's only parameter file
    register_workflow(root, PATH)
    with pytest.raises(ForgeError, match='without naming params'):
        register_flow(root, ENTRY, params=small)
    with pytest.raises(ForgeError, match='still runs'):
        unregister_flow(root, ENTRY)
    write_workflow(root, nodes=[dict(id='a', entry=ENTRY, params=PARAMS)])
    assert register_flow(root, ENTRY, params=small)['bound'] == [PARAMS, small]
    with pytest.raises(ForgeError, match='point the node at it'):
        register_flow(root, ENTRY, params=small, replaces=PARAMS)
    with pytest.raises(ForgeError, match=f'still runs {ENTRY} with {PARAMS}'):
        unregister_flow(root, ENTRY, params=PARAMS)
    assert unregister_flow(root, ENTRY, params=small)['bound'] == [PARAMS]
    removed = unregister_flow(root, 'flows/step_b.py:run')
    assert (removed['status'], removed['removed']) == ('unregistered', ['configs/step_b.json'])
    assert 'flows/step_b.py:run' not in load_project(root)[1]['entries'] and (root/'configs/step_b.json').is_file()


def test_cli_adds_rebinds_and_removes_parameter_files(tmp_path):
    from click.testing import CliRunner
    from demiflow.cli import main
    root = _make_project(tmp_path/'project')
    small, big = _variant(root, 'small', scale=2), _variant(root, 'big', scale=9)

    def forge(*args):
        result = CliRunner().invoke(main, ['forge', *args, '--root', str(root), '--json'])
        return json.loads(result.output)

    assert forge('register', '--entry', ENTRY, '--params', small)['bound'] == [PARAMS, small]
    assert forge('layout', 'bind-params', '--entry', ENTRY, '--params', big, '--old-params', small)['bound'] == [PARAMS, big]
    assert 'several parameter files' in forge('layout', 'bind-params', '--entry', ENTRY, '--params', small)['diagnostics'][0]['detail']
    assert forge('unregister', '--entry', ENTRY, '--params', big)['bound'] == [PARAMS]
    assert forge('layout', 'bind-params', '--entry', ENTRY, '--params', small)['bound'] == [small]
    assert forge('unregister', '--entry', ENTRY)['status'] == 'unregistered'
    assert ENTRY not in load_project(root)[1]['entries']


def test_slim_migration_through_tool_protects_both_published_controls(tmp_path):
    root = _make_project(tmp_path/'project')
    manifest, state = root/'workspace.json', root/'.forge/state.json'
    full = load_project(root)[1]
    manifest.write_text(json.dumps(full))
    state.unlink()
    snap = capture_protected_files(root)
    active = SimpleNamespace(tid='turn', epoch='grant', require_active=lambda:None)
    bridge = BridgeServer(active, project_root=root, protected_snapshot=snap)
    try:
        reply = bridge.dispatch('forge/layout', dict(action='slim_manifest'), active)
        assert reply['status'] == 'slimmed'
        versions = manifest.read_bytes(), state.read_bytes()
        allowed = bridge.finish_turn()
        assert enforce_protected_files(root, snap, allowed) == []
        manifest.write_text('{}')
        state.unlink()
        assert set(enforce_protected_files(root, snap, allowed)) == {'workspace.json', '.forge/state.json'}
        assert (manifest.read_bytes(), state.read_bytes()) == versions
        assert load_project(root)[1]['id'] == full['id']
    finally:
        bridge.close()


def test_registration_rechecks_definition_and_draft_errors_reach_original_author(tmp_path):
    root = _make_project(tmp_path/'project')
    write_workflow(root)
    def edit():
        write_workflow(root, nodes=[dict(id='a', entry=ENTRY, after=['missing'])])
    with pytest.raises(ForgeError) as changed:
        register_workflow(root, PATH, authorize=edit)
    assert changed.value.code == 'inputs_changed'
    assert PATH not in load_project(root)[1].get('workflows', [])
    changes = [dict(path=PATH, state='modified')]
    assert has_code_changes(changes)
    author = dict(provider='codex', session='original', completed=True, acknowledged=True, cleanup='complete')
    receipt = assess_turn(root, author=author, goal='修正工作流', changes=changes)
    diagnostics = receipt['checks']['project_layout']['diagnostics']
    assert sum(d['rule'] == 'WF-03' for d in diagnostics) == 1
    assert receipt['feedback']['author']['session'] == 'original'
    good = 'workflows/registered.json'
    write_workflow(root, path=good)
    register_workflow(root, good)
    write_workflow(root, nodes=[dict(id='a', entry=ENTRY, project=[])], policy=dict(on_failure={}))
    rows = {r['path']:r for r in discover_workflows(root)}
    assert rows[good]['status'] == 'passed' and rows[PATH]['status'] == 'failed'
    assert all(d['rule'] == 'WF-01' for d in validate_workflow(root, PATH)['diagnostics'])
    context = build_context(root, topic='workflow')
    assert [(r['path'], r['registered']) for r in context['workflows']['items']] == [(good, True), (PATH, False)]


def test_workflow_review_links_only_local_bindings_and_rechecks_the_candidate(tmp_path):
    root = _make_project(tmp_path/'project')
    write_workflow(root, projects={'peer':'remote'}, nodes=[
        dict(id='a', entry=ENTRY, params=PARAMS),
        dict(id='b', project='peer', entry='flows/step_b.py:run', params='configs/step_b.json')])
    spec = validate_workflow(root, PATH)
    assert spec['status'] == 'passed' and spec['unverified_projects'] == ['peer']
    evidence = capture_evidence(root, paths=[PATH])
    expected = {PATH, ENTRY.split(':')[0], PARAMS}
    assert set(evidence['files']) == expected
    registration = dict(manifest='workspace.json', registered=False, local_bindings=[
        dict(entry=ENTRY, entry_registered=True, params=PARAMS, params_bound=True)])
    assert evidence['files'][PATH]['workspace_registration'] == registration
    assert any(expected <= unit['files'].keys() for unit in review_units(evidence))
    for path in (PARAMS, ENTRY.split(':')[0]):
        assert PATH in capture_evidence(root, paths=[path])['files']
    assert PATH not in capture_evidence(root, paths=['configs/step_b.json'])['files']
    author = dict(provider='deepseek', session='original', completed=True, acknowledged=True, cleanup='complete')
    calls = []
    def reviewer(prompt):
        calls.append(prompt)
        return response_for(prompt)
    receipt = assess_turn(root, author=author, goal='查看编排的静态接线', changes=[dict(path=PATH)],
                          auto_review=True, reviewer=reviewer)
    assert receipt['checks']['coverage']['external_projects_pending'] == ['peer']
    assert calls and receipt['review']['status'] == 'passed'
    request = json.loads(calls[0].split('\n\n')[-1])
    assert request['workflow_authoring'] and request['files'][PATH]['workspace_registration'] == registration
    checks = {row['source']: json.loads(row['detail']) for row in request['host_observations']}
    assert checks['project_layout']['stage'] == 'author_submission'
    assert checks['project_layout']['workflow_checks'] == [dict(path=PATH, status='passed')]
    register_workflow(root, PATH)
    assert not verify_evidence(root, evidence)
    evidence = capture_evidence(root, paths=[PATH])
    assert evidence['files'][PATH]['workspace_registration']['registered']
    (root/PARAMS).write_text('{"scale":3}')
    assert not verify_evidence(root, evidence)


def test_review_rechecks_manifest_binding_without_a_workflow_edit(tmp_path):
    root = _make_project(tmp_path/'project')
    write_workflow(root, nodes=[dict(id='a', entry=ENTRY)])
    evidence = capture_evidence(root, paths=[PATH])
    local = evidence['files'][PATH]['workspace_registration']['local_bindings']
    assert local == [dict(entry=ENTRY, entry_registered=True, params=PARAMS, params_bound=True)]
    manifest = root/'workspace.json'
    control = json.loads(manifest.read_text())
    control['entries'][ENTRY].append('configs/step_b.json')
    manifest.write_text(json.dumps(control))
    assert not verify_evidence(root, evidence)
    receipt = assess_turn(root, round=1, author=dict(provider='codex', session='original', completed=True,
                          acknowledged=True, cleanup='complete'), goal='修复编排', changes=[dict(path=PATH)],
                          reviewer=response_for, auto_review=True)
    checks = {row['source']: json.loads(row['detail']) for row in receipt['review']['observations']}
    assert checks['project_layout']['stage'] == 'recheck_after_feedback'
    assert checks['project_layout']['workflow_checks'] == [dict(path=PATH, status='failed')]
    assert any(d['rule'] == 'WF-04' and d['path'] == PATH for d in checks['project_layout']['diagnostics'])


@pytest.mark.parametrize('malformed', [[], {}])
def test_invalid_external_binding_still_returns_static_feedback_with_review(tmp_path, malformed):
    root = _make_project(tmp_path/'project')
    write_workflow(root, projects={'peer':'other'}, nodes=[dict(id='bad', project='peer', entry=ENTRY, params=malformed)])
    def catalog(arguments):
        pytest.fail('Malformed external bindings cannot be queried')
    receipt = assess_turn(root, author=dict(provider='codex', session='original', completed=True,
                                             acknowledged=True, cleanup='complete'),
                          goal='核验项目绑定', changes=[dict(path=PATH)], auto_review=True,
                          reviewer=response_for, observations=lambda definitions: workflow_review_observations(catalog, definitions))
    assert any(d['rule'] == 'WF-01' for d in receipt['checks']['project_layout']['diagnostics'])
    assert receipt['feedback']['author']['session'] == 'original'


def test_project_catalog_is_paged_read_only_and_rechecks_membership(tmp_path):
    host = _make_project(tmp_path/'host', 'host')
    peer = _make_project(tmp_path/'peer', 'peer')
    path = tmp_path/'registry.json'
    host_id = registry.add(path, host)['workspace_id']
    peer_id = registry.add(path, peer, allow_runs=True)['workspace_id']
    authority = dict(path=str(path), run_submit=False)
    def query(**arguments):
        return registered_project_catalog(authority, host_id, host, arguments)
    assert query(limit=1)['next_offset'] == 1
    assert all(not row['run_submit'] for row in query()['projects'])
    authority['run_submit'] = True
    view = query(project=peer_id, limit=1)
    assert view['name'] == 'peer' and view['run_submit'] and view['next_offset'] == 1
    row, = view['flows']
    assert row['entry'] == ENTRY and row['params'] == PARAMS and set(row['keys']) == {'scale', 'output_table'}
    text = json.dumps(view)
    assert str(tmp_path) not in text and 'data/a.lance' not in text and 'from_items' not in text
    assert query(project='peer', offset=1)['flows'][0]['entry'] != ENTRY
    definitions = [dict(external_bindings=[dict(project='peer', entry=ENTRY, params=PARAMS)])]
    def observe():
        facts = workflow_review_observations(lambda args: query(**args), definitions)
        return json.loads(facts[0]['detail'])
    assert observe()['keys'] == ['output_table', 'scale']
    (peer/PARAMS).write_text('{"changed_public_key": 5}')
    assert observe()['keys'] == ['changed_public_key']
    with pytest.raises(ForgeError):
        query(project=str(peer))
    inventory = registry.load_registry(path)
    del inventory['projects'][host_id]
    path.write_text(json.dumps(inventory))
    with pytest.raises(ForgeError):
        query(project='peer')
    assert observe()['unavailable']
