"""Forge runs workflows by itself: path references, `demiflow forge workflow`, workflow.* tools and host checks."""
import json
import os
from pathlib import Path
import subprocess
import sys

from click.testing import CliRunner
import pytest

import demiflow
from demiflow.cli import main as cli_main
from demiflow.forge.platform import content_digest
from demiflow.forge.project import initialize_project
from demiflow.forge.schema import ForgeError
from demiflow.forge.workflow import WORKFLOW_FORMAT, validate_workflow
from demiflow.forge.workflows import manager as wf_mgr
from demiflow.forge.workflows import store as wf_store
from demiflow.forge.workflows import tools as wf_tools
from demiflow.forge.workflows.projects import LocalHost, resolve_reference
from demiflow.workbench.projects import registry as console
from demiflow.workbench.workflows.resolver import WorkbenchHost, registered_project_catalog

from test_workbench_workflows import _setup_two_projects, _wait_workflow, _write_cross_project_workflow


def _forge_workflow(*args):
    result = CliRunner().invoke(cli_main, ['forge', 'workflow', *map(str, args), '--json'])
    assert result.exit_code == 0, result.output
    return json.loads(result.output)


def test_project_references_are_paths_resolved_to_forge_projects(tmp_path):
    host = tmp_path / 'host'
    peer = tmp_path / 'peer'
    initialize_project(host, name='host')
    initialize_project(peer, name='peer')
    (tmp_path / 'plain').mkdir()
    (tmp_path / 'alias').symlink_to(peer, target_is_directory=True)
    assert resolve_reference(host, '../peer') == peer
    assert resolve_reference(host, str(peer)) == peer
    assert resolve_reference(host, '.') == host
    for ref, reason in (('~/peer', '"~"'), ('https://example.com/peer', '网址'), ('..\\peer', 'Windows'),
                        ('../.hidden/p', '隐藏目录'), ('/etc/demiflow', '系统目录'), ('../alias', '符号链接'),
                        ('../plain', 'workspace.json'), ('../missing', '不是一个目录'), ('', '非空')):
        with pytest.raises(ForgeError, match=reason):
            resolve_reference(host, ref)


def test_wf07_accepts_paths_and_reports_unusable_ones(tmp_path):
    host = tmp_path / 'host'
    initialize_project(host, name='host')
    (host / 'workflows').mkdir()
    doc = {
        'format': WORKFLOW_FORMAT, 'name': 'refs',
        'projects': {'peer': '../peer', 'fixed': str(tmp_path / 'fixed'), 'home': '~/p', 'system': '/proc/1'},
        'nodes': [{'id': 'a', 'project': 'peer', 'entry': 'flows/a.py:run', 'params': 'configs/a.json'}],
    }
    (host / 'workflows' / 'refs.json').write_text(json.dumps(doc), encoding='utf-8')
    spec = validate_workflow(host, 'workflows/refs.json')
    wf07 = ' '.join(d['detail'] for d in spec['diagnostics'] if d['rule'] == 'WF-07')
    assert "'home'" in wf07 and "'system'" in wf07 and '系统目录' in wf07
    assert "'peer'" not in wf07 and "'fixed'" not in wf07


def test_forge_runs_a_cross_project_workflow_without_the_workbench(tmp_path, monkeypatch):
    monkeypatch.setenv('DEMIFLOW_FORGE_DOMAIN', str(tmp_path / 'runtime-domain'))
    proj_a, proj_b, _, _, _ = _setup_two_projects(tmp_path)
    wf_rel = _write_cross_project_workflow(proj_b)  # projects: {"synth": "../proj_a"}

    view = _forge_workflow('validate', '--root', proj_b, '--path', wf_rel)
    assert view['can_run'] is True
    synth = next(p for p in view['projects'] if p['alias'] == 'synth')
    assert synth['logical_ref'] == '../proj_a' and synth['root'] == str(proj_a) and synth['name'] == 'proj_a_synth'

    started = _forge_workflow('run', '--root', proj_b, '--path', wf_rel, '--inputs', json.dumps({'multiplier': 3}))
    done = _wait_workflow(proj_b, started['wf_run_id'])
    assert done['status'] == 'succeeded', (done.get('error'), {k: v.get('error') for k, v in done['nodes'].items()})
    assert done['nodes']['gen_synth']['project_root'] == str(proj_a)
    gen_out = done['nodes']['gen_synth']['artifacts']['outputs']['output_table']['uri']
    assert gen_out.startswith(str(proj_a))
    manifest = wf_store.read_manifest(wf_store.run_directory(proj_b, started['wf_run_id']))
    assert manifest['authority_mode'] == 'trusted_local' and manifest['registry_path'] is None

    assert _forge_workflow('status', '--root', proj_b, started['wf_run_id'])['status'] == 'succeeded'
    assert _forge_workflow('runs', '--root', proj_b)['runs'][0]['wf_run_id'] == started['wf_run_id']
    log = _forge_workflow('logs', '--root', proj_b, started['wf_run_id'])
    assert log['attempt'] == 1 and isinstance(log['text'], str) and log['next_offset'] >= 0

    _forge_workflow('resume', '--root', proj_b, started['wf_run_id'], '--attempt', '1', '--from-node', 'compare')
    again = _wait_workflow(proj_b, started['wf_run_id'], attempt=2)
    assert again['status'] == 'succeeded', again
    assert again['nodes']['gen_synth']['child_run_id'] == done['nodes']['gen_synth']['child_run_id']
    assert again['nodes']['compare']['child_run_id'] != done['nodes']['compare']['child_run_id']

    stopped = _forge_workflow('run', '--root', proj_b, '--path', wf_rel)
    cancel = _forge_workflow('cancel', '--root', proj_b, stopped['wf_run_id'], '--attempt', '1')
    assert cancel['attempt'] == 1
    final = _wait_workflow(proj_b, stopped['wf_run_id'])
    assert final['status'] == 'cancelled', final['status']


def test_workflow_tools_mirror_run_tools(tmp_path, monkeypatch):
    monkeypatch.setenv('DEMIFLOW_FORGE_DOMAIN', str(tmp_path / 'runtime-domain'))
    names = {d['name']: d['permission'] for d in wf_tools.describe()}
    assert names == {'workflow.validate': 'read', 'workflow.run': 'run_submit', 'workflow.status': 'read',
                     'workflow.list': 'read', 'workflow.logs': 'read', 'workflow.cancel': 'run_control',
                     'workflow.resume': 'run_submit', 'workflow.request': 'read', 'workflow.reconcile': 'run_control'}
    with pytest.raises(ForgeError, match='Unknown tool'):
        wf_tools.validate_tool_call('run.start', {})
    with pytest.raises(ForgeError, match='expected_attempt'):
        wf_tools.validate_tool_call('workflow.cancel', {'wf_run_id': 'w1'})
    with pytest.raises(ForgeError, match='Unknown workflow arguments'):
        wf_tools.validate_tool_call('workflow.run', {'path': 'workflows/x.json', 'registry': 'r'})
    _, proj_b, _, _, _ = _setup_two_projects(tmp_path)
    wf_rel = _write_cross_project_workflow(proj_b)
    view = wf_tools.invoke('workflow.validate', proj_b, {'path': wf_rel}, host=LocalHost(), perform=wf_tools.perform)
    assert view['can_run'] is True
    assert wf_tools.invoke('workflow.list', proj_b, {'limit': 5}, perform=wf_tools.perform)['total'] == 0


def test_workbench_admits_only_registered_projects_it_may_run(tmp_path):
    proj_a, proj_b, reg_path, ws_a, _ = _setup_two_projects(tmp_path)
    wf_rel = _write_cross_project_workflow(proj_b)
    ceiling = {'run_submit': True, 'run_control': True, 'attach': True}
    assert wf_mgr.inspect_workflow(proj_b, wf_rel, host=WorkbenchHost(registry_path=reg_path,
                                                                        permission_ceiling=ceiling))['can_run']
    inventory = console.load_registry(reg_path)
    console.remove(reg_path, ws_a, expected=content_digest(inventory))
    view = wf_mgr.inspect_workflow(proj_b, wf_rel, host=WorkbenchHost(registry_path=reg_path, permission_ceiling=ceiling))
    assert view['can_run'] is False
    synth = next(p for p in view['projects'] if p['alias'] == 'synth')
    assert synth['resolved'] is False and '不是工作台已登记的项目' in synth['error']
    assert any(d['rule'] == 'WF-03' for d in view['permission_diagnostics'])
    with pytest.raises(ForgeError, match="不是工作台已登记的项目"):
        wf_mgr.start_workflow(proj_b, wf_rel, host=WorkbenchHost(registry_path=reg_path, permission_ceiling=ceiling))
    # The same workflow still runs from Forge: the path names the project, the Workbench only grants it.
    assert wf_mgr.inspect_workflow(proj_b, wf_rel)['can_run'] is True


def test_author_catalog_tells_the_relative_path_and_matches_it(tmp_path):
    host = tmp_path / 'host'
    peer = tmp_path / 'peer'
    initialize_project(host, name='host')
    initialize_project(peer, name='peer')
    path = tmp_path / 'registry.json'
    host_id = console.add(path, host)['workspace_id']
    peer_id = console.add(path, peer, allow_runs=True)['workspace_id']
    authority = dict(path=str(path), run_submit=True)
    listed = registered_project_catalog(authority, host_id, host, {})
    assert {row['name']: row['path'] for row in listed['projects']} == {'host': '.', 'peer': '../peer'}
    assert str(tmp_path) not in json.dumps(listed)
    assert registered_project_catalog(authority, host_id, host, {'project': '../peer'})['workspace_id'] == peer_id
    with pytest.raises(ForgeError):
        registered_project_catalog(authority, host_id, host, {'project': str(peer)})


def test_forge_workflow_modules_load_no_workbench_code():
    tree = str(Path(demiflow.__file__).resolve().parents[1])
    code = ('import sys; import demiflow.forge.workflows.manager, demiflow.forge.workflows.orchestrator, '
            'demiflow.forge.workflows.cli, demiflow.forge.workflows.tools; '
            'print([m for m in sys.modules if m.startswith("demiflow.workbench")])')
    out = subprocess.run([sys.executable, '-c', code], check=True, capture_output=True, text=True,
                         env=dict(os.environ, PYTHONPATH=tree))
    assert out.stdout.strip() == '[]'
