"""Inside an author's Forge OS sandbox, forge check resolves the plan and demiflow.forge.testing.bind binds (DF-08).

The sandbox admits no nested sandbox and hides the host partition; the Forge inspector then runs directly under it.
"""
import json
import sys
from pathlib import Path

import pytest

from demiflow.forge.development.check import register_flow
from demiflow.forge.runtime.sandbox.sandbox import backend_readiness
from test_forge_project_dependencies_e2e import _init_pipeline_project


def _project(root, *, dependencies, table=False):
    _init_pipeline_project(root, name=root.name)
    (root / 'data').mkdir(exist_ok=True)
    (root / 'docs').mkdir(exist_ok=True)
    parameters = {'output_table': {'kind': 'output', 'uri': 'data/g.lance'}}
    if table:
        # A pinned input table: binding and capture open it through Lance, which writes temporary files.
        import lance
        import pyarrow as pa
        lance.write_dataset(pa.table({'id': [1, 2]}), str(root / 'data' / 'in.lance'))
        parameters['source'] = {'uri': 'data/in.lance', 'version': 1}
        rows = 'data.read_lance(source["uri"], version=source["version"])'
    else:
        rows = 'data.from_items([{"id": 1}])'
    (root / 'flows' / 'generate.py').write_text(
        'from demiflow import data\n'
        f'def run(*, output_table{", source" if table else ""}):\n'
        f'    return {rows}.write_lance(output_table["uri"], mode=output_table["mode"]).run()\n',
        encoding='utf-8')
    (root / 'configs' / 'generate.json').write_text(json.dumps(parameters), encoding='utf-8')
    if dependencies:
        (root / 'pyproject.toml').write_text(
            '[project]\nname = "probe"\nversion = "0.1.0"\ndependencies = ["numpy"]\n', encoding='utf-8')
    register_flow(root, 'flows/generate.py:run', params='configs/generate.json', python=sys.executable)
    return root


@pytest.mark.parametrize('dependencies, table', [(False, False), (True, False), (True, True)],
                         ids=['plain', 'declared', 'declared-table'])
def test_author_sandbox_resolves_the_plan_and_binds(tmp_path, monkeypatch, dependencies, table):
    from click.testing import CliRunner
    from demiflow.cli import main as cli_main
    from demiflow.forge.development import state as development_state

    if not backend_readiness().get('available'):
        pytest.skip('Linux sandbox backend unavailable')
    proj = _project(tmp_path / 'probe_proj', dependencies=dependencies, table=table)
    state_dir = tmp_path / 'dev_state'
    state_dir.mkdir(mode=0o700)
    fake_author = _client(tmp_path, monkeypatch, r"""
def run_turn(root):
    out = {'sandbox': os.environ.get('DEMIFLOW_FORGE_SANDBOX_ACTIVE')}
    check = subprocess.run(['demiflow', 'forge', 'check', '--root', str(root), '--entry', 'flows/generate.py:run',
                            '--params', 'configs/generate.json', '--json'], capture_output=True, text=True, timeout=600)
    out['check_rc'], out['check_stdout'], out['check_stderr'] = check.returncode, check.stdout[-6000:], check.stderr[-3000:]
    bind = subprocess.run(['python', '-c', 'import json; from demiflow.forge.testing import bind; '
                           'print(json.dumps(bind("flows/generate.py:run", "configs/generate.json")))'],
                          capture_output=True, text=True, timeout=600, cwd=str(root))
    out['bind_rc'], out['bind_stdout'], out['bind_stderr'] = bind.returncode, bind.stdout[-3000:], bind.stderr[-3000:]
    (root / 'docs' / 'probe.json').write_text(json.dumps(out, ensure_ascii=False), encoding='utf-8')


""")
    providers = tmp_path / 'providers.json'
    providers.write_text(json.dumps({'providers': {'codex': dict(
        executable=str(fake_author), version='0.164.0', model='fixture',
        base_url='http://127.0.0.1:9/v1', credential_env='FORGE_TEST_CREDENTIAL',
    )}}), encoding='utf-8')
    monkeypatch.setenv('FORGE_TEST_CREDENTIAL', 'local-fixture')
    writers = tmp_path / 'forge-writers'
    writers.mkdir(mode=0o700)
    monkeypatch.setattr(development_state, 'writer_domain', lambda: development_state._private(writers))
    res = CliRunner().invoke(cli_main, [
        'forge', 'develop', '--root', str(proj), '--state-dir', str(state_dir),
        '--goal', 'Probe plan check in the sandbox', '--agent', 'codex', '--model-config', str(providers),
        '--python', sys.executable, '--mode', 'restricted', '--no-review', '--json',
    ])
    assert res.exit_code == 0, (res.output, res.exception)
    probe = json.loads((proj / 'docs' / 'probe.json').read_text())
    assert probe['sandbox'] == '1'
    report = json.loads(probe['check_stdout'])
    assert report['native_flow']['status'] == 'passed', report
    plan = report['execution_plan']
    assert plan['status'] == 'passed' and plan['covered'] == 1, plan
    assert not (proj / 'data/g.lance').exists()
    assert probe['bind_rc'] == 0, probe['bind_stderr']
    expected = {'output_table': {'uri': str((proj / 'data' / 'g.lance').resolve()), 'mode': 'create',
                                 'expected_version': None}}
    if table:
        expected['source'] = {'uri': str((proj / 'data' / 'in.lance').resolve()), 'version': 1}
    assert json.loads(probe['bind_stdout']) == expected


def _client(tmp_path, monkeypatch, body):
    codex_home = tmp_path / 'fake_codex_home'
    codex_home.mkdir()
    (codex_home / 'config.toml').write_text('# fixture\n', encoding='utf-8')
    monkeypatch.setenv('CODEX_HOME', str(codex_home))
    fake_author = tmp_path / 'fake_codex.py'
    fake_author.write_text(
        '#!' + sys.executable + '\n'
        + r"""
import json, os, subprocess, sys
from pathlib import Path
SESSION = 'probe-sess-1'


def reply(msg, result):
    print(json.dumps({'id': msg['id'], 'result': result}), flush=True)


def announce(method, params):
    print(json.dumps({'method': method, 'params': dict(params, threadId=SESSION)}), flush=True)


""" + body + r"""
root = Path.cwd()
for line in sys.stdin:
    if not line.strip():
        continue
    msg = json.loads(line)
    method, params = msg.get('method'), msg.get('params') or {}
    if method == 'initialize':
        reply(msg, {'userAgent': 'codex/0.164.0'})
    elif method == 'config/read':
        reply(msg, {'config': {
            'features': {'apps': False, 'hooks': False, 'multi_agent': False, 'multi_agent_v2': False},
            'shell_environment_policy': {'inherit': 'none'},
            'web_search': 'disabled',
        }})
    elif method in ('thread/start', 'thread/resume'):
        root = Path(params['cwd'])
        reply(msg, {'cwd': params['cwd'], 'model': params['model'], 'approvalPolicy': 'on-request',
                    'sandbox': {'type': 'dangerFullAccess'}, 'thread': {'id': SESSION}})
    elif method == 'turn/start':
        result = run_turn(root)
        reply(msg, {'turn': {'id': 'turn-1'}})
        announce('turn/started', {'turn': {'id': 'turn-1'}})
        announce('item/completed', {'turnId': 'turn-1',
                                    'item': {'id': 'ans', 'type': 'agentMessage', 'text': result or 'done'}})
        announce('turn/completed', {'turn': {'id': 'turn-1', 'status': 'completed'}})
""", encoding='utf-8')
    fake_author.chmod(0o755)
    return fake_author


def test_diagnostic_session_reaches_only_the_bound_host_operation(tmp_path, monkeypatch):
    from demiflow.forge.operations.diagnosis import diagnose
    from demiflow.forge.workflows.projects import LocalHost
    from test_forge_runtime_review_fixes import control_fixture

    if not backend_readiness().get('available'):
        pytest.skip('Linux sandbox backend unavailable')
    root = tmp_path / 'business'
    root.mkdir()
    manifest, _, _ = control_fixture(root)
    private = root / 'private.txt'
    private.write_text('not for this turn')
    client = _client(tmp_path, monkeypatch, r"""
def run_turn(root):
    def command(*args):
        return subprocess.run(['demiflow', 'forge', *args], capture_output=True, text=True, timeout=30)
    tools = command('run', 'tools')
    read = command('run', 'invoke', 'run.context')
    write = command('run', 'invoke', 'run.resume')
    arbitrary = command('input', '--root', '.')
    try:
        Path(PRIVATE).read_text()
        hidden = False
    except OSError:
        hidden = True
    return json.dumps(dict(tools=tools.stdout, read=read.stdout, error=read.stderr, hidden=hidden,
                           denied=[write.returncode, arbitrary.returncode], sandbox=os.environ.get('DEMIFLOW_FORGE_SANDBOX_ACTIVE')))
""".replace('PRIVATE', repr(str(private))))
    monkeypatch.setenv('FORGE_TEST_CREDENTIAL', 'local-fixture')
    config = dict(provider='codex', executable=str(client), version='0.164.0', model='fixture',
                  base_url='http://127.0.0.1:9/v1', credential_env='FORGE_TEST_CREDENTIAL')
    result = diagnose(root, 'run', manifest['run_id'], host=LocalHost(), attempt=1, model_config=config)
    evidence = json.loads(result['explanation'])
    assert evidence['hidden'] and evidence['sandbox'] == '1'
    assert all(evidence['denied']) and not evidence['error'], evidence
    assert [item['name'] for item in json.loads(evidence['tools'])] == ['run.context']
    assert json.loads(evidence['read'])['run_id'] == manifest['run_id']
