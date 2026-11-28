"""Behavioral release guards for Forge's project dependency and interpreter boundaries."""
import json
import os
from pathlib import Path
import shutil
import sys
import threading
from contextlib import contextmanager

import pytest
from click.testing import CliRunner

from demiflow.cli import main
from demiflow.forge.runtime.env import packages as deps
from demiflow.forge.project import initialize_project
from demiflow.forge.development.check import register_flow
from demiflow.forge.schema import ForgeError


def project(tmp_path, *names):
    root = tmp_path / 'project'
    initialize_project(root, name='Example')
    (root / 'pyproject.toml').write_text('[tool.demiflow.packages]\n' + ''.join(
        f'{name} = {{source="vendored", path="packages/{name}"}}\n' for name in names))
    return root


def package(path):
    path.mkdir(parents=True)
    (path / '__init__.py').write_text('from .model import VALUE\n')
    (path / 'model.py').write_text('VALUE = 42\n')
    return path


def private_writer_domain(tmp_path, monkeypatch):
    """Admit terminal writers against a private ledger instead of the host's per-UID domain."""
    from demiflow.forge.development import state
    ledger = tmp_path / 'writers'
    ledger.mkdir(mode=0o700)
    monkeypatch.setattr(state, 'writer_domain', lambda: ledger)


def test_authorized_vendor_survives_two_public_terminal_turns(tmp_path, monkeypatch):
    private_writer_domain(tmp_path, monkeypatch)
    root = project(tmp_path)
    (root / 'flows').mkdir(exist_ok=True)
    (root / 'flows/main.py').write_text("from demiflow.data import from_items\ndef run():\n    return from_items([{'id': 1}]).materialize()\n")
    register_flow(root, 'flows/main.py:run')
    with (root / 'pyproject.toml').open('a') as config:
        config.write('samplelib = {source="vendored", path="packages/samplelib"}\n')
    source = package(tmp_path / 'upstream' / 'samplelib')
    # Codex app-server protocol double: it reports a qualified version, acknowledges the turn, performs the
    # goal, then completes it.
    author = tmp_path / 'author'
    author.write_text(f'''#!{sys.executable}
import json, os, subprocess, sys
if "--version" in sys.argv:
    print("codex-cli 0.164.0")
    raise SystemExit(0)
assert "FORGE_TEST_HOST_ONLY" not in os.environ
def reply(msg, result):
    print(json.dumps({{"id": msg["id"], "result": result}}), flush=True)
def announce(method, params):
    print(json.dumps({{"method": method, "params": dict(params, threadId="fixture-session")}}), flush=True)
for line in sys.stdin:
    if not line.strip():
        continue
    msg = json.loads(line)
    method, params = msg.get("method"), msg.get("params") or {{}}
    if method == "initialize":
        reply(msg, {{"userAgent": "codex/0.164.0"}})
    elif method == "config/read":
        reply(msg, {{"config": {{"features": {{"apps": False, "hooks": False, "multi_agent": False, "multi_agent_v2": False}},
                                "shell_environment_policy": {{"inherit": "none"}}, "web_search": "disabled"}}}})
    elif method == "thread/start":
        reply(msg, {{"cwd": params["cwd"], "model": params.get("model", "native-default"), "approvalPolicy": "on-request",
                    "sandbox": {{"type": "dangerFullAccess"}}, "thread": {{"id": "fixture-session"}}}})
    elif method == "turn/start":
        reply(msg, {{"turn": {{"id": "turn-1"}}}})
        announce("turn/started", {{"turn": {{"id": "turn-1"}}}})
        if "acquire" in params["input"][0]["text"]:
            subprocess.run(["demiflow", "forge", "dep", "vendor", "samplelib", {str(source)!r}, "--root", "."], check=True, stdout=subprocess.DEVNULL)
        check = subprocess.run(["python", "-c", "from samplelib import VALUE; assert VALUE == 42"])
        assert check.returncode == 0
        announce("item/completed", {{"turnId": "turn-1", "item": {{"id": "ans", "type": "agentMessage", "text": "ok"}}}})
        announce("turn/completed", {{"turn": {{"id": "turn-1", "status": "completed"}}}})
''')
    author.chmod(0o755)
    monkeypatch.setenv('FORGE_TEST_HOST_ONLY', 'fixture')
    runner = CliRunner()
    for goal in ('acquire the package', 'read the existing package'):
        result = runner.invoke(main, ['forge', 'develop', '--root', str(root), '--state-dir', str(tmp_path / goal),
            '--executable', str(author), '--python', sys.executable, '--read-root', str(source),
            '--goal', goal, '--no-review', '--json'])
        assert result.exit_code == 0, result.output
        answer = json.loads(result.output)
        assert answer['author']['completed'] and answer['author']['cleanup'] == 'complete', answer
        assert (root / 'packages/samplelib/model.py').read_text() == 'VALUE = 42\n'


def test_default_terminal_requires_the_restricted_backend(tmp_path, monkeypatch):
    from demiflow.forge import development
    from demiflow.forge.development import cli as dev_cli_mod
    root = project(tmp_path)
    monkeypatch.setattr(dev_cli_mod, 'sandbox_readiness', lambda: {'available': False})
    def dispatch(*args, **kwargs):
        pytest.fail('An unavailable isolation backend must stop before author dispatch')
    monkeypatch.setattr(dev_cli_mod, 'run_development', dispatch)
    monkeypatch.setattr(development, 'run_development', dispatch)
    result = CliRunner().invoke(main, ['forge', 'develop', '--root', str(root), '--state-dir', str(tmp_path / 'state'),
        '--executable', sys.executable, '--python', sys.executable, '--goal', 'check', '--no-review', '--json'])
    assert result.exit_code != 0 and 'sandbox' in result.output.lower(), result.output


@pytest.mark.parametrize('limited', [False, True])
def test_restricted_terminal_network_is_off_without_a_model_channel(tmp_path, monkeypatch, limited):
    from demiflow.forge.development import cli as dev_cli_mod
    from demiflow.forge.runtime.session import TurnResult
    private_writer_domain(tmp_path, monkeypatch)
    root = project(tmp_path)
    declaration = root / 'pyproject.toml'
    declaration.unlink()
    reference = tmp_path / 'reference'
    reference.mkdir()
    credential = tmp_path / 'private-account'
    credential.write_text('fixture')
    reviewer = tmp_path / 'review.json'
    reviewer.write_text(json.dumps({'native_credentials': str(credential)}))
    monkeypatch.setenv('DEMIFLOW_FORGE_REVIEW_CONFIG', str(reviewer))
    seen = []

    class _FakeSession:
        def send_turn(self, prompt, *, callbacks=None, timeout_seconds=None):
            return TurnResult(
                session_id='fixture',
                agent_name='codex',
                model='',
                output_text='ok',
            )
        def close(self):
            return 'complete'

    def fake_open_author_session(opts, *, callbacks=None, **kwargs):
        assert opts.model_channel_config is None
        assert not declaration.exists()
        seen.append(opts)
        return _FakeSession()

    monkeypatch.setattr(dev_cli_mod, 'sandbox_readiness', lambda: {'available': True})
    monkeypatch.setattr(dev_cli_mod, 'open_author_session', fake_open_author_session)
    # Admission asks the offline executable for its version.
    codex = tmp_path / 'codex'
    codex.write_text(f'#!{sys.executable}\nprint("codex-cli 0.164.0")\n')
    codex.chmod(0o755)
    result = CliRunner().invoke(main, ['forge','develop','--root',str(root),'--state-dir',str(tmp_path/'state'),
        '--executable',str(codex),'--python',sys.executable,'--goal','check','--json',
        *(['--read-root', str(reference)] if limited else [])])
    assert result.exit_code == 0, result.output
    # The terminal states the facts; runtime.session derives the project-root write sandbox from them.
    opts, = seen
    assert opts.mode == 'restricted' and opts.role == 'developer' and not opts.direct_network
    assert tuple(Path(p) for p in opts.read_roots) == ((reference,) if limited else ())
    assert (opts.project_kind, opts.project_phase, opts.writes) == ('pipeline', 'implementation', ())
    assert opts.sandbox_seconds > 0
    assert {credential.resolve(), reviewer.resolve()} <= {Path(p).resolve() for p in opts.denied_paths}
    assert not declaration.exists()
    receipt, = json.loads(result.output)['history']
    assert receipt['review'] is None and receipt['author']['completed']


@pytest.mark.parametrize('existing', [False, True])
def test_readonly_planning_then_edit_in_same_restricted_conversation(tmp_path, monkeypatch, existing):
    from demiflow.workbench.api import WorkspaceServer
    from test_forge_development_chat import wait_turn
    from test_forge_development_runtime import combined_configuration

    private_writer_domain(tmp_path, monkeypatch)
    root, host = tmp_path / 'orders', tmp_path / 'host'
    root.mkdir()
    host.mkdir()
    path, registry, workspace, domain, _ = combined_configuration(host, root, monkeypatch)
    config = json.loads(path.read_text())
    config['mode'] = 'restricted'
    config['projects'][workspace].update(kind='pipeline', phase='implementation', watch=['notes.py', 'pyproject.toml'])
    domain.chmod(0o700)
    monkeypatch.setenv('PLANNING_FIXTURE_KEY', 'offline-fixture-only')
    config['providers']['codex'].update(base_url='http://127.0.0.1:1/v1', credential_env='PLANNING_FIXTURE_KEY')
    path.write_text(json.dumps(config))
    declaration = root / 'pyproject.toml'
    original = '[project]\nname = "initial"\n'
    if existing:
        declaration.write_text(original)
    server = WorkspaceServer(registry=registry, development_config=path)
    try:
        service = server.development
        if not existing:
            assert service.prewarm(workspace, root, provider_id='codex')['status'] != 'skipped'
            assert not declaration.exists()
        sid = service.create_project(workspace, root, 'create', 'codex')['id']
        assert service.capabilities(workspace, root)['start'], service.capabilities(workspace, root)
        plan = service.start_project(workspace, root, sid, 'plan', 0, 'Plan the migration.', auto_review=True)
        saved = wait_turn(service, plan['id'])
        assert saved['state'] == 'completed', saved['result']
        assert json.loads(saved['result'])['changed_files'] == 0
        events = service.store.events(workspace, sid)['events']
        assert not {event['type'] for event in events} & {'change.observed', 'review.requested', 'review.started'}
        assert (declaration.read_text() if declaration.exists() else None) == (original if existing else None)
        edit = service.start_project(workspace, root, sid, 'edit', 1, 'write project declaration fixture')
        saved = wait_turn(service, edit['id'])
        assert saved['state'] == 'completed', saved['result']
        assert (root / 'pyproject.toml').read_text() == '[project]\nname = "demo"\n'
        events = service.store.events(workspace, sid, events[-1]['sequence'], 50)['events']
        changes = [item for e in events if e['turn_id'] == edit['id'] and e['type'] == 'change.observed'
                   for item in e['data']['files']]
        assert [item['path'] for item in changes] == ['pyproject.toml']
        assert any(e['data'].get('warm_reused') for e in events if e['type'] == 'provider.bound')
        if existing:
            assert changes[0]['before']['bytes'] == len(original)
        else:
            assert changes[0]['before'] is None
    finally:
        server.server_close()


@pytest.mark.parametrize('scoped', (False, True))
def test_private_paths_and_public_project_commands(tmp_path, monkeypatch, scoped):
    from demiflow.forge.runtime.sandbox.policy import build_development_sandbox_spec, default_runtime_paths
    from demiflow.forge.runtime.env import python_runtime_dirs, validate_python_executable
    from demiflow.forge.runtime.sandbox.sandbox import backend_readiness, launch_sandbox

    if sys.platform != 'linux' or not backend_readiness()['available']:
        pytest.skip('Requires the Linux development sandbox')
    project = tmp_path / 'project'
    initialize_project(project)
    (project / '.env').write_text('sample only')
    (project / '.env.example').write_text('template')
    reference = tmp_path / 'reference'
    reference.mkdir()
    (reference / 'model.py').write_text('example')
    state = tmp_path / 'host-state'
    state.mkdir()
    (state / 'receipt').write_text('sample only')
    account = tmp_path / 'account'
    (account / '.ssh').mkdir(parents=True)
    (account / '.ssh' / 'fixture').write_text('sample only')
    monkeypatch.setenv('HOME', str(account))
    monkeypatch.setenv('CODEX_HOME', str(account / '.codex'))
    home = state / 'session' / 'author'
    home.mkdir(mode=0o700, parents=True)
    later = tmp_path / 'new-state'
    source = Path(__file__).resolve().parents[1]
    spec = build_development_sandbox_spec(
        project, private_home=home, writes=('flows',),
        runtime_paths=default_runtime_paths(extra_paths=python_runtime_dirs(validate_python_executable(sys.executable))),
        denied_paths=(state, later), host_state_root=state, read_roots=(reference,) if scoped else (), seconds=30,
    )
    assert spec.write_policy == 'project_root'
    assert str((project / '.env').resolve()) in spec.protected_paths
    script = '''
import json, sys
from pathlib import Path
project, reference, state, account, later, source = map(Path, sys.argv[1:])
sys.path.insert(0, str(source))
sys.stdin.readline()
(Path.home() / 'continued-session').write_text('scratch')
assert 'workspace.json' in {p.name for p in project.iterdir()}
assert {p.name for p in reference.iterdir()} == {'model.py'}
assert (reference / 'model.py').read_text() == 'example'
assert (project / '.env.example').read_text() == 'template'
for private in (state / 'receipt', state / 'late-session' / 'receipt',
                account / '.ssh' / 'fixture', later / 'receipt'):
    try:
        private.read_bytes()
    except PermissionError:
        continue
    raise AssertionError('Private path was readable: ' + private.name)
for private_dir in (state, state / 'late-session', account / '.ssh', later):
    try:
        list(private_dir.iterdir())
    except PermissionError:
        continue
    raise AssertionError('Private directory was listable')
from click.testing import CliRunner
from demiflow.cli import main
for command in ('context', 'check'):
    result = CliRunner().invoke(main, ['forge', command, '--root', str(project)])
    assert result.exit_code == 0, (command, str(result.exception), result.output[-256:])
print(json.dumps(['context', 'check']))
'''
    proc = launch_sandbox(
        [sys.executable, '-I', '-B', '-c', script, *map(str, (project, reference, state, account, later, source))],
        spec=spec, env={'PATH': '/usr/bin:/bin', 'OPENBLAS_NUM_THREADS': '1'}, cwd=project,
    )
    try:
        (state / 'late-session').mkdir()
        (state / 'late-session' / 'receipt').write_text('sample only')
        later.mkdir()
        (later / 'receipt').write_text('sample only')
        out, err = proc.communicate(input=b'go\n', timeout=35)
        assert proc.returncode == 0, err.decode(errors='replace')
        assert json.loads(out) == ['context', 'check']
        assert (home / 'continued-session').read_text() == 'scratch'
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.communicate(timeout=5)
    # Readonly turns still kernel-deny project-local .env in addition to host/account private paths.
    ro_spec = build_development_sandbox_spec(
        project, private_home=home, readonly=True,
        runtime_paths=default_runtime_paths(extra_paths=python_runtime_dirs(validate_python_executable(sys.executable))),
        denied_paths=(state, later), host_state_root=state, read_roots=(reference,) if scoped else (), seconds=20,
    )
    assert ro_spec.write_policy == 'scoped' and ro_spec.write_paths == ()
    assert str((project / '.env').resolve()) in ro_spec.denied_paths
    ro_script = '''import sys
from pathlib import Path
env_file = Path(sys.argv[1])
try:
    env_file.read_bytes()
except PermissionError:
    print('ENV_DENIED')
else:
    raise AssertionError('Readonly turn read project .env')
'''
    ro_proc = launch_sandbox([sys.executable, '-I', '-B', '-c', ro_script, str(project / '.env')],
                             spec=ro_spec, env={'PATH': '/usr/bin:/bin'}, cwd=project)
    ro_out, ro_err = ro_proc.communicate(timeout=20)
    assert ro_proc.returncode == 0, ro_err.decode(errors='replace')
    assert ro_out.strip() == b'ENV_DENIED'


def test_partial_deletion_keeps_all_original_bytes(tmp_path, monkeypatch):
    root = project(tmp_path, 'samplelib')
    managed = package(root / 'packages/samplelib')
    config = root / 'pyproject.toml'
    before = config.read_bytes(), config.stat().st_ino
    files = {f.name:f.read_bytes() for f in managed.iterdir()}
    rmtree = shutil.rmtree
    def partial(path, *args, **kwargs):
        if Path(path).parent == managed.parent:
            (Path(path) / 'model.py').unlink()
            raise OSError('mid-cleanup IO failure')
        return rmtree(path, *args, **kwargs)
    monkeypatch.setattr(deps.shutil, 'rmtree', partial)
    with pytest.raises(OSError):
        deps.remove(root, 'samplelib')
    assert (config.read_bytes(), config.stat().st_ino) == before
    assert {f.name:f.read_bytes() for f in managed.iterdir()} == files


@pytest.mark.parametrize('replace_file', [True, False])
def test_remove_preserves_concurrent_editor_save(tmp_path, monkeypatch, replace_file):
    root = project(tmp_path, 'samplelib')
    managed = package(root / 'packages/samplelib')
    config = root / 'pyproject.toml'
    saved = config.read_text() + '\n[tool.other]\nkeep = "user edit"\n'
    rename = os.replace
    def editor(src, dst, *args, **kwargs):
        value = rename(src, dst, *args, **kwargs)
        if Path(src) == managed:
            if replace_file:
                edit = config.with_suffix('.edited')
                edit.write_text(saved)
                rename(edit, config)
            else:
                config.write_text(saved)
        return value
    monkeypatch.setattr(deps.os, 'replace', editor)
    with pytest.raises(ForgeError, match='changed'):
        deps.remove(root, 'samplelib')
    assert config.read_text() == saved
    assert (managed / 'model.py').read_text() == 'VALUE = 42\n'


def test_project_budget_is_rechecked_at_publication(tmp_path, monkeypatch):
    root = project(tmp_path, 'alpha', 'bravo')
    first, second = (package(tmp_path / name) for name in ('alpha', 'bravo'))
    monkeypatch.setattr(deps, 'MAX_FILES', 3)
    ready, proceed = threading.Event(), threading.Event()
    control_lock = deps.control_lock
    @contextmanager
    def schedule(path):
        if threading.current_thread() is thread:
            ready.set()
            assert proceed.wait(10)
        with control_lock(path):
            yield
    errors = []
    def vendor_second():
        try:
            deps.vendor(root, 'bravo', second)
        except ForgeError as exc:
            errors.append(exc.code)
    thread = threading.Thread(target=vendor_second)
    monkeypatch.setattr(deps, 'control_lock', schedule)
    thread.start()
    try:
        assert ready.wait(10)
        deps.vendor(root, 'alpha', first)
    finally:
        proceed.set()
        thread.join(10)
    assert not thread.is_alive()
    assert errors == ['resource_limit']
    assert not (root / 'packages/bravo').exists()


def test_oversize_opted_in_declaration_reports_its_limit(tmp_path):
    root = project(tmp_path)
    with (root / 'pyproject.toml').open('a') as output:
        output.write('#' + 'x' * deps.MAX_DECLARATION_BYTES)
    result = CliRunner().invoke(main, ['forge','dep','list','--root',str(root),'--json'])
    assert result.exit_code != 0 and 'resource_limit' in result.output, result.output


@pytest.mark.parametrize('has_python', [True, False])
def test_retired_readonly_notebook_sandbox_is_refused_before_kernel_start(tmp_path, monkeypatch, capsys, has_python):
    # The read-only kernel sandbox is retired. A project still registered with it
    # must not silently get a writable kernel: the launcher refuses before any
    # probe or exec, with or without a configured project Python.
    from demiflow.workbench.notebooks import kernel_launcher as kernel
    root = project(tmp_path)
    (root / 'pyproject.toml').unlink()
    config = tmp_path / 'kernel.json'
    cfg = dict(
        root=str(root),
        python=(sys.executable if has_python else ''),
        code_root=str(Path(__file__).resolve().parents[1]),
        runtime_dir=str(tmp_path),
        tmp_dir=str(tmp_path / 'temp'),
        sandbox_mode='readonly',
    )
    config.write_text(json.dumps(cfg))
    monkeypatch.setattr(sys, 'argv', ['kernel_launcher', str(config), str(tmp_path / 'connection')])
    events = []
    monkeypatch.setattr(kernel.os, 'execve', lambda exe, argv, env: events.append(('exec', exe)))
    monkeypatch.setattr(kernel.subprocess, 'run', lambda *args, **kwargs: events.append(('probe', args)))
    monkeypatch.chdir(tmp_path)
    with pytest.raises(SystemExit):
        kernel.main()
    assert not events
    assert 'readonly' in capsys.readouterr().err
    assert not (tmp_path / 'temp').exists()


def test_configured_native_author_uses_host_model_channel(tmp_path, monkeypatch):
    from http.server import BaseHTTPRequestHandler, HTTPServer

    private_writer_domain(tmp_path, monkeypatch)
    root = project(tmp_path)
    calls = []

    class Model(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
            calls.append((self.path, self.headers['Authorization'], body['model']))
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(b'{"received":true}')

        def log_message(self, *args):
            pass

    server = HTTPServer(('127.0.0.1', 0), Model)
    thread = threading.Thread(target=server.serve_forever)
    thread.start()
    monkeypatch.setenv('FORGE_UPSTREAM_FIXTURE', 'host-fixture')
    cfg = tmp_path / 'host.json'
    cfg.write_text(json.dumps({'providers': {'codex': dict(model='test-model', credential_env='FORGE_UPSTREAM_FIXTURE',
        base_url=f'http://127.0.0.1:{server.server_port}/v1')}}))
    # Codex app-server protocol double that reports its version and calls its model through the fixed channel.
    author = tmp_path / 'native'
    author.write_text(f'''#!{sys.executable}
import json, os, sys, urllib.request
if "--version" in sys.argv:
    print("codex-cli 0.164.0")
    raise SystemExit(0)
assert 'FORGE_UPSTREAM_FIXTURE' not in os.environ
endpoint = 'http://' + os.environ['DEMIFLOW_MODEL_ENDPOINT'] + '/v1'
assert any(endpoint in option for option in sys.argv)
def reply(msg, result):
    print(json.dumps({{"id": msg["id"], "result": result}}), flush=True)
def announce(method, params):
    print(json.dumps({{"method": method, "params": dict(params, threadId="native")}}), flush=True)
for line in sys.stdin:
    if not line.strip():
        continue
    msg = json.loads(line)
    method, params = msg.get("method"), msg.get("params") or {{}}
    if method == "initialize":
        reply(msg, {{"userAgent": "codex/0.164.0"}})
    elif method == "config/read":
        reply(msg, {{"config": {{"features": {{"apps": False, "hooks": False, "multi_agent": False, "multi_agent_v2": False}},
                                "shell_environment_policy": {{"inherit": "none"}}, "web_search": "disabled"}}}})
    elif method == "thread/start":
        reply(msg, {{"cwd": params["cwd"], "model": params["model"], "approvalPolicy": "on-request",
                    "sandbox": {{"type": "dangerFullAccess"}}, "thread": {{"id": "native"}}}})
    elif method == "turn/start":
        reply(msg, {{"turn": {{"id": "turn-1"}}}})
        announce("turn/started", {{"turn": {{"id": "turn-1"}}}})
        req = urllib.request.Request(endpoint + '/responses', data=b'{{"model":"test-model","input":"hello"}}',
            headers={{'Authorization':'Bearer ' + os.environ['DEMIFLOW_MODEL_TOKEN']}})
        with urllib.request.urlopen(req, timeout=15) as answer:
            assert json.load(answer)['received']
        announce("item/completed", {{"turnId": "turn-1", "item": {{"id": "ans", "type": "agentMessage", "text": "ok"}}}})
        announce("turn/completed", {{"turn": {{"id": "turn-1", "status": "completed"}}}})
''')
    author.chmod(0o755)
    try:
        result = CliRunner().invoke(main, ['forge', 'develop', '--root', str(root), '--state-dir', str(tmp_path / 'receipt'),
            '--executable', str(author), '--python', sys.executable, '--model-config', str(cfg),
            '--goal', 'read the project', '--no-review', '--json'])
        assert result.exit_code == 0, result.output
        assert calls == [('/v1/responses', 'Bearer host-fixture', 'test-model')]
        assert json.loads(result.output)['author']['completed']
    finally:
        server.shutdown()
        server.server_close()
        thread.join()
