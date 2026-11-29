"""Unit and subprocess protocol tests for `demiflow.forge.runtime.agents`."""
from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path
import shutil
import subprocess
import sys
import time

import pytest

from demiflow.forge.runtime.agents import (
    AgentCapabilities,
    AgentEvent,
    CodexAdapter,
    CodexProtocol,
    DeepSeekAdapter,
    DeepSeekProtocol,
    GenericCliAdapter,
    all_agent_private_paths,
    asset_path,
    get_adapter,
    is_internal_helper_symlink,
    is_qualified,
    list_adapters,
    matches_user_agent,
    qualified_versions,
    register_adapter,
    resolve_default_agent,
)
from demiflow.forge.runtime.agents.registry import _ADAPTERS
from demiflow.forge.runtime.sandbox.model_channel import proxy_environment
from demiflow.forge.schema import ForgeError
from demiflow.forge.wire import Transport


@dataclass(frozen=True)
class _Limits:
    frame_bytes: int = 1024 * 1024
    output_bytes: int = 16 * 1024 * 1024
    stderr_bytes: int = 256 * 1024


class Wire:
    def __init__(self) -> None:
        self.messages: list[dict] = []

    def send(self, value: dict) -> None:
        self.messages.append(value)

    def request(self, method: str, params: dict) -> str:
        self.messages.append({'method': method, 'params': params})
        return '1'


def _make_fake_codex_executable(tmp_path: Path) -> Path:
    fixture = Path(__file__).with_name('devchat_fake_provider.py')
    executable = tmp_path / 'fake-codex'
    executable.write_text(
        f'#!{sys.executable}\nimport runpy\nrunpy.run_path({str(fixture)!r}, run_name="__main__")\n'
    )
    executable.chmod(0o700)
    return executable


def test_registry_and_versions_qualification(monkeypatch):
    assert list_adapters() == ('codex', 'deepseek', 'generic_cli')
    assert isinstance(get_adapter('codex'), CodexAdapter)
    assert isinstance(get_adapter('deepseek'), DeepSeekAdapter)
    assert isinstance(get_adapter('generic_cli'), GenericCliAdapter)
    with pytest.raises(ForgeError):
        get_adapter('nonexistent-agent')

    assert resolve_default_agent({'deepseek': {'model': 'x'}}) == 'deepseek'
    assert resolve_default_agent(None) in {'codex', 'deepseek', 'generic_cli'}

    private = all_agent_private_paths({'deepseek': {'native_credentials': '/tmp/secret-cred.yaml'}})
    assert (Path.home() / '.codex').absolute() in private
    assert Path('/tmp/secret-cred.yaml') in private

    assert is_qualified('codex', '0.164.0')
    assert not is_qualified('codex', '9.9.9')
    assert is_qualified('deepseek', '0.2.1-rc.2')
    assert matches_user_agent('codex', 'codex-cli/0.164.0 (linux)', expected_version='0.164.0')
    assert not matches_user_agent('codex', 'codex-cli/0.164.0-beta.1', expected_version='0.164.0')

    monkeypatch.setenv('DEMIFLOW_CODEX_VERSIONS', '0.164.0, 0.170.0')
    assert qualified_versions('codex') == ('0.164.0', '0.170.0')
    assert is_qualified('codex', '0.170.0')


def test_adapter_settings_declare_each_client_connection_facts(tmp_path):
    from demiflow.forge import development
    from demiflow.forge.runtime.agents import AgentSettings

    assert CodexAdapter.settings == AgentSettings(label='Codex', efforts=('low', 'medium', 'high', 'xhigh'))
    assert DeepSeekAdapter.settings == AgentSettings(
        label='DeepSeek',
        efforts=('off', 'low', 'high', 'max'),
        default_base_url='https://api.deepseek.com',
        api_key_route='deepseek-official',
    )
    assert GenericCliAdapter.settings == AgentSettings(
        label='Generic CLI', efforts=('off', 'low', 'medium', 'high', 'xhigh', 'max'))
    # Hosts read the declared facts from forge.development (backed by runtime.session).
    for name in list_adapters():
        assert development.agent_settings(name) is get_adapter(name).settings
    with pytest.raises(ForgeError):
        development.agent_settings('nonexistent-agent')

    # Installation admission enforces exactly the declared efforts.
    exe = _make_fake_codex_executable(tmp_path)
    for adapter, version in ((CodexAdapter(), '0.164.0'), (DeepSeekAdapter(), '0.2.1-rc.2')):
        config = dict(executable=str(exe), version=version, model='fixture')
        for effort in ('off', 'low', 'medium', 'high', 'xhigh', 'max'):
            if effort in adapter.settings.efforts:
                adapter.validate_installation(dict(config, effort=effort))
            else:
                with pytest.raises(ForgeError, match='reasoning effort'):
                    adapter.validate_installation(dict(config, effort=effort))


def test_adapter_capabilities_and_launch_cleanups(tmp_path):
    codex = CodexAdapter()
    assert codex.capabilities == AgentCapabilities(
        supports_resume=True,
        supports_compact=True,
        supports_pre_tool_approval=True,
        supports_steer=True,
        uses_rpc_model_broker=False,
    )
    deepseek = DeepSeekAdapter()
    assert deepseek.capabilities == AgentCapabilities(
        supports_resume=True,
        supports_compact=True,
        supports_pre_tool_approval=False,
        supports_steer=False,
        uses_rpc_model_broker=True,
    )

    exe = _make_fake_codex_executable(tmp_path)
    shim_dir = tmp_path / 'shims'
    shim_dir.mkdir()
    py_bin = Path(sys.executable)
    cfg = {
        'executable': str(exe),
        'version': '0.164.0',
        'model': 'fixture',
        'credential_env': 'TEST_UPSTREAM_SECRET',
        'base_url': 'https://upstream.example/v1',
        '_cell_bin': '/legacy/cell/bin',
    }
    spec = codex.prepare_launch(
        cfg,
        home=tmp_path / 'codex-home',
        cwd=tmp_path,
        role='readonly',
        project_python=py_bin,
        shim_bin=shim_dir,
        model_boundary={'token': 'a' * 64},
    )
    cmd_joined = ' '.join(spec.command)
    assert 'sandbox_mode="danger-full-access"' in cmd_joined
    assert 'mcp_servers={}' in cmd_joined
    assert '/legacy/cell/bin' not in cmd_joined
    assert 'DEMIFLOW_CONTROL_ENDPOINT' not in cmd_joined
    assert 'DEMIFLOW_CONTROL_ENDPOINT' not in spec.env
    assert 'TEST_UPSTREAM_SECRET' not in spec.env
    assert 'upstream.example' not in cmd_joined
    assert spec.env['DEMIFLOW_MODEL_TOKEN'] == 'a' * 64
    assert spec.env['DEMIFLOW_AGENT_ROLE'] == 'readonly'
    assert spec.env['DEMIFLOW_READONLY'] == '1'
    assert str(shim_dir) in cmd_joined
    assert str(py_bin) in cmd_joined


def test_codex_approvals_no_expansion_and_foreign_events(tmp_path):
    wire = Wire()
    provider = CodexProtocol(wire, {'model': 'fixture'}, {'root': str(tmp_path), 'writes': ['code.py']})
    provider.thread = 'thread'
    provider.turn = 'turn'
    params = {
        'threadId': 'thread',
        'turnId': 'turn',
        'itemId': 'cmd',
        'command': 'python test.py',
        'cwd': str(tmp_path),
    }
    event = {'method': 'item/commandExecution/requestApproval', 'id': 1, 'params': params}
    kind, request = provider.event(event)[0]
    assert kind == 'approval.requested'
    assert CodexProtocol.answer(request, 'allow_once') == {'decision': 'accept'}
    assert CodexProtocol.answer(request, {'allow': True}) == {'decision': 'accept'}

    params['additionalPermissions'] = {'network': {'enabled': True}}
    request = provider.event(event)[0][1]
    assert not request['allow_once']
    with pytest.raises(ForgeError):
        CodexProtocol.answer(request, 'allow_once')
    assert CodexProtocol.answer(request, 'deny') == {'decision': 'decline'}

    params['turnId'] = 'foreign'
    with pytest.raises(ForgeError, match='identity'):
        provider.event(event)
    assert (
        provider.event({
            'method': 'item/completed',
            'params': {
                'threadId': 'thread',
                'turnId': 'turn',
                'item': {'type': 'reasoning', 'id': 'private', 'text': 'DO NOT KEEP'},
            },
        })
        == []
    )


def test_codex_writable_approves_empty_pipeline_project_and_rejects_protected(tmp_path):
    impl = CodexProtocol(
        Wire(),
        {'model': 'fixture'},
        {
            'root': str(tmp_path),
            'kind': 'pipeline',
            'phase': 'implementation',
            'writes': [],
            'protected': ['docs/lock.md'],
        },
    )
    assert impl.writable('flows/demo.py')
    assert impl.writable('pyproject.toml')
    assert impl.writable('.env.example')
    assert impl.writable(str(tmp_path / 'operators' / 'ops.py'))
    for bad in (
        '.env',
        '.env.local',
        '.env.prod',
        '.forge/state.json',
        'workspace.json',
        'AGENTS.md',
        'PIPELINE_SPEC.md',
        'packages/pkg/a.py',
        '.forge/index.sqlite',
        'docs/lock.md',
        '../escape.py',
        '/etc/passwd',
    ):
        assert not impl.writable(bad), bad
    ro = CodexProtocol(
        Wire(),
        {'model': 'fixture'},
        {
            'root': str(tmp_path),
            'kind': 'pipeline',
            'phase': 'implementation',
            'writes': [],
            'readonly': True,
        },
    )
    assert not ro.writable('flows/demo.py')
    design = CodexProtocol(
        Wire(),
        {'model': 'fixture'},
        {'root': str(tmp_path), 'kind': 'pipeline', 'phase': 'design', 'writes': ['README.md']},
    )
    assert design.writable('README.md') and not design.writable('flows/demo.py')


def test_codex_keeps_public_summary_but_never_private_reasoning(tmp_path):
    provider = CodexProtocol(Wire(), {'model': 'fixture'}, {'root': str(tmp_path), 'writes': ['code.py']})
    provider.thread = 'thread'
    provider.turn = 'turn'

    def emit(method: str, **values):
        return provider.event(dict(method=method, params=dict(threadId='thread', turnId='turn', **values)))

    delta = emit('item/reasoning/summaryTextDelta', itemId='reason', summaryIndex=0, delta='Check the project.')[0]
    assert delta[0] == 'message.delta' and delta[1]['channel'] == 'summary'
    assert emit('item/reasoning/textDelta', itemId='reason', contentIndex=0, delta='PRIVATE') == []
    assert emit('item/started', item=dict(type='reasoning', id='reason', summary=[], content=['PRIVATE'])) == []
    completed = emit(
        'item/completed',
        item=dict(type='reasoning', id='reason', summary=['Check the project.'], content=['PRIVATE']),
    )[0]
    assert completed[0] == 'message.completed' and completed[1]['item_id'] == delta[1]['item_id']
    assert 'PRIVATE' not in json.dumps(completed)
    for index in (-1, 128, True):
        with pytest.raises(ForgeError):
            emit('item/reasoning/summaryTextDelta', itemId='reason', summaryIndex=index, delta='Invalid')


def test_codex_driver_live_session_turn_events_and_compaction(tmp_path):
    exe = _make_fake_codex_executable(tmp_path)
    project = tmp_path / 'project'
    project.mkdir()
    home = tmp_path / 'home'
    cfg = {'executable': str(exe), 'version': '0.164.0', 'model': 'fixture', 'effort': 'xhigh'}
    adapter = CodexAdapter()
    assert adapter.validate_installation(cfg)['agent'] == 'codex'

    spec = adapter.prepare_launch(cfg, home=home, cwd=project, role='readonly')
    proc = subprocess.Popen(
        spec.command,
        cwd=spec.cwd,
        env=spec.env,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    events: list[AgentEvent] = []
    driver = adapter.create_driver(proc, spec, cfg, on_event=events.append)
    try:
        sid = driver.start_or_resume()
        assert sid == 'thread-fixture'
        out = driver.send_turn('public summary fixture')
        assert out.session_id == 'thread-fixture'
        assert not out.interrupted
        assert 'Long final answer start.' in out.output_text
        assert 'PRIVATE REASONING' not in out.output_text
        kinds = [e.kind for e in events]
        assert 'session.started' in kinds
        assert 'message.delta' in kinds
        assert 'message.completed' in kinds
        assert 'tool.started' in kinds
        assert 'item.updated' in kinds
        assert 'turn.completed' in kinds
    finally:
        driver.close()
        proc.terminate()
        proc.wait(timeout=5)

    compacted = adapter.run_compaction(
        cfg,
        home=tmp_path / 'compact-home',
        cwd=project,
        session_id='thread-fixture',
        launch_fn=lambda command, env, cwd: subprocess.Popen(
            command,
            cwd=cwd,
            env=env,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        ),
    )
    assert compacted['status'] == 'compacted' and compacted['agent'] == 'codex'

    assert is_internal_helper_symlink(
        Path('codex/tmp/arg0/codex-arg0-123/apply_patch'),
        exe.resolve(),
        str(exe),
    )
    assert not is_internal_helper_symlink(
        Path('codex/tmp/evil_link'),
        Path('/etc/passwd'),
        str(exe),
    )


def test_acp_capabilities_explicit_intervals_and_permission_context():
    wire = Wire()
    provider = DeepSeekProtocol(wire, {'model': 'fixture'}, {'root': '/tmp/project'})
    provider.open('Required source text')
    provider.opened({
        'sessionId': 'session',
        'configOptions': [{'id': 'model', 'currentValue': '["deepseek-official","fixture"]'}],
    })
    provider.start('Human task', 'submission')
    assert provider.turn == 'acp-interval:1'
    assert 'Required source text' in wire.messages[-1]['params']['prompt'][0]['text']

    thought = provider.event({
        'method': 'session/update',
        'params': {
            'sessionId': 'session',
            'update': {
                'sessionUpdate': 'agent_thought_chunk',
                'content': {'type': 'text', 'text': 'Public ACP progress'},
            },
        },
    })
    assert thought[0][0] == 'message.delta' and thought[0][1]['channel'] == 'process'
    assert thought[0][1]['text'] == 'Public ACP progress'

    request = {
        'method': 'session/request_permission',
        'id': 'p',
        'params': {
            'sessionId': 'session',
            'toolCall': {'toolCallId': 'call'},
            'options': [
                {'kind': 'allow_once', 'optionId': 'allow'},
                {'kind': 'reject_once', 'optionId': 'reject'},
            ],
        },
    }
    pending = provider.event(request)[0][1]
    assert not pending['allow_once']
    with pytest.raises(ForgeError):
        provider.answer(pending, 'allow_once')
    assert provider.answer(pending, 'deny')['outcome']['optionId'] == 'reject'

    tool_events = provider.event({
        'method': 'session/update',
        'params': {
            'sessionId': 'session',
            'update': {
                'sessionUpdate': 'tool_call',
                'toolCallId': 'call',
                'kind': 'execute',
                'rawInput': {'command': 'demiflow forge context --root .'},
            },
        },
    })
    assert tool_events[0][0] == 'tool.started'
    assert tool_events[1][0] == 'item.updated'
    assert provider.event(request)[0][1]['allow_once']

    ro_provider = DeepSeekProtocol(wire, {'model': 'fixture'}, {'root': '/tmp/project', 'readonly': True})
    ro_provider.thread = 'session'
    ro_provider.event({
        'method': 'session/update',
        'params': {
            'sessionId': 'session',
            'update': {
                'sessionUpdate': 'tool_call',
                'toolCallId': 'read-call',
                'kind': 'read',
                'rawInput': {'path': 'flows/main.py'},
            },
        },
    })
    ro_provider.event({
        'method': 'session/update',
        'params': {
            'sessionId': 'session',
            'update': {
                'sessionUpdate': 'tool_call',
                'toolCallId': 'edit-call',
                'kind': 'edit',
                'rawInput': {'path': 'flows/main.py'},
            },
        },
    })
    assert ro_provider.event({**request, 'params': {**request['params'], 'toolCall': {'toolCallId': 'read-call'}}})[0][1]['allow_once']
    assert not ro_provider.event({**request, 'params': {**request['params'], 'toolCall': {'toolCallId': 'edit-call'}}})[0][1]['allow_once']

    provider.interrupt()
    assert wire.messages[-1]['method'] == 'session/cancel'
    provider.close_request()
    assert wire.messages[-1]['method'] == 'session/close'
    assert provider.completion({'stopReason': 'cancelled'})['status'] == 'cancelled'
    with pytest.raises(ForgeError):
        provider.event({'method': 'session/update', 'params': {'sessionId': 'other'}})


def test_acp_public_messages_are_separate_across_processes_tools_and_channels():
    def fresh(submission: str) -> DeepSeekProtocol:
        provider = DeepSeekProtocol(Wire(), {'model': 'fixture'}, {'root': '/tmp/project'}, saved_session='same-session')
        provider.start('New requirement', submission)
        return provider

    def chunk(provider: DeepSeekProtocol, kind: str = 'agent_message_chunk', message_id: str | None = None) -> dict:
        update: dict = dict(sessionUpdate=kind, content=dict(type='text', text='Visible provider text'))
        if message_id is not None:
            update['messageId'] = message_id
        return provider.event(dict(method='session/update', params=dict(sessionId='same-session', update=update)))[0][1]

    first = fresh('first-submission')
    second = fresh('second-submission')
    assert first.turn == second.turn == 'acp-interval:1'
    initial = chunk(first)
    assert initial['item_id'] == chunk(first)['item_id']
    assert initial['item_id'] != chunk(second)['item_id']
    first.event(
        dict(
            method='session/update',
            params=dict(
                sessionId='same-session',
                update=dict(sessionUpdate='tool_call', toolCallId='tool', title='Inspect data', status='completed'),
            ),
        )
    )
    final = chunk(first)
    assert final['item_id'] != initial['item_id']
    thought = chunk(first, 'agent_thought_chunk', 'provider-message')
    answer = chunk(first, message_id='provider-message')
    assert thought['channel'] == 'process' and answer['channel'] == 'answer'
    assert thought['item_id'] != answer['item_id']
    assert chunk(first, message_id='next-message')['item_id'] != answer['item_id']


def test_transport_predecode_wide_frame_and_aggregate_flood():
    p = subprocess.Popen(
        [sys.executable, '-c', 'import sys,time;sys.stdout.write("x"*2000);sys.stdout.flush();time.sleep(10)'],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    transport = Transport(p, _Limits(frame_bytes=1024))
    try:
        with pytest.raises(ForgeError, match='frame'):
            until = time.monotonic() + 2
            while time.monotonic() < until:
                transport.poll(0.1)
    finally:
        p.kill()
        p.wait()
        transport.close()


def test_deepseek_native_credential_isolation_and_readonly_profile(tmp_path):
    adapter = DeepSeekAdapter()
    root = tmp_path / 'project'
    root.mkdir()
    credential = tmp_path / 'native-auth.yaml'
    secret = 'fixture-secret-not-real'
    credential.write_text('version: 1\nrefs:\n  DEEPSEEK_API_KEY: ' + secret + '\n')
    credential.chmod(0o600)

    config = dict(
        executable=sys.executable,
        version='0.2.1-rc.2',
        model='deepseek-v4-flash',
        native_credentials=str(credential),
        _cell_bin='/legacy/cell/bin',
    )
    assert adapter.validate_installation(config)['agent'] == 'deepseek'
    before = credential.stat()

    dev_home = tmp_path / 'dev-home'
    dev_spec = adapter.prepare_launch(config, home=dev_home, cwd=root, role='developer')
    overlay = (dev_home / 'dsh/profiles/devchat/cordis.patch.yml').read_text()
    assert secret not in overlay and secret not in json.dumps(dev_spec.env)
    assert str(credential) in overlay
    assert '/legacy/cell/bin' not in dev_spec.env['PATH']
    assert dev_spec.env['DSH_HOME'] == str(dev_home / 'dsh')
    assert not (dev_home / 'dsh/.credentials.yaml').exists()
    assert credential.stat().st_mtime_ns == before.st_mtime_ns

    ro_home = tmp_path / 'ro-home'
    ro_spec = adapter.prepare_launch(config, home=ro_home, cwd=root, role='readonly')
    manifest = json.loads((ro_home / 'dsh/profiles/forge-readonly/package.json').read_text())
    assert manifest['dsh']['profile']['bundles'] == ['@deepseek-ai/dsh-base', '@deepseek-ai/dsh-acp-app']
    assert ro_spec.env['DEMIFLOW_AGENT_ROLE'] == 'readonly'
    assert ro_spec.env['DEMIFLOW_READONLY'] == '1'

    credential.chmod(0o644)
    with pytest.raises(ForgeError, match='private'):
        adapter.validate_installation(config)


@pytest.mark.parametrize('route', ['deepseek-official', 'deepseek-account'])
def test_model_broker_budget_reaches_native_adapter(tmp_path, route):
    adapter = DeepSeekAdapter()
    config = dict(
        executable=sys.executable,
        version='0.2.1-rc.2',
        model='fixture',
        model_provider=route,
        native_credentials=str(tmp_path / 'credentials.yaml'),
        effort='high',
    )
    author_home = tmp_path / 'author'
    adapter.prepare_launch(config, home=author_home, cwd=tmp_path)
    author_rows = json.loads((author_home / 'dsh/profiles/devchat/cordis.patch.yml').read_text())
    assert not any('streamIdleTimeoutMs' in row.get('config', {}) for row in author_rows)

    broker_home = tmp_path / 'review-broker'
    adapter.launch_model_broker(dict(config, _request_seconds=2700), broker_home, tmp_path)
    rows = json.loads((broker_home / 'dsh/profiles/devchat-model-broker/cordis.patch.yml').read_text())
    native = next(
        row['config']
        for row in rows
        if row.get('id') == ('llm-deepseek-account' if route == 'deepseek-account' else 'llm-deepseek')
    )
    assert native['streamIdleTimeoutMs'] == 2700000
    assert native['reasoningEffort'] == 'high'


def test_proxy_opt_in_and_console_diagnostics_do_not_pollute_acp(monkeypatch):
    monkeypatch.setenv('HTTPS_PROXY', 'http://fixture-proxy.invalid:8080')
    monkeypatch.setenv('UNRELATED_SECRET', 'not-passed')
    assert proxy_environment({}) == {}
    selected = proxy_environment({'inherit_proxy': True})
    assert selected['HTTPS_PROXY'] == 'http://fixture-proxy.invalid:8080'
    assert 'UNRELATED_SECRET' not in selected

    node = shutil.which('node') or '/yzp/zhaozy/yangzepeng/0905/.dsh/node/bin/node'
    if not Path(node).is_file():
        pytest.skip('Node not installed')
    preload = asset_path('deepseek_stdio.cjs')
    assert preload.parent.name == 'assets'
    result = subprocess.run(
        [
            node,
            '--require',
            str(preload),
            '-e',
            'console.info("native catalog diagnostic");'
            'process.stdout.write(JSON.stringify({jsonrpc:"2.0",id:"probe",result:{}})+"\\n")',
        ],
        capture_output=True,
        timeout=10,
        check=True,
    )
    assert json.loads(result.stdout)['id'] == 'probe'
    assert result.stderr == b'native catalog diagnostic\n'


def test_adapters_apply_only_the_proxy_environment_handed_over_by_the_session(tmp_path, monkeypatch):
    """Clients and the model broker take the proxies `runtime.session` computed; adapters never read host proxies."""
    monkeypatch.setenv('HTTPS_PROXY', 'http://host-proxy.invalid:8080')
    handed = {'HTTPS_PROXY': 'http://session-proxy.invalid:8080'}
    project = tmp_path / 'project'
    project.mkdir()
    generic_cli = tmp_path / 'fake-agent'
    generic_cli.write_text(f'#!{sys.executable}\n')
    generic_cli.chmod(0o700)
    configs = (
        (CodexAdapter(), dict(executable=str(_make_fake_codex_executable(tmp_path)), version='0.164.0', model='fixture')),
        (GenericCliAdapter(), dict(executable=str(generic_cli), model='fixture')),
        (DeepSeekAdapter(), dict(executable=sys.executable, version='0.2.1-rc.2', model='fixture')),
    )
    for adapter, config in configs:
        direct = adapter.prepare_launch(dict(config, inherit_proxy=True), home=tmp_path / adapter.name / 'direct',
                                        cwd=project, proxy_environment=handed)
        assert direct.env['HTTPS_PROXY'] == 'http://session-proxy.invalid:8080'
        bare = adapter.prepare_launch(dict(config, inherit_proxy=True), home=tmp_path / adapter.name / 'bare', cwd=project)
        assert 'HTTPS_PROXY' not in bare.env
    for adapter, config in configs[:2]:
        channel = adapter.prepare_launch(dict(config), home=tmp_path / adapter.name / 'channel', cwd=project,
                                         model_boundary={'token': 'a' * 64}, proxy_environment=handed)
        assert 'HTTPS_PROXY' not in channel.env
    _, broker_env = DeepSeekAdapter().launch_model_broker(
        dict(configs[2][1], inherit_proxy=True), tmp_path / 'broker', project, proxy_environment=handed)
    assert broker_env['HTTPS_PROXY'] == 'http://session-proxy.invalid:8080'
    assert broker_env['NODE_USE_ENV_PROXY'] == '1'


def test_generic_cli_adapter_jsonl_and_plaintext_drivers(tmp_path):
    adapter = get_adapter('generic_cli')
    assert isinstance(adapter, GenericCliAdapter)

    project = tmp_path / 'project'
    project.mkdir()

    jsonl_cli = tmp_path / 'fake-jsonl-agent'
    jsonl_cli.write_text(
        f'#!{sys.executable}\n'
        'import json, os, sys\n'
        'prompt = sys.stdin.read()\n'
        'role = os.environ.get("DEMIFLOW_AGENT_ROLE", "")\n'
        'for frame in [\n'
        '    {"type": "session.started", "session_id": "gen-sess-42"},\n'
        '    {"type": "tool.started", "id": "t1", "command": "demiflow forge context --root ."},\n'
        '    {"type": "tool.completed", "id": "t1", "exitCode": 0},\n'
        '    {"type": "file.changed", "paths": ["flows/pipeline.py"]},\n'
        '    {"type": "message.delta", "text": "Hello "},\n'
        '    {"type": "message.completed", "text": f"Role={role}; PromptLen={len(prompt.strip())}"},\n'
        '    {"type": "usage.observed", "usage": {"input_tokens": 12, "output_tokens": 8}},\n'
        '    {"type": "turn.completed", "status": "completed"},\n'
        ']:\n'
        '    print(json.dumps(frame), flush=True)\n'
    )
    jsonl_cli.chmod(0o700)

    jsonl_cfg = {
        'executable': str(jsonl_cli),
        'command_template': ['{executable}', '--model', '{model}', '--role', '{role}'],
        'model': 'custom-coder-v1',
        'output_format': 'jsonl',
    }
    assert adapter.validate_installation(jsonl_cfg)['agent'] == 'generic_cli'
    spec = adapter.prepare_launch(
        jsonl_cfg,
        home=tmp_path / 'gen-home-1',
        cwd=project,
        role='readonly',
        model_boundary={'token': 'b' * 64},
    )
    assert spec.command == [str(jsonl_cli), '--model', 'custom-coder-v1', '--role', 'readonly']
    assert spec.env['DEMIFLOW_AGENT_ROLE'] == 'readonly'
    assert spec.env['DEMIFLOW_MODEL_TOKEN'] == 'b' * 64

    events: list[AgentEvent] = []
    proc = subprocess.Popen(
        spec.command,
        cwd=spec.cwd,
        env=spec.env,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    driver = adapter.create_driver(proc, spec, jsonl_cfg, on_event=events.append)
    try:
        out = driver.send_turn('Review candidate flows/pipeline.py')
        assert out.session_id == 'gen-sess-42'
        assert 'Role=readonly;' in out.output_text
        assert out.changed_files == ('flows/pipeline.py',)
        assert out.usage == {'input_tokens': 12, 'output_tokens': 8}
        assert not out.interrupted
        observed_kinds = [e.kind for e in events]
        for expected_kind in (
            'session.started',
            'tool.started',
            'tool.completed',
            'file.changed',
            'message.delta',
            'message.completed',
            'usage.observed',
            'turn.completed',
        ):
            assert expected_kind in observed_kinds
    finally:
        driver.close()

    text_cli = tmp_path / 'fake-text-agent'
    text_cli.write_text(
        f'#!{sys.executable}\n'
        'import sys\n'
        'body = sys.stdin.read()\n'
        'if "FAIL_NOW" in body:\n'
        '    sys.stderr.write("fatal cli failure\\n")\n'
        '    sys.exit(2)\n'
        'sys.stdout.write("Plain CLI summary: " + body.strip())\n'
    )
    text_cli.chmod(0o700)
    text_cfg = {'command_template': [str(text_cli)], 'model': 'plain-v1', 'output_format': 'text'}
    text_spec = adapter.prepare_launch(text_cfg, home=tmp_path / 'gen-home-2', cwd=project, role='developer')

    proc_ok = subprocess.Popen(
        text_spec.command,
        cwd=text_spec.cwd,
        env=text_spec.env,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    drv_ok = adapter.create_driver(proc_ok, text_spec, text_cfg)
    try:
        res_ok = drv_ok.send_turn('Build pipeline')
        assert res_ok.output_text == 'Plain CLI summary: Build pipeline'
        assert not res_ok.interrupted
    finally:
        drv_ok.close()

    proc_fail = subprocess.Popen(
        text_spec.command,
        cwd=text_spec.cwd,
        env=text_spec.env,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    drv_fail = adapter.create_driver(proc_fail, text_spec, text_cfg)
    try:
        with pytest.raises(ForgeError, match='fatal cli failure'):
            drv_fail.send_turn('FAIL_NOW')
    finally:
        drv_fail.close()

    class CustomCliAdapter(GenericCliAdapter):
        name = 'custom_test_cli'

    try:
        register_adapter(CustomCliAdapter())
        assert 'custom_test_cli' in list_adapters()
    finally:
        _ADAPTERS.pop('custom_test_cli', None)


def test_deepseek_driver_live_acp_session_and_compaction(tmp_path):
    fake_dsh = tmp_path / 'fake-dsh'
    fake_dsh.write_text(
        f'#!{sys.executable}\n'
        'import json, sys\n'
        'is_compact = "devchat-compact" in sys.argv\n'
        'for raw in sys.stdin:\n'
        '    msg = json.loads(raw)\n'
        '    mid = msg.get("id")\n'
        '    method = msg.get("method")\n'
        '    params = msg.get("params", {})\n'
        '    if method == "initialize":\n'
        '        if is_compact:\n'
        '            res = {"protocolVersion": 1, "agentInfo": {"name": "demiflow-deepseek-compaction", "version": "1"}}\n'
        '        else:\n'
        '            res = {\n'
        '                "protocolVersion": 1,\n'
        '                "agentInfo": {"name": "deepseek-harness-acp", "version": "0.2.1-rc.2"},\n'
        '                "agentCapabilities": {"sessionCapabilities": {"resume": {}, "close": {}}},\n'
        '            }\n'
        '        print(json.dumps({"jsonrpc": "2.0", "id": mid, "result": res}), flush=True)\n'
        '    elif method in ("session/new", "session/resume"):\n'
        '        sid = params.get("sessionId", "session-live-1")\n'
        '        res = {"sessionId": sid, "configOptions": [{"id": "model", "currentValue": "[\\"deepseek-official\\",\\"fixture\\"]"}]}\n'
        '        print(json.dumps({"jsonrpc": "2.0", "id": mid, "result": res}), flush=True)\n'
        '    elif method == "session/prompt":\n'
        '        sid = params["sessionId"]\n'
        '        text_in = params["prompt"][0]["text"]\n'
        '        print(json.dumps({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": sid, "update": {"sessionUpdate": "tool_call", "toolCallId": "tc1", "kind": "read", "status": "in_progress", "rawInput": {"path": "flows/a.py"}}}}), flush=True)\n'
        '        print(json.dumps({"jsonrpc": "2.0", "id": "perm-1", "method": "session/request_permission", "params": {"sessionId": sid, "toolCall": {"toolCallId": "tc1"}, "options": [{"kind": "allow_once", "optionId": "opt-allow"}, {"kind": "reject_once", "optionId": "opt-deny"}]}}), flush=True)\n'
        '    elif method is None and msg.get("id") == "perm-1":\n'
        '        print(json.dumps({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": "session-live-1", "update": {"sessionUpdate": "tool_call_update", "toolCallId": "tc1", "status": "completed"}}}), flush=True)\n'
        '        print(json.dumps({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": "session-live-1", "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "{\\"verdict\\": \\"pass\\"}"}}}}), flush=True)\n'
        '        print(json.dumps({"jsonrpc": "2.0", "id": "client-3", "result": {"stopReason": "end_turn"}}), flush=True)\n'
        '    elif method == "session/compact":\n'
        '        print(json.dumps({"jsonrpc": "2.0", "id": mid, "result": {"status": "compacted", "shadowed_items": 3}}), flush=True)\n'
        '    elif method == "session/close":\n'
        '        print(json.dumps({"jsonrpc": "2.0", "id": mid, "result": {}}), flush=True)\n'
    )
    fake_dsh.chmod(0o700)

    project = tmp_path / 'project'
    project.mkdir()
    cfg = {'executable': str(fake_dsh), 'version': '0.2.1-rc.2', 'model': 'fixture'}
    adapter = DeepSeekAdapter()
    spec = adapter.prepare_launch(cfg, home=tmp_path / 'ds-home', cwd=project, role='readonly')
    proc = subprocess.Popen(
        spec.command,
        cwd=spec.cwd,
        env=spec.env,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    events: list[AgentEvent] = []
    driver = adapter.create_driver(proc, spec, cfg, on_event=events.append)
    try:
        out = driver.send_turn('Verify flows/a.py')
        assert out.session_id == 'session-live-1'
        assert out.output_text == '{"verdict": "pass"}'
        assert not out.interrupted
        kinds = [e.kind for e in events]
        for expected in ('session.started', 'tool.started', 'approval.requested', 'tool.completed', 'message.delta', 'turn.completed'):
            assert expected in kinds
    finally:
        driver.close()
        proc.terminate()
        proc.wait(timeout=5)

    compacted = adapter.run_compaction(
        cfg,
        home=tmp_path / 'ds-compact-home',
        cwd=project,
        session_id='session-live-1',
        launch_fn=lambda command, env, cwd: subprocess.Popen(
            command,
            cwd=cwd,
            env=env,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        ),
    )
    assert compacted['status'] == 'compacted' and compacted['agent'] == 'deepseek'


def test_runtime_agents_strict_dependency_isolation():
    import ast
    import demiflow.forge.runtime.agents as agents_pkg

    pkg_dir = Path(agents_pkg.__file__).resolve().parent
    allowed_prefixes = (
        'demiflow.forge.runtime.agents',
        'demiflow.forge.io',
        'demiflow.forge.project_io',
        'demiflow.forge.schema',
        'demiflow.forge.wire',
    )
    for py_file in sorted(pkg_dir.glob('*.py')):
        tree = ast.parse(py_file.read_text(encoding='utf-8'), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name.startswith('demiflow'):
                        assert alias.name.startswith(allowed_prefixes), f'{py_file.name}: forbidden import {alias.name}'
            elif isinstance(node, ast.ImportFrom):
                if node.level == 0 and node.module and node.module.startswith('demiflow'):
                    assert node.module.startswith(allowed_prefixes), f'{py_file.name}: forbidden import {node.module}'



def test_deployment_requires_private_native_credentials_outside_development_projects(tmp_path):
    """As on main: a native credential reference must be a private file outside every development project."""
    from demiflow.workbench.conversations.policy import Deployment
    from test_forge_development_chat import configuration
    root, _, value = configuration(tmp_path)
    credential = tmp_path / 'native-auth.yaml'
    credential.write_text('version: 1\nrefs:\n  DEEPSEEK_API_KEY: fixture-secret-not-real\n')
    credential.chmod(0o600)
    provider = dict(executable=value['providers']['codex']['executable'], version='0.2.1-rc.2',
                    model='deepseek-v4-flash', native_credentials=str(credential))
    value['providers'] = {'deepseek': provider}
    Deployment(value)
    credential.chmod(0o644)
    with pytest.raises(ForgeError, match='private'):
        Deployment(value)
    inside = root / 'AGENTS.md'
    inside.chmod(0o600)
    provider['native_credentials'] = str(inside)
    with pytest.raises(ForgeError, match='outside development projects'):
        Deployment(value)
