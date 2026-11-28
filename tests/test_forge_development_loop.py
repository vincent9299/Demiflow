"""Engineering decisions and real subprocess feedback without a Workbench import."""
from __future__ import annotations

import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import textwrap
from typing import Any

import pytest

from demiflow.forge.review import review_project
try:
    from demiflow.forge.review import extract_report
except ImportError:
    from demiflow.forge.development.loop import extract_json_report as extract_report
from demiflow.forge.schema import ForgeError


ROOT = Path(__file__).resolve().parents[1]


def install_stage1_forge_runtime_if_needed() -> None:
    """Pure-Forge Stage-1 `runtime.session` fallback (zero `demiflow.workbench` imports).

    Skipped automatically in Stage 2 as soon as `runtime.session.open_session` is merged.
    """
    from demiflow.forge.runtime import session as session_pkg
    from demiflow.forge.runtime.session.contracts import (
        AgentEvent,
        ManagedSession,
        SessionCallbacks,
        SessionOptions,
        TurnResult,
    )

    if getattr(session_pkg.open_session, '__module__', '') != 'demiflow.forge.runtime.session':
        return

    expected_versions = {'codex': '0.164.0', 'deepseek': '0.2.1-rc.2'}

    def _list_session_agents() -> tuple[str, ...]:
        return tuple(sorted(expected_versions))

    def _resolve_session_agent(providers_config: dict[str, dict[str, Any]] | None = None) -> str:
        if providers_config:
            for name in providers_config:
                if name in expected_versions:
                    return name
        return 'codex'

    def _validate_session_agent(name: str, config: dict[str, Any]) -> dict[str, Any]:
        exe = Path(str(config.get('executable') or ''))
        if not exe.is_absolute() or not exe.is_file():
            raise ForgeError('Provider executable must be an installed absolute path')
        ver = config.get('version')
        exp = expected_versions.get(name)
        if exp and ver is not None and ver != exp:
            raise ForgeError('Provider version has not been qualified')
        return {'executable': str(exe), 'version': ver or exp or ''}

    class _Stage1CliSession(ManagedSession):
        def __init__(self, options: SessionOptions, callbacks: SessionCallbacks | None = None):
            self._options = options
            self._callbacks = callbacks
            self._agent = options.agent or _resolve_session_agent(options.providers_config)
            self._session_id: str | None = options.resume_session_id
            self._cfg = dict(options.agent_config or (options.providers_config or {}).get(self._agent) or {})
            self._model = str(self._cfg.get('model') or 'fixture')

        @property
        def session_id(self) -> str | None:
            return self._session_id

        @property
        def agent_name(self) -> str:
            return self._agent

        @property
        def sandbox_spec(self) -> Any:
            return self._options.author_sandbox_spec

        @property
        def compatibility_fingerprint(self) -> str:
            return f'{self._options.project_root}:{self._options.role}:{self._agent}'

        def send_turn(self, prompt: str, *, callbacks: SessionCallbacks | None = None, timeout_seconds: float | None = None) -> TurnResult:
            cb = callbacks or self._callbacks
            cfg = self._cfg
            exe = str(cfg['executable'])
            env = dict(os.environ)
            env.update(self._options.extra_env or {})
            if cfg.get('credential_env') and cfg['credential_env'] in os.environ:
                env[cfg['credential_env']] = os.environ[cfg['credential_env']]
            if self._agent == 'deepseek':
                node = cfg.get('node')
                cmd = ([str(node), exe] if node else [exe]) + ['--profile', str(cfg.get('profile') or 'headless'), '--json']
                if self._session_id:
                    cmd += ['--session-id', self._session_id]
                cmd += ['-']
            else:
                cmd = [exe, 'exec']
                if cfg.get('profile'):
                    cmd += ['--profile', str(cfg['profile'])]
                if cfg.get('model'):
                    cmd += ['--model', str(cfg['model'])]
                if self._session_id:
                    cmd += ['resume', self._session_id]
                cmd += ['--json', '--skip-git-repo-check', '-']

            proc = subprocess.Popen(
                cmd,
                cwd=str(self._options.project_root),
                env=env,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                start_new_session=True,
            )
            out_text = ''
            started = False
            completed = False
            final_seen = False
            try:
                stdout_data, _ = proc.communicate(input=prompt, timeout=timeout_seconds or 60.0)
                for raw in stdout_data.splitlines():
                    line = raw.strip()
                    if not line or line.startswith('[llm-deepseek-account]'):
                        continue
                    ev = json.loads(line)
                    kind = ev.get('type')
                    if kind in ('thread.started', 'session'):
                        sid = ev.get('thread_id') if kind == 'thread.started' else ev.get('sessionId')
                        self._session_id = sid
                        if cb and cb.on_event:
                            cb.on_event(AgentEvent('session.started', {'session_id': sid}))
                    elif kind == 'turn.started':
                        started = True
                    elif kind in ('item.started', 'item.completed', 'turn.completed'):
                        if kind == 'item.completed' and not started and isinstance(ev.get('item'), dict) and ev['item'].get('type') == 'error':
                            continue
                        item = ev.get('item') or {}
                        if item.get('type') == 'agent_message' and item.get('text'):
                            out_text = item['text']
                        if cb and cb.on_event:
                            cb.on_event(AgentEvent('message.completed' if item.get('text') else 'item.updated', {'item_id': 'm1', 'text': out_text}))
                        if kind == 'turn.completed':
                            completed = True
                    elif kind == 'status' and ev.get('phase') == 'turn_end':
                        if (ev.get('reason') or {}).get('kind') == 'completed':
                            completed = True
                            if cb and cb.on_event:
                                cb.on_event(AgentEvent('turn.completed', {}))
                    elif kind == 'final':
                        out_text = ev.get('text', '')
                        final_seen = True
                if proc.returncode != 0 or not completed or not self._session_id or (self._agent == 'deepseek' and not final_seen):
                    raise ForgeError('Native author ended without a complete receipt', code='inspection_incomplete')
                return TurnResult(
                    session_id=self._session_id,
                    agent_name=self._agent,
                    model=self._model,
                    output_text=out_text,
                    interrupted=False,
                    cleanup='complete',
                )
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=5)

        def close(self) -> str:
            return 'complete'

    session_pkg.list_session_agents = _list_session_agents  # type: ignore[attr-defined]
    session_pkg.resolve_session_agent = _resolve_session_agent  # type: ignore[attr-defined]
    session_pkg.validate_session_agent = _validate_session_agent  # type: ignore[attr-defined]
    session_pkg.all_session_private_paths = lambda _cfg=None: ()  # type: ignore[attr-defined]
    session_pkg.session_agent_runtime_paths = lambda _name, _cfg: ()  # type: ignore[attr-defined]
    session_pkg.open_session = lambda options, callbacks=None: _Stage1CliSession(options, callbacks=callbacks)


def response_for(prompt, *, blocker=False):
    body = json.loads(prompt.split('\n\n')[-1])
    checks = []
    for name, value in body['files'].items():
        if value['role'] != 'target':
            continue
        side = 'after' if value.get('after') else 'before'
        line = next(row for row in value[side].splitlines() if row.partition(' | ')[2].strip())
        number, _, quote = line.partition(' | ')
        checks.append(dict(topic='intent', path=name, side=side, line=int(number), quote=quote, reason='Checked goal.'))
    findings = []
    if blocker:
        findings.append(dict(checks[0], severity='blocking', trigger='fixture input', impact='incorrect value', suggestion='correct value'))
    return dict(provider='fixture', model='deterministic', session_id='review-session',
                report=dict(checks=checks, findings=findings, gaps=[]))


def test_twenty_eight_targets_all_receive_citations_and_one_candidate(tmp_path):
    (tmp_path / 'operators').mkdir()
    paths = [f'operators/p{i}.py' for i in range(28)]
    for name in paths:
        (tmp_path / name).write_text('def run(row): return row\n')
    calls = []

    def reviewer(prompt):
        calls.append(prompt)
        return response_for(prompt)

    result = review_project(tmp_path, goal='Keep every source covered', paths=paths, reviewer=reviewer)
    assert result['status'] == 'passed' and result['complete'] and result['current']
    assert {row['path'] for row in result['checks']} == set(paths)
    assert len(calls) == 3
    assert result['budget']['calls'] == 34 - len(calls)


def test_malformed_finding_keeps_verified_blocker_and_cannot_pass(tmp_path):
    (tmp_path / 'source.py').write_text('value = 1\n')
    calls = []

    def reviewer(prompt):
        if not calls:
            report = response_for(prompt, blocker=True)
            report['report']['findings'].append(dict(report['report']['findings'][0], severity='high'))
            calls.append(report)
        return calls[0]

    result = review_project(tmp_path, goal='Fix the value', paths=['source.py'], reviewer=reviewer)
    assert result['status'] == 'invalid' and not result['complete']
    assert len(result['findings']) == 1 and result['findings'][0]['severity'] == 'blocking'
    assert result['budget']['calls'] == 32 and result['diagnostics']


def test_shared_flow_dependency_findings_are_deduplicated_across_units(tmp_path):
    from demiflow.forge.project import initialize_project
    from demiflow.forge.development.check import register_flow
    root = tmp_path / 'project'
    initialize_project(root, name='shared-review')
    (root / 'flows').mkdir(exist_ok=True)
    (root / 'operators').mkdir(exist_ok=True)
    shared = 'operators/shared.py'
    (root / shared).write_text(
        'def normalize(row):\n'
        '    """Normalize value.\n\n'
        '    Example:\n'
        '        输入: {"id": 1}\n'
        '        输出: {"id": 1, "value": 0}\n'
        '    """\n'
        '    return dict(row, value=0)\n'
        + '# shared context\n' * 2000
    )
    paths = [shared]
    for i in range(14):
        name = f'flows/flow_{i}.py'
        (root / name).write_text(
            'from demiflow.data import from_items\n'
            'from operators.shared import normalize\n'
            'def run():\n'
            '    return from_items([{"id": 1}]).map(normalize).materialize()\n'
        )
        register_flow(root, name + ':run')
        paths.append(name)
    repeated = []

    def reviewer(prompt):
        response = response_for(prompt)
        cited = next((check for check in response['report']['checks'] if check['path'] == shared), None)
        if cited:
            repeated.append(cited)
            response['report']['findings'] = [dict(
                cited, severity='blocking', trigger='input row',
                impact='Incorrect value', suggestion='Fix the shared mapping; review unit ' + str(len(repeated)),
            )]
        return response

    result = review_project(root, goal='All flows preserve the correct value', paths=paths, reviewer=reviewer)
    assert result['status'] == 'invalid' and result['complete'] and result['current']
    assert len(repeated) >= 2 and len(result['findings']) == 1
    assert set(paths) <= {check['path'] for check in result['checks']}


def test_explanatory_json_fence_is_unambiguous_and_multiple_objects_are_rejected():
    assert extract_report('评审结果如下：\r\n```json\r\n{"checks": []}\r\n```\n结束') == {'checks': []}
    with pytest.raises(ForgeError):
        extract_report('{"checks": []}\n{"checks": [1]}')
    with pytest.raises(ForgeError):
        extract_report('{"checks": [{"reason": "broken"}]')


def test_different_operation_directories_share_physical_writer_admission(tmp_path):
    from demiflow.forge.development_state import claim_writer, retire_writer, start_writer
    root = tmp_path / 'project'
    child = root / 'nested'
    child.mkdir(parents=True)
    roots = [tmp_path / 'state-a', tmp_path / 'state-b']
    handles = []
    key = None
    try:
        for directory in roots:
            directory.mkdir(mode=0o700)
            stream = (directory / 'unit').open('xb')
            fcntl.flock(stream, fcntl.LOCK_SH)
            handles.append(stream)

        def claim(project, index):
            unit = roots[index] / 'unit'
            info = unit.stat()
            return claim_writer(project, str(roots[index]), unit, dict(device=info.st_dev, inode=info.st_ino))

        key = claim(root, 0)
        start_writer(key)
        for project in (root, child):
            with pytest.raises(ForgeError, match='active or unresolved'):
                claim(project, 1)
        handles[0].close()
        # An unlocked unit does not prove a completed author interval.
        with pytest.raises(ForgeError):
            claim(root, 1)
        assert not retire_writer(key, terminal=True, cleanup='unknown')
        assert retire_writer(key, terminal=True, cleanup='complete')
        key = claim(child, 1)
    finally:
        if key:
            retire_writer(key, terminal=True, cleanup='complete')
        for stream in handles:
            stream.close()


@pytest.fixture
def cli_project(tmp_path):
    from demiflow.forge.project import initialize_project
    from demiflow.forge.development.check import register_flow
    root = tmp_path / 'project'
    initialize_project(root, name='loop-fixture')
    for role in ('flows', 'operators'):
        (root / role).mkdir(exist_ok=True)
    (root / 'flows/main.py').write_text("from demiflow.data import from_items\ndef run():\n    return from_items([{'id': 1}]).materialize()\n")
    (root / 'operators/value.py').write_text(
        '__demiflow_operators__ = ["normalize"]\n'
        'def normalize(row):\n'
        '    """Normalize value.\n\n'
        '    Example:\n'
        '        {"id": 1} -> {"id": 1, "value": 2}\n'
        '    """\n'
        '    return dict(row, value=0)\n'
    )
    register_flow(root, 'flows/main.py:run')
    author = tmp_path / 'author'
    author.write_text('#!' + sys.executable + '\n' + textwrap.dedent('''
        import json, os, sys
        from pathlib import Path

        sid = '11111111-2222-3333-4444-555555555555'

        def apply_edit(resumed, prompt, cwd_path):
            if resumed:
                assert '独立评审阻断' in prompt
            with open(os.environ['FORGE_TEST_LOG'], 'a') as log:
                log.write(json.dumps(dict(session=sid, resumed=resumed, prompt=prompt)) + '\\n')
            if os.environ.get('FORGE_TEST_UNCERTAIN'):
                raise SystemExit(2)
            value = 2 if resumed else 1
            (cwd_path / 'operators/value.py').write_text(
                '__demiflow_operators__ = ["normalize"]\\n'
                'def normalize(row):\\n'
                '    """Normalize value.\\n\\n'
                '    Example:\\n'
                '        {"id": 1} -> {"id": 1, "value": 2}\\n'
                '    """\\n'
                '    return dict(row, value=' + str(value) + ')\\n'
            )

        if 'app-server' in sys.argv:
            resumed_state = False
            cwd_path = Path.cwd()
            for line in sys.stdin:
                line = line.strip()
                if not line:
                    continue
                msg = json.loads(line)
                method = msg.get('method')
                params = msg.get('params') or {}
                if method == 'initialize':
                    print(json.dumps({'id': msg['id'], 'result': {'userAgent': 'codex/0.164.0'}}), flush=True)
                elif method == 'config/read':
                    print(json.dumps({'id': msg['id'], 'result': {'config': {
                        'features': {'apps': False, 'hooks': False, 'multi_agent': False, 'multi_agent_v2': False},
                        'shell_environment_policy': {'inherit': 'none'},
                        'web_search': 'disabled',
                    }}}), flush=True)
                elif method in ('config/batchWrite', 'config/mcpServer/reload'):
                    print(json.dumps({'id': msg['id'], 'result': {}}), flush=True)
                elif method == 'mcpServerStatus/list':
                    print(json.dumps({'id': msg['id'], 'result': {'data': []}}), flush=True)
                elif method == 'thread/start':
                    if params.get('cwd'):
                        cwd_path = Path(params['cwd'])
                    resumed_state = False
                    print(json.dumps({'id': msg['id'], 'result': {
                        'cwd': str(cwd_path), 'model': params.get('model', 'fixture'),
                        'approvalPolicy': 'on-request', 'sandbox': {'type': 'dangerFullAccess'},
                        'thread': {'id': sid},
                    }}), flush=True)
                elif method == 'thread/resume':
                    assert params.get('threadId') == sid
                    if params.get('cwd'):
                        cwd_path = Path(params['cwd'])
                    resumed_state = True
                    print(json.dumps({'id': msg['id'], 'result': {
                        'cwd': str(cwd_path), 'model': params.get('model', 'fixture'),
                        'approvalPolicy': 'on-request', 'sandbox': {'type': 'dangerFullAccess'},
                        'thread': {'id': sid},
                    }}), flush=True)
                elif method == 'turn/start':
                    prompt_text = (params.get('input') or [{}])[0].get('text', '')
                    apply_edit(resumed_state, prompt_text, cwd_path)
                    resumed_state = True
                    print(json.dumps({'id': msg['id'], 'result': {'turn': {'id': 'turn-1'}}}), flush=True)
                    print(json.dumps({'method': 'turn/started', 'params': {'threadId': sid, 'turn': {'id': 'turn-1'}}}), flush=True)
                    print(json.dumps({'method': 'item/completed', 'params': {
                        'threadId': sid, 'turnId': 'turn-1',
                        'item': {'id': 'ans', 'type': 'agentMessage', 'text': 'done'},
                    }}), flush=True)
                    print(json.dumps({'method': 'turn/completed', 'params': {'threadId': sid, 'turn': {'id': 'turn-1', 'status': 'completed'}}}), flush=True)
        else:
            prompt = sys.stdin.read()
            resumed = 'resume' in sys.argv
            if resumed:
                assert sys.argv[sys.argv.index('resume') + 1] == sid
            print(json.dumps(dict(type='thread.started', thread_id=sid)), flush=True)
            print(json.dumps(dict(type='item.completed', item=dict(type='error', message='startup diagnostic'))), flush=True)
            apply_edit(resumed, prompt, Path.cwd())
            print(json.dumps(dict(type='turn.started')), flush=True)
            print(json.dumps(dict(type='item.completed', item=dict(type='agent_message', text='done'))), flush=True)
            print(json.dumps(dict(type='turn.completed', usage={})), flush=True)
    '''))
    author.chmod(0o700)
    package = tmp_path / 'reviewer'
    (package / 'lib').mkdir(parents=True)
    (package / 'package.json').write_text(json.dumps({'name': '@deepseek-ai/dsh', 'version': '0.2.1-rc.2'}))
    (package / 'lib/bin.js').write_text('#!' + sys.executable + '\n' + textwrap.dedent('''
        import json, os, sys, uuid

        def build_report(prompt):
            data = json.loads(prompt.split('\\n\\n')[-1])
            checks, findings = [], []
            for path, source in data['files'].items():
                if source['role'] != 'target':
                    continue
                side = 'after' if source.get('after') else 'before'
                lines = source[side].splitlines()
                number, _, quote = lines[0].partition(' | ')
                checks.append(dict(topic='intent', path=path, side=side, line=int(number), quote=quote, reason='Checked fixture goal'))
                for row in lines:
                    if 'value=1)' in row:
                        number, _, quote = row.partition(' | ')
                        findings.append(dict(
                            severity='blocking', topic='intent', path=path, side=side, line=int(number),
                            quote=quote, trigger='fixture input', impact='value must be 2', suggestion='correct the value',
                        ))
            return json.dumps(dict(checks=checks, findings=findings, gaps=[]))

        first = sys.stdin.readline()
        if first.strip().startswith('{') and '"jsonrpc"' in first and '"initialize"' in first:
            session_id = 'session-' + str(uuid.uuid4())
            for raw in [first, *sys.stdin]:
                raw = raw.strip()
                if not raw:
                    continue
                msg = json.loads(raw)
                method = msg.get('method')
                params = msg.get('params') or {}
                if method == 'initialize':
                    print(json.dumps({'jsonrpc': '2.0', 'id': msg['id'], 'result': {
                        'protocolVersion': 1,
                        'agentInfo': {'name': 'deepseek-harness-acp'},
                        'agentCapabilities': {'sessionCapabilities': {'resume': {}, 'close': {}}},
                    }}), flush=True)
                elif method in ('session/new', 'session/resume'):
                    print(json.dumps({'jsonrpc': '2.0', 'id': msg['id'], 'result': {'sessionId': session_id, 'configOptions': []}}), flush=True)
                elif method == 'session/prompt':
                    text = (params.get('prompt') or [{}])[0].get('text', '')
                    report_text = build_report(text)
                    print(json.dumps({'jsonrpc': '2.0', 'method': 'session/update', 'params': {
                        'sessionId': session_id,
                        'update': {'sessionUpdate': 'agent_message_chunk', 'messageId': 'm1', 'content': {'type': 'text', 'text': report_text}},
                    }}), flush=True)
                    print(json.dumps({'jsonrpc': '2.0', 'id': msg['id'], 'result': {'stopReason': 'end_turn'}}), flush=True)
                elif method == 'session/close':
                    print(json.dumps({'jsonrpc': '2.0', 'id': msg['id'], 'result': {}}), flush=True)
        else:
            prompt = first + sys.stdin.read()
            report_text = build_report(prompt)
            for event in [
                dict(type='session', sessionId='session-' + str(uuid.uuid4()), cwd=os.getcwd()),
                dict(type='status', phase='turn_end', reason=dict(kind='completed')),
                dict(type='final', text=report_text),
            ]:
                print(json.dumps(event), flush=True)
    '''))
    (package / 'lib/bin.js').chmod(0o700)
    config = tmp_path / 'review.json'
    config.write_text(json.dumps(dict(
        executable=str(package / 'lib/bin.js'),
        node=sys.executable,
        model='fixture',
        version='0.2.1-rc.2',
        credential_env='FORGE_TEST_CREDENTIAL',
    )))
    return root, author, config


def cli(root, state, author, config, *options, uncertain=False, subcommand='develop'):
    # This guard applies before loading the CLI, including its full run path.
    code = '''import sys
root_dir = sys.argv.pop(1)
tests_dir = sys.argv.pop(1)
sys.path.insert(0, root_dir)
class NoWorkbench:
    def find_spec(self, fullname, path=None, target=None):
        if fullname.startswith('demiflow.workbench'):
            raise AssertionError(fullname)
sys.meta_path.insert(0, NoWorkbench())
sys.path.insert(1, tests_dir)
import test_forge_development_loop
test_forge_development_loop.install_stage1_forge_runtime_if_needed()
from demiflow.cli import main
main()
'''
    env = dict(
        os.environ,
        DEMIFLOW_FORGE_REVIEW_CONFIG=str(config),
        FORGE_TEST_CREDENTIAL='local-fixture',
        FORGE_TEST_LOG=str(state.parent / 'calls.jsonl'),
        CODEX_HOME=str(state.parent / 'native-home'),
    )
    if uncertain:
        env['FORGE_TEST_UNCERTAIN'] = '1'
    return subprocess.run(
        [
            sys.executable, '-I', '-B', '-c', code,
            str(ROOT), str(Path(__file__).resolve().parent),
            'forge', subcommand,
            '--root', str(root),
            '--state-dir', str(state),
            '--executable', str(author),
            '--mode', 'trusted_local',
            '--json',
            *options,
        ],
        env=env, capture_output=True, text=True, timeout=90,
    )


def test_cli_drives_same_original_author_through_review_and_repair_without_workbench(cli_project, tmp_path):
    root, author, config = cli_project
    state = tmp_path / 'state'
    result = cli(root, state, author, config, '--goal', 'Set value to 2 and preserve the flow', subcommand='session')
    assert result.returncode == 0, result.stdout + result.stderr
    receipt = json.loads(result.stdout)
    assert receipt['status'] == 'passed' and receipt['round'] == 1, receipt
    assert [r['review']['status'] for r in receipt['history']] == ['invalid', 'passed']
    calls = [json.loads(row) for row in (tmp_path / 'calls.jsonl').read_text().splitlines()]
    assert len(calls) == 2 and calls[0]['session'] == calls[1]['session']
    assert calls[1]['resumed'] and 'value must be 2' in calls[1]['prompt']
    assert 'value=2)' in (root / 'operators/value.py').read_text()
    status = cli(root, state, author, config, '--status', subcommand='develop')
    assert status.returncode == 0 and json.loads(status.stdout)['id'] == receipt['id']
    resumed = cli(root, state, author, config, '--resume', subcommand='session')
    assert resumed.returncode == 0
    assert len((tmp_path / 'calls.jsonl').read_text().splitlines()) == 2


def test_cli_never_replays_a_sent_but_unacknowledged_prompt(cli_project, tmp_path):
    root, author, config = cli_project
    state = tmp_path / 'state'
    result = cli(root, state, author, config, '--goal', 'Do the work', uncertain=True)
    assert result.returncode == 3, result.stdout + result.stderr
    receipt = json.loads(result.stdout)
    assert receipt['phase'] == 'unknown' and receipt['delivery'] == 'unknown'
    assert receipt['author']['session'] and not receipt['author']['acknowledged']
    resumed = cli(root, state, author, config, '--resume')
    assert resumed.returncode == 3
    assert len((tmp_path / 'calls.jsonl').read_text().splitlines()) == 1


def test_guard_keeps_native_forge_registration_then_restores_last_authorized_version(cli_project, tmp_path, monkeypatch):
    from demiflow.forge.development.check import register_flow
    from demiflow.forge.project_guard import (
        CONTROL_ENV,
        apply_control_writes,
        capture_protected_files,
        enforce_protected_files,
        prepare_control_writes,
    )
    root, _, _ = cli_project
    (root / 'flows/second.py').write_bytes((root / 'flows/main.py').read_bytes())
    snapshot = capture_protected_files(root)
    evidence = tmp_path / 'controls.json'
    prepare_control_writes(root, evidence, 'interval')
    monkeypatch.setenv(CONTROL_ENV, str(evidence))
    register_flow(root, 'flows/second.py:run')
    authorized = (root / 'workspace.json').read_bytes()
    assert b'flows/second.py:run' in authorized
    (root / 'workspace.json').write_text('{"name":"unauthorized"}')
    apply_control_writes(root, evidence, 'interval', snapshot)
    assert enforce_protected_files(root, snapshot) == ['workspace.json']
    assert (root / 'workspace.json').read_bytes() == authorized


def test_manual_verified_blocker_carries_scope_to_recheck_even_with_auto_review_off(tmp_path):
    from demiflow.forge.development import assess_turn
    source = tmp_path / 'source.py'
    source.write_text('value = 1\n')
    author = dict(provider='codex', session='original', completed=True, acknowledged=True, cleanup='complete')
    calls = []

    def reviewer(prompt):
        calls.append(prompt)
        return response_for(prompt, blocker=True)

    arguments = dict(
        author=author, goal='Set value to 2', changes=[dict(path='source.py')],
        reviewer=reviewer, inspect=False, auto_review=False,
    )
    first = assess_turn(tmp_path, selection={}, **arguments)
    assert first['status'] == 'invalid' and first['feedback']['options']['selection'] == {}
    next_options = first['feedback']['options']
    arguments.pop('auto_review')
    second = assess_turn(tmp_path, **next_options, **arguments)
    assert second['status'] == 'invalid' and second['feedback'] is None
    assert len(calls) == 2 and second['budget']['calls'] == 32


def test_guard_only_cli_repair_keeps_static_check_policy(cli_project, tmp_path):
    from demiflow.forge.development import run_development
    from demiflow.forge.development_state import DevelopmentState
    root, _, _ = cli_project
    calls = []

    def author(root, prompt, **options):
        calls.append(prompt)
        options['notify'](dict(session='same-author', delivery='acknowledged'))
        if len(calls) == 1:
            (root / 'workspace.json').write_text('{"name":"unauthorized"}')
        return dict(provider='codex', session='same-author', completed=True, acknowledged=True, cleanup='complete')

    def reviewer(*args, **kwargs):
        pytest.fail('A guard-only repair must not introduce a paid review')

    state = DevelopmentState(tmp_path / 'guard-state', root)
    result = run_development(
        state, goal='Preserve the project configuration', binding=dict(provider='codex'),
        author=author, reviewer=reviewer, auto_review=True,
    )
    assert len(calls) == 2 and result['status'] == 'checked'
    assert 'demiflow forge add flow' in calls[1] and 'manage_project_layout' not in calls[1]
    assert all(item['options']['selection'] is None and item['review'] is None for item in result['history'])


def test_repair_allowance_is_shared_across_review_invocations(tmp_path):
    (tmp_path / 'source.py').write_text('value = 1\n')
    budget = dict(calls=34, seconds=1800)
    calls = []

    def reviewer(prompt):
        calls.append(prompt)
        return dict(provider='fixture', model='fixture', session_id='fixture', report={})

    for _ in range(2):
        result = review_project(tmp_path, goal='Inspect', paths=['source.py'], reviewer=reviewer, budget=budget)
        assert result['status'] == 'incomplete'
    assert len(calls) == 3 and budget['repairs'] == 0


def test_large_preimage_is_kept_independently_of_ui_preview(tmp_path):
    from demiflow.forge.source_snapshot import capture, read_source
    root = tmp_path / 'project'
    root.mkdir()
    raw = '# line\n' * 3000
    (root / 'source.py').write_text(raw)
    facts = capture(root, ['source.py'], source_dir=tmp_path / 'sources')
    assert 'preview' not in facts['source.py']
    assert read_source(tmp_path / 'sources', facts['source.py']) == raw


def test_renamed_active_root_cannot_admit_a_nested_author(tmp_path, monkeypatch):
    from demiflow.forge import development_state as state
    domain = tmp_path / 'domain'
    domain.mkdir(mode=0o700)
    monkeypatch.setattr(state, 'writer_domain', lambda: domain)
    root = tmp_path / 'parent'
    (root / 'child').mkdir(parents=True)
    unit = tmp_path / 'unit'
    unit.touch(mode=0o600)
    info = unit.stat()
    identity = dict(device=info.st_dev, inode=info.st_ino)
    key = state.claim_writer(root, 'first', unit, identity)
    state.start_writer(key)
    moved = tmp_path / 'moved'
    root.rename(moved)
    try:
        with pytest.raises(ForgeError, match='identity changed'):
            state.claim_writer(moved / 'child', 'second', unit, identity)
    finally:
        state.retire_writer(key, terminal=True, cleanup='complete')


def test_pre_tool_and_post_write_callbacks_enforce_boundaries_and_quick_check(cli_project):
    from demiflow.forge.development import build_development_callbacks, capture_protected_files
    from demiflow.forge.runtime.session import ToolInterceptRequest

    root, _, _ = cli_project
    (root / 'AGENTS.md').write_text('# Rules\n')
    (root / 'PIPELINE_SPEC.md').write_text('# Spec\n')
    (root / '.env').write_text('API_KEY=secret\n')
    (root / 'data').mkdir(exist_ok=True)
    (root / 'runs').mkdir(exist_ok=True)
    snap = capture_protected_files(root)
    violations_seen = []
    quick_diags_seen = []
    cb = build_development_callbacks(
        root,
        protected_snapshot=snap,
        on_violation=lambda v: violations_seen.extend(v),
        on_quick_check=lambda p, d: quick_diags_seen.append((p, d)),
    )

    for blocked_cmd in (
        'git reset --hard HEAD',
        'git clean -fd',
        'rm -rf data/output.lance',
        'rm -rf runs/20260101',
        'find runs -type f -delete',
        'echo "{}" > workspace.json',
        'rm -rf .forge/state.json',
        'mkdir -p packages/foo',
        'echo "KEY=1" >> .env',
        'sed -i "s/a/b/" AGENTS.md',
        'cp flows/main.py PIPELINE_SPEC.md',
    ):
        dec = cb.on_pre_tool(ToolInterceptRequest(kind='command', command=blocked_cmd))
        assert dec.allow is False, f'Expected {blocked_cmd!r} to be rejected'
        assert dec.guidance

    for blocked_path in ('workspace.json', '.forge/state.json', 'packages/pkg/a.py', '.env.local', 'AGENTS.md', 'PIPELINE_SPEC.md'):
        dec = cb.on_pre_tool(ToolInterceptRequest(kind='file_write', paths=(blocked_path,)))
        assert dec.allow is False, f'Expected direct write to {blocked_path} to be rejected'
        assert 'demiflow forge' in dec.guidance

    # Legitimate Forge CLI commands and normal business edits are permitted.
    assert cb.on_pre_tool(ToolInterceptRequest(kind='command', command='demiflow forge register --root . --entry flows/main.py:run')).allow is True
    assert cb.on_pre_tool(ToolInterceptRequest(kind='file_write', paths=('operators/value.py',))).allow is True

    # on_post_write restores unauthorized protected mutations immediately and runs quick_check_file on business files.
    orig_ws = (root / 'workspace.json').read_bytes()
    (root / 'workspace.json').write_text('{"tampered": true}\n')
    (root / 'operators/broken_imp.py').write_text('from demiflow.workbench import api\n')
    diags = cb.on_post_write(('workspace.json', 'operators/broken_imp.py'))
    assert (root / 'workspace.json').read_bytes() == orig_ws
    assert 'workspace.json' in violations_seen
    assert any(d['path'] == 'workspace.json' for d in diags)
    assert any(d['path'] == 'operators/broken_imp.py' and 'demiflow.workbench' in d['detail'] for d in diags)
    assert quick_diags_seen and quick_diags_seen[0][0] == 'operators/broken_imp.py'


def test_run_development_turn_distinguishes_discussion_vs_implementation_and_reworks_same_session(cli_project):
    from demiflow.forge.development import REVIEW_PROGRESS_TEXT, run_development_turn
    from demiflow.forge.runtime.session import ManagedSession, TurnResult

    root, _, _ = cli_project
    sent_prompts: list[str] = []

    class _FakeSession(ManagedSession):
        @property
        def session_id(self):
            return 'managed-sid-1'

        @property
        def agent_name(self):
            return 'codex'

        @property
        def sandbox_spec(self):
            return None

        @property
        def compatibility_fingerprint(self):
            return 'fp-1'

        def send_turn(self, prompt: str, *, callbacks=None, timeout_seconds=None) -> TurnResult:
            sent_prompts.append(prompt)
            if prompt == 'Discuss architecture only':
                return TurnResult(session_id='managed-sid-1', agent_name='codex', model='fixture', output_text='Discussion reply')
            val = 2 if '独立评审阻断' in prompt else 1
            (root / 'operators/value.py').write_text(
                '__demiflow_operators__ = ["normalize"]\n'
                'def normalize(row):\n'
                '    """Normalize value.\n\n'
                '    Example:\n'
                '        {"id": 1} -> {"id": 1, "value": 2}\n'
                '    """\n'
                f'    return dict(row, value={val})\n'
            )
            return TurnResult(session_id='managed-sid-1', agent_name='codex', model='fixture', output_text='Implemented')

        def close(self):
            return 'complete'

    review_calls = []

    def reviewer(prompt):
        review_calls.append(prompt)
        has_bad = 'value=1)' in prompt
        return response_for(prompt, blocker=has_bad)

    sess = _FakeSession()
    # 1. Discussion turn with no code changes does NOT trigger paid review when selection is None.
    disc = run_development_turn(
        root, 'Discuss architecture only', session=sess, auto_review=True, reviewer=reviewer, inline_rework=True,
    )
    assert disc['changes'] == []
    assert disc['review'] is None
    assert review_calls == []

    # 2. Implementation turn runs guard -> check_project -> review_project, emits REVIEW_PROGRESS_TEXT, and reworks in same session!
    progress_events = []
    impl = run_development_turn(
        root,
        'Implement value=2',
        session=sess,
        goal='Ensure normalize sets value=2',
        auto_review=True,
        inline_rework=True,
        max_rework_rounds=2,
        reviewer=reviewer,
        on_progress=lambda p: progress_events.append(p),
    )
    assert impl['receipt']['status'] == 'passed'
    assert [h['review']['status'] for h in impl['history']] == ['invalid', 'passed']
    assert len(sent_prompts) == 3 and '独立评审阻断' in sent_prompts[2]
    assert any(p.get('detail') == REVIEW_PROGRESS_TEXT for p in progress_events)
    assert 'value=2)' in (root / 'operators/value.py').read_text()


def test_build_session_reviewer_passes_original_sandbox_spec_and_streams_review_progress(tmp_path, monkeypatch):
    from demiflow.forge.development import build_session_reviewer
    from demiflow.forge.runtime import session as session_mod
    from demiflow.forge.runtime.sandbox import SandboxSpec
    from demiflow.forge.runtime.session import TurnResult
    from demiflow.forge.runtime.session.contracts import AgentEvent

    proj = tmp_path / 'rev_proj'
    proj.mkdir()
    priv_home = tmp_path / 'author_home'
    priv_home.mkdir(mode=0o700)
    author_spec = SandboxSpec(
        read_paths=(str(proj),),
        write_paths=(str(proj),),
        runtime_paths=('/usr', '/lib'),
        protected_paths=(),
        denied_paths=(),
        private_home=str(priv_home),
        role='developer',
        seconds=120,
    )
    captured_opts = []
    progress_seen = []

    def _fake_run_once(opts, prompt, *, callbacks=None):
        captured_opts.append(opts)
        if callbacks is not None and callbacks.on_event is not None:
            callbacks.on_event(AgentEvent('tool.started', {'title': 'Inspecting operators/value.py'}))
            callbacks.on_event(AgentEvent('message.delta', {'text': '{"checks": []'}))
        return TurnResult(
            session_id='rev-1',
            agent_name='reviewer-agent',
            model='rev-model',
            output_text='{"checks": [], "findings": [], "gaps": []}',
        )

    monkeypatch.setattr(session_mod, 'run_session_once', _fake_run_once)
    reviewer = build_session_reviewer(
        proj,
        mode='restricted',
        agent='reviewer-agent',
        agent_config={'executable': '/bin/echo', 'model': 'rev-model'},
        author_sandbox_spec=author_spec,
        on_event=lambda ev: progress_seen.append(ev),
    )
    out = reviewer('Review evidence payload')
    assert out['report'] == {'checks': [], 'findings': [], 'gaps': []}
    assert len(captured_opts) == 1
    assert captured_opts[0].role == 'readonly'
    assert captured_opts[0].author_sandbox_spec is author_spec
    assert len(progress_seen) == 2
    assert all(ev.get('type') == 'review.progress' and ev.get('phase') == 'inspecting' for ev in progress_seen)
    assert 'Inspecting operators/value.py' in progress_seen[0]['detail']
