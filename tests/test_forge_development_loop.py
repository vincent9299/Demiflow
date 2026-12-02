"""Engineering decisions and real subprocess feedback without a Workbench import."""
from __future__ import annotations

import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import textwrap

import pytest

from demiflow.forge.development.loop import extract_json_report as extract_report
from demiflow.forge.review import review_project
from demiflow.forge.schema import ForgeError


ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(autouse=True)
def private_writer_domain(tmp_path_factory, monkeypatch):
    """Writer admission in this module uses a private ledger instead of the host's per-UID domain.

    Product code resolves the domain from the UID alone; CLI children receive this ledger from `cli()`.
    """
    from demiflow.forge.development import state
    directory = tmp_path_factory.mktemp('forge-writers')
    monkeypatch.setattr(state, 'writer_domain', lambda: state._private(directory))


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


def test_unchanged_candidate_keeps_its_passing_review_and_anything_else_is_reviewed_again(tmp_path):
    (tmp_path / 'operators').mkdir()
    source = tmp_path / 'operators' / 'value.py'
    source.write_text('def run(row): return row\n')
    calls = []

    def reviewer(prompt):
        calls.append(prompt)
        return response_for(prompt)

    identity = dict(provider='fixture', model='deterministic')
    review = dict(goal='Keep value', paths=('operators/value.py',), reviewer=reviewer)
    first = review_project(tmp_path, **review, reviewer_identity=identity)
    assert first['status'] == 'passed' and first['basis']['reviewer'] == identity and len(calls) == 1
    kept = review_project(tmp_path, **review, previous=first, reviewer_identity=identity)
    assert (kept['status'], kept['reused_from'], kept['evidence_id']) == ('passed', first['review_id'], first['evidence_id'])
    # The kept verdict renders and records which review it reuses (it ran no new session).
    from demiflow.forge.review import render_review, report_events
    assert f"fixture / deterministic  ·  沿用评审 {first['review_id']}" in render_review(kept)
    assert dict(report_events(kept))['review.completed']['reused_from'] == first['review_id']
    assert len(calls) == 1
    # A changed requirement or reviewer, a previous verdict that did not pass, or a changed candidate: review again.
    review_project(tmp_path, **dict(review, goal='Keep value exactly'), previous=first, reviewer_identity=identity)
    review_project(tmp_path, **review, previous=first, reviewer_identity=dict(identity, model='other-model'))
    review_project(tmp_path, **review, previous=dict(first, status='invalid'), reviewer_identity=identity)
    source.write_text('def run(row): return dict(row)\n')
    changed = review_project(tmp_path, **review, previous=first, reviewer_identity=identity)
    assert len(calls) == 5 and 'reused_from' not in changed and changed['evidence_id'] != first['evidence_id']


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
    # v1.13: one read-only review covers the whole candidate; every target is supplied and cited.
    supplied = json.loads(calls[0].split('\n\n')[-1])['files']
    assert {path for path, item in supplied.items() if item['role'] == 'target'} == set(paths)
    assert len(calls) == 1 and len(result['units']) == 1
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
    calls = []

    def reviewer(prompt):
        calls.append(prompt)
        response = response_for(prompt)
        cited = next(check for check in response['report']['checks'] if check['path'] == shared)
        # Every dependent flow repeats the same shared defect; only the advice wording differs.
        response['report']['findings'] = [dict(
            cited, severity='blocking', trigger='input row',
            impact='Incorrect value', suggestion='Fix the shared mapping for ' + flow,
        ) for flow in paths[1:]]
        return response

    result = review_project(root, goal='All flows preserve the correct value', paths=paths, reviewer=reviewer)
    assert result['status'] == 'invalid' and result['complete'] and result['current']
    assert len(calls) == 1 and len(result['findings']) == 1
    assert set(paths) <= {check['path'] for check in result['checks']}


def test_report_is_the_one_json_object_among_prose_and_a_failure_quotes_the_output_tail():
    assert extract_report('我先看了 flows。\n结论如下：\n{"checks": [1], "x": {"y": 2}}\n') == {'checks': [1], 'x': {'y': 2}}
    assert extract_report('```\nflows/a.py\nflows/b.py\n```\n{"checks": []}') == {'checks': []}
    with pytest.raises(ForgeError, match='多个 JSON 报告'):
        extract_report('```json\n{"checks": []}\n```\n```json\n{"checks": [1]}\n```')
    with pytest.raises(ForgeError, match='输出末尾：只有说明文字'):
        extract_report('只有说明文字，没有报告')


def test_explanatory_json_fence_is_unambiguous_and_multiple_objects_are_rejected():
    assert extract_report('评审结果如下：\r\n```json\r\n{"checks": []}\r\n```\n结束') == {'checks': []}
    with pytest.raises(ForgeError):
        extract_report('{"checks": []}\n{"checks": [1]}')
    with pytest.raises(ForgeError):
        extract_report('{"checks": [{"reason": "broken"}]')


def test_different_operation_directories_share_physical_writer_admission(tmp_path):
    from demiflow.forge.development.state import claim_writer, retire_writer, start_writer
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
    # Codex app-server protocol double; it reports a qualified version for admission. The test controls
    # (call log, uncertain-delivery switch) live next to the script, independent of the launch environment.
    author.write_text('#!' + sys.executable + '\n' + textwrap.dedent('''
        import json, sys
        from pathlib import Path

        if '--version' in sys.argv:
            print('codex-cli 0.164.0')
            raise SystemExit(0)
        here = Path(__file__).resolve().parent
        sid = '11111111-2222-3333-4444-555555555555'

        def reply(msg, result):
            print(json.dumps({'id': msg['id'], 'result': result}), flush=True)

        def announce(method, params):
            print(json.dumps({'method': method, 'params': dict(params, threadId=sid)}), flush=True)

        def apply_edit(resumed, prompt, cwd_path):
            if resumed:
                assert '独立评审阻断' in prompt
            with (here / 'calls.jsonl').open('a') as log:
                log.write(json.dumps(dict(session=sid, resumed=resumed, prompt=prompt)) + '\\n')
            if (here / 'uncertain').exists():
                raise SystemExit(2)  # The prompt arrived, but the turn is never acknowledged.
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

        resumed_state = False
        cwd_path = Path.cwd()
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
                if method == 'thread/resume':
                    assert params['threadId'] == sid
                resumed_state = method == 'thread/resume'
                cwd_path = Path(params['cwd'])
                reply(msg, {'cwd': params['cwd'], 'model': params.get('model', 'native-default'),
                            'approvalPolicy': 'on-request', 'sandbox': {'type': 'dangerFullAccess'},
                            'thread': {'id': sid}})
            elif method == 'turn/start':
                apply_edit(resumed_state, params['input'][0]['text'], cwd_path)
                resumed_state = True
                reply(msg, {'turn': {'id': 'turn-1'}})
                announce('turn/started', {'turn': {'id': 'turn-1'}})
                announce('item/completed', {'turnId': 'turn-1',
                                            'item': {'id': 'ans', 'type': 'agentMessage', 'text': 'done'}})
                announce('turn/completed', {'turn': {'id': 'turn-1', 'status': 'completed'}})
    '''))
    author.chmod(0o700)
    # DeepSeek ACP protocol double for the independent read-only reviewer.
    reviewer = tmp_path / 'reviewer'
    reviewer.write_text('#!' + sys.executable + '\n' + textwrap.dedent('''
        import json, sys, uuid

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

        session_id = 'session-' + str(uuid.uuid4())
        for raw in sys.stdin:
            if not raw.strip():
                continue
            msg = json.loads(raw)
            method, params = msg.get('method'), msg.get('params') or {}
            if method == 'initialize':
                print(json.dumps({'jsonrpc': '2.0', 'id': msg['id'], 'result': {
                    'protocolVersion': 1,
                    'agentInfo': {'name': 'deepseek-harness-acp'},
                    'agentCapabilities': {'sessionCapabilities': {'resume': {}, 'close': {}}},
                }}), flush=True)
            elif method in ('session/new', 'session/resume'):
                model = {'id': 'model', 'currentValue': '["deepseek-official","fixture"]'}
                print(json.dumps({'jsonrpc': '2.0', 'id': msg['id'], 'result': {'sessionId': session_id, 'configOptions': [model]}}), flush=True)
            elif method == 'session/prompt':
                report_text = build_report(params['prompt'][0]['text'])
                print(json.dumps({'jsonrpc': '2.0', 'method': 'session/update', 'params': {
                    'sessionId': session_id,
                    'update': {'sessionUpdate': 'agent_message_chunk', 'messageId': 'm1', 'content': {'type': 'text', 'text': report_text}},
                }}), flush=True)
                print(json.dumps({'jsonrpc': '2.0', 'id': msg['id'], 'result': {'stopReason': 'end_turn'}}), flush=True)
            elif method == 'session/close':
                print(json.dumps({'jsonrpc': '2.0', 'id': msg['id'], 'result': {}}), flush=True)
    '''))
    reviewer.chmod(0o700)
    config = tmp_path / 'review.json'
    config.write_text(json.dumps(dict(
        executable=str(reviewer),
        model='fixture',
        version='0.2.1-rc.2',
        credential_env='FORGE_TEST_CREDENTIAL',
    )))
    return root, author, config


def cli(root, state, author, config, *options, uncertain=False, subcommand='develop'):
    from demiflow.forge.development.state import writer_domain
    # This guard applies before loading the CLI, including its full run path. The child admits its
    # writer against this test's private ledger, as the in-process fixture does.
    code = '''import os, sys
from pathlib import Path
sys.path.insert(0, sys.argv.pop(1))
class NoWorkbench:
    def find_spec(self, fullname, path=None, target=None):
        if fullname.startswith('demiflow.workbench'):
            raise AssertionError(fullname)
sys.meta_path.insert(0, NoWorkbench())
from demiflow.forge.development import state
state.writer_domain = lambda: state._private(Path(os.environ['FORGE_TEST_WRITER_DOMAIN']))
from demiflow.cli import main
main()
'''
    marker = author.parent / 'uncertain'
    if uncertain:
        marker.touch()
    else:
        marker.unlink(missing_ok=True)
    env = dict(
        os.environ,
        DEMIFLOW_FORGE_REVIEW_CONFIG=str(config),
        FORGE_TEST_CREDENTIAL='local-fixture',
        FORGE_TEST_WRITER_DOMAIN=str(writer_domain()),
        CODEX_HOME=str(state.parent / 'native-home'),
    )
    return subprocess.run(
        [
            sys.executable, '-I', '-B', '-c', code,
            str(ROOT),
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
    from demiflow.forge.development.guard import (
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


def test_guard_keeps_a_registration_published_over_the_control_channel(cli_project):
    """The host's control-channel registration updates the turn's snapshot: kept, while a later hand edit is restored."""
    from demiflow.forge.development.check import register_flow
    from demiflow.forge.development.guard import capture_protected_files, enforce_protected_files, guarded_control_writes
    root, _, _ = cli_project
    (root / 'flows/second.py').write_bytes((root / 'flows/main.py').read_bytes())
    snapshot = capture_protected_files(root)
    with guarded_control_writes(root, snapshot, lambda: None):
        register_flow(root, 'flows/second.py:run')
    authorized = (root / 'workspace.json').read_bytes()
    assert b'flows/second.py:run' in authorized
    assert enforce_protected_files(root, snapshot) == []
    (root / 'workspace.json').write_text('{"name":"unauthorized"}')
    assert enforce_protected_files(root, snapshot) == ['workspace.json']
    assert (root / 'workspace.json').read_bytes() == authorized


def test_cli_loop_keeps_a_registration_the_host_published_over_the_control_channel(cli_project, tmp_path):
    """In restricted mode `forge register` reaches the host bridge, which records into the interval's snapshot."""
    from demiflow.forge.development import run_development
    from demiflow.forge.development.check import register_flow
    from demiflow.forge.development.guard import guarded_control_writes
    from demiflow.forge.development.state import DevelopmentState
    from demiflow.forge.project import load_project

    root, _, _ = cli_project
    (root / 'flows/second.py').write_bytes((root / 'flows/main.py').read_bytes())
    seen = []

    def author(root, prompt, **options):
        seen.append(options['control_snapshot'])
        with guarded_control_writes(root, options['control_snapshot'], lambda: None):
            register_flow(root, 'flows/second.py:run')
        options['notify'](dict(session='bridge-author'))
        options['notify'](dict(delivery='acknowledged'))
        return dict(provider='codex', session='bridge-author', completed=True, acknowledged=True, cleanup='complete')

    state = DevelopmentState(tmp_path / 'bridge-state', root)
    result = run_development(state, goal='Register the second flow', binding=dict(provider='codex'), author=author,
                             reviewer=None, auto_review=False)
    assert len(seen) == 1 and 'workspace.json' in seen[0]
    assert not result.get('protected_violations')
    assert 'flows/second.py:run' in load_project(root)[1]['entries']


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
    from demiflow.forge.development.state import DevelopmentState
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
    from demiflow.forge.development import state
    domain = tmp_path / 'domain'
    domain.mkdir(mode=0o700)
    monkeypatch.setattr(state, 'writer_domain', lambda: domain)
    root = tmp_path / 'parent'
    (root / 'child').mkdir(parents=True)
    unit = tmp_path / 'unit'
    fd = os.open(unit, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600)
    fcntl.flock(fd, fcntl.LOCK_SH)  # a running owner holds its unit, as hosts and the CLI do
    info = os.fstat(fd)
    identity = dict(device=info.st_dev, inode=info.st_ino)
    key = state.claim_writer(root, 'first', unit, identity)
    state.start_writer(key)
    moved = tmp_path / 'moved'
    root.rename(moved)
    try:
        for target in (moved, moved / 'child'):
            with pytest.raises(ForgeError, match='moved from .* active or unresolved'):
                state.claim_writer(target, 'second', unit, identity)
    finally:
        state.retire_writer(key, terminal=True, cleanup='complete')
        os.close(fd)


def test_rows_of_moved_or_vanished_projects_do_not_block_other_authors(tmp_path, monkeypatch):
    import shutil
    from demiflow.forge.development import state
    domain = tmp_path / 'domain'
    domain.mkdir(mode=0o700)
    monkeypatch.setattr(state, 'writer_domain', lambda: domain)
    units = {}
    for name in ('vanished', 'running', 'stopped', 'other'):
        (tmp_path / name / 'child').mkdir(parents=True)
        unit = tmp_path / (name + '.unit')
        fd = os.open(unit, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600)
        fcntl.flock(fd, fcntl.LOCK_SH)  # a running owner holds its unit, as hosts and the CLI do
        info = os.fstat(fd)
        units[name] = (unit, fd, dict(device=info.st_dev, inode=info.st_ino))
    for name in ('vanished', 'running', 'stopped'):
        state.start_writer(state.claim_writer(tmp_path / name, name, units[name][0], units[name][2]))

    def ledger():
        return set(json.loads((domain / 'writers.json').read_text()))

    shutil.rmtree(tmp_path / 'vanished')
    units['vanished'][0].unlink()  # its owner evidence is gone too: unknown, so the row stays
    (tmp_path / 'running').rename(tmp_path / 'running-moved')
    (tmp_path / 'stopped').rename(tmp_path / 'stopped-moved')
    os.close(units['stopped'][1])  # every process of that author has exited
    unit, fd, identity = units['other']
    try:
        key = state.claim_writer(tmp_path / 'other', 'other', unit, identity)
        assert ledger() == {state.writer_key(name) for name in ('vanished', 'running', 'other')}
        state.retire_writer(key, terminal=True, cleanup='complete')
        for target in (tmp_path / 'running-moved', tmp_path / 'running-moved' / 'child'):
            with pytest.raises(ForgeError, match='moved from .* active or unresolved'):
                state.claim_writer(target, 'next', unit, identity)
        state.retire_writer(state.claim_writer(tmp_path / 'stopped-moved', 'next', unit, identity),
                            terminal=True, cleanup='complete')
        os.close(units['running'][1])
        key = state.claim_writer(tmp_path / 'running-moved' / 'child', 'later', unit, identity)
        assert ledger() == {state.writer_key('vanished'), key}
        state.retire_writer(key, terminal=True, cleanup='complete')
    finally:
        os.close(fd)
        os.close(units['vanished'][1])


def test_writer_domain_is_shared_per_uid_whatever_the_process_environment(tmp_path):
    # Hosts such as Notebook kernels run with their own DEMIFLOW_FORGE_DOMAIN and TMPDIR; writer
    # exclusion holds across them only if every process of the UID resolves the same domain.
    code = (
        'import sys\n'
        'sys.path.insert(0, sys.argv[1])\n'
        'from demiflow.forge.development import state\n'
        'state._private = lambda directory: directory\n'
        'print(state.writer_domain())\n'
    )
    env = dict(os.environ, DEMIFLOW_FORGE_DOMAIN=str(tmp_path / 'kernel-domain'), TMPDIR=str(tmp_path / 'tmp'))
    resolved = subprocess.run([sys.executable, '-I', '-B', '-c', code, str(ROOT)], env=env,
                              capture_output=True, text=True, timeout=60, check=True).stdout.strip()
    assert resolved == '/tmp/demiflow-forge-writers-' + str(os.geteuid())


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

        @property
        def supervisor_pid(self):
            return os.getpid()

        def tree_usage(self):
            return {'rss_bytes': 0, 'processes': 1}

        alive = property(lambda self: True)

        def update_bridge_handlers(self, handlers):
            return None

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
    rework_statuses = []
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
        on_rework=lambda feedback: rework_statuses.append(feedback['status']),
    )
    assert impl['receipt']['status'] == 'passed'
    assert [h['review']['status'] for h in impl['history']] == ['invalid', 'passed']
    assert len(sent_prompts) == 3 and '独立评审阻断' in sent_prompts[2]
    assert any(p.get('detail') == REVIEW_PROGRESS_TEXT for p in progress_events)
    assert 'value=2)' in (root / 'operators/value.py').read_text()
    # The kept session is recorded as alive, never as cleaned up; feedback is acknowledged only after delivery.
    assert all(h['author']['acknowledged'] and h['author']['cleanup'] == 'active' for h in impl['history'])
    assert rework_statuses == ['sending'] and impl['history'][0]['feedback']['status'] == 'acknowledged'
    assert impl['cleanup'] == 'active'


def test_rework_feedback_status_follows_its_actual_delivery(cli_project):
    from demiflow.forge.development import run_development_turn
    from demiflow.forge.runtime.session import ManagedSession, TurnResult
    from demiflow.forge.runtime.session.contracts import AgentEvent

    root, _, _ = cli_project
    original = (root / 'operators/value.py').read_text()

    class _Session(ManagedSession):
        session_id = property(lambda self: 'live')
        agent_name = property(lambda self: 'codex')
        sandbox_spec = property(lambda self: None)
        compatibility_fingerprint = property(lambda self: 'fp')
        supervisor_pid = property(lambda self: os.getpid())
        alive = property(lambda self: True)

        def tree_usage(self):
            return {'rss_bytes': 0, 'processes': 1}

        def update_bridge_handlers(self, handlers):
            return None

        def __init__(self, output_before_interrupt):
            self.turns = 0
            self.output_before_interrupt = output_before_interrupt

        def send_turn(self, prompt, *, callbacks=None, timeout_seconds=None):
            self.turns += 1
            if self.turns == 1:
                (root / 'operators/value.py').write_text(original.replace('value=0)', 'value=1)'))
                return TurnResult(session_id='live', agent_name='codex', model='fixture', output_text='done')
            # The rework turn is interrupted, with or without output from inside that turn.
            if self.output_before_interrupt:
                callbacks.on_event(AgentEvent('message.delta', {'item_id': 'answer', 'text': 'fixing'}))
            return TurnResult(session_id='live', agent_name='codex', model='fixture', output_text='', interrupted=True)

        def close(self):
            return 'complete'

    for output_seen, expected in ((False, 'unknown'), (True, 'acknowledged')):
        (root / 'operators/value.py').write_text(original)
        outcome = run_development_turn(
            root, 'Implement value=2', session=_Session(output_seen), goal='Ensure normalize sets value=2',
            auto_review=True, inline_rework=True, reviewer=lambda prompt: response_for(prompt, blocker='value=1)' in prompt),
        )
        first, = outcome['history']
        assert first['author'] == dict(provider='codex', session='live', completed=True, acknowledged=True, cleanup='active')
        assert first['feedback']['status'] == expected
        assert outcome['turn_result'].interrupted


@pytest.mark.parametrize('facts, assessed', [
    (dict(cleanup='complete'), True),
    (dict(cleanup='active'), True),
    (dict(cleanup='unconfirmed'), False),
    (dict(cleanup='unknown'), False),  # receipts written before this change
    (dict(cleanup='active', acknowledged=False), False),
    (dict(cleanup='complete', completed=False), False),
])
def test_assessment_requires_acknowledged_input_and_confirmed_or_live_author(tmp_path, facts, assessed):
    from demiflow.forge.development import assess_turn
    author = dict(dict(provider='codex', session='native', completed=True, acknowledged=True), **facts)
    receipt = assess_turn(tmp_path, author=author, goal='goal', inspect=False, protected_violations=['workspace.json'])
    assert receipt['author'] == author
    assert (receipt['feedback'] is not None) is assessed
    assert ('reason' in receipt) is not assessed


@pytest.mark.parametrize('stage, cleanup', [('launch', 'complete'), ('launch', 'unconfirmed'), ('prepare', 'complete')])
def test_cli_releases_writer_after_a_failed_start_only_on_confirmed_cleanup(cli_project, tmp_path, monkeypatch, stage, cleanup):
    from click.testing import CliRunner
    from demiflow.cli import main
    from demiflow.forge.development import cli as dev_cli_mod
    from demiflow.forge.development.state import claim_writer

    root, author, _ = cli_project

    def failed(*args, **kwargs):
        error = ForgeError('Injected start failure', code='inspection_incomplete')
        if stage == 'launch':
            error.cleanup = cleanup  # runtime.session reports the observed cleanup of a failed launch
        raise error

    monkeypatch.setattr(dev_cli_mod, 'open_author_session' if stage == 'launch' else 'build_development_callbacks', failed)
    result = CliRunner().invoke(main, ['forge', 'develop', '--root', str(root), '--state-dir', str(tmp_path / 'state'),
                                       '--executable', str(author), '--mode', 'trusted_local', '--goal', 'Do the work',
                                       '--no-review', '--json'])
    receipt = json.loads(result.output)
    assert receipt['status'] == 'incomplete' and receipt['phase'] == 'finished' and receipt['delivery'] == 'prepared'
    assert receipt['author']['cleanup'] == cleanup and not receipt['author']['acknowledged']
    unit = tmp_path / 'other.unit'
    unit.touch(mode=0o600)
    info = unit.stat()
    identity = dict(device=info.st_dev, inode=info.st_ino)
    if cleanup == 'complete':
        claim_writer(root, 'next-owner', unit, identity)
    else:
        with pytest.raises(ForgeError, match='active or unresolved'):
            claim_writer(root, 'next-owner', unit, identity)


def test_cli_keeps_writer_admission_while_author_cleanup_is_unconfirmed(cli_project, tmp_path):
    from demiflow.forge.development import run_development
    from demiflow.forge.development.state import DevelopmentState, claim_writer

    root, _, _ = cli_project

    def author(root, prompt, **options):
        options['notify'](dict(session='same-author'))
        options['notify'](dict(delivery='sending'))
        options['notify'](dict(delivery='acknowledged'))
        return dict(provider='codex', session='same-author', completed=True, acknowledged=True, cleanup='unconfirmed')

    state = DevelopmentState(tmp_path / 'unconfirmed-state', root)
    for resume in (False, True):
        result = run_development(state, goal='Do the work', binding=dict(provider='codex'), author=author,
                                 reviewer=None, auto_review=False, resume=resume)
        assert result['status'] == 'incomplete' and result['phase'] == 'finished' and result['history'] == []
        assert result['author']['cleanup'] == 'unconfirmed' and result['delivery'] == 'acknowledged'
    unit = tmp_path / 'other.unit'
    unit.touch(mode=0o600)
    info = unit.stat()
    with pytest.raises(ForgeError, match='active or unresolved'):
        claim_writer(root, 'another-owner', unit, dict(device=info.st_dev, inode=info.st_ino))


def test_build_session_reviewer_runs_readonly_under_the_author_grant_and_streams_review_progress(tmp_path, monkeypatch):
    from demiflow.forge.development import build_session_reviewer
    from demiflow.forge.runtime import session as session_mod
    from demiflow.forge.runtime.session import SessionOptions, TurnResult
    from demiflow.forge.runtime.session.contracts import AgentEvent

    proj = tmp_path / 'rev_proj'
    proj.mkdir()
    # The author session's grant: the review must keep these facts but not its native session or handlers.
    grant = SessionOptions(
        project_root=proj, role='developer', mode='restricted', agent='author-agent',
        agent_config={'model': 'author-model'}, resume_session_id='author-native',
        bridge_handlers={'forge/review': lambda params: params}, extra_env={'AUTHOR_ONLY': '1'},
        host_state_root=tmp_path, extra_read_paths=(proj / 'AGENTS.md',), rss_bytes=1024**3, processes=12,
    )
    captured_opts = []
    captured_leases = []
    progress_seen = []

    def _fake_run_once(opts, prompt, *, callbacks=None, lease_fd=None):
        captured_opts.append(opts)
        captured_leases.append(lease_fd)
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
        grant=grant,
        on_event=lambda ev: progress_seen.append(ev),
    )
    out = reviewer('Review evidence payload', lease_fd=7)  # the turn's unit lease reaches the review session
    assert out['report'] == {'checks': [], 'findings': [], 'gaps': []}
    assert len(captured_opts) == 1 and captured_leases == [7]
    review_opts = captured_opts[0]
    assert (review_opts.role, review_opts.agent, review_opts.project_python) == ('readonly', 'reviewer-agent', None)
    assert (review_opts.host_state_root, review_opts.extra_read_paths, review_opts.rss_bytes, review_opts.processes) == (
        tmp_path, (proj / 'AGENTS.md',), 1024**3, 12)
    assert review_opts.resume_session_id is None and review_opts.bridge_handlers == {} and review_opts.extra_env == {}
    assert not review_opts.direct_network and review_opts.model_channel_config == review_opts.agent_config
    assert len(progress_seen) == 2
    assert all(ev.get('type') == 'review.progress' and ev.get('phase') == 'inspecting' for ev in progress_seen)
    assert 'Inspecting operators/value.py' in progress_seen[0]['detail']
