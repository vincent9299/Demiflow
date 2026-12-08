"""The review is static, and what the reviewer ran is kept with the review: every command its tools executed, with
the ones that run code (an interpreter, a test runner, a build tool or a script) named, so the rule can be checked."""
import json

import pytest

from demiflow.forge.development import loop
from demiflow.forge.review import render_review, report_events, review_project
from demiflow.forge.review.activity import KEPT_CODE_RUNS, KEPT_COMMANDS, ReviewActivity, runs_code, tool_command
from demiflow.forge.runtime.session import AgentEvent, TurnResult
from demiflow.forge.schema import ForgeError
from test_forge_development_loop import response_for

READS = [
    'cat flows/report_compare.py', 'sed -n 1,80p tests/test_report.py', 'rg -n "pytest.skip" tests',
    'grep -rn python README.md', 'head -50 configs/x.json | jq .', 'find . -name "*.py" | head',
    'find . -name x -exec grep -n foo {} ;', '/bin/bash -lc "cd /p && rg -n foo"', '/usr/bin/grep -n x y', 'bash',
    'demiflow forge context --root . --api demiflow.data:Dataset.write', 'demiflow forge input --table t --root .',
]
CODE = [
    'python -m pytest -q', 'python3 -c "print(1)"', 'pytest tests/test_report.py',
    'cd /p && python -m pytest -q 2>&1 | tail -30', 'bash -lc "python -m pytest -q"',
    '/bin/bash -lc "cd /p && timeout 60 python flows/x.py"', 'env PYTHONPATH=. pytest -q', 'xargs -n1 python < list',
    'cat a | python -m json.tool', './run.sh', 'tools/check', 'bash scripts/x.sh', 'sh -c "node index.js"',
    '/opt/env/bin/python -m pytest', 'demiflow forge check --root .', 'uv run pytest', 'echo $(python -c 1)',
    'make test', 'find . -name "*.py" -exec python {} ;', 'source venv/bin/activate', 'flows/report_compare.py',
]


@pytest.mark.parametrize('command', READS)
def test_reading_and_querying_are_not_code_runs(command):
    assert not runs_code(command)


@pytest.mark.parametrize('command', CODE)
def test_interpreters_test_runners_build_tools_and_scripts_are_code_runs(command):
    assert runs_code(command)


def test_each_tool_call_is_recorded_once_from_either_provider_within_bounds():
    activity = ReviewActivity()
    for kind in ('tool.started', 'item.updated', 'tool.completed'):  # ACP: one call reports three times
        activity.observe(kind, dict(id='t1', title='bash', rawInput=dict(command='python  -m pytest\n-q')))
    activity.observe('tool.started', dict(id='c1', type='commandExecution', command='/bin/bash -lc "rg -n foo"'))
    activity.observe('message.delta', dict(text='python -m pytest'))  # not a tool call
    activity.observe('tool.started', dict(id='r1', title='read', rawInput=dict(path='flows/x.py')))  # no command
    activity.observe('tool.started', dict(id='t2', rawInput=dict(command='pip install git+https://u:tok3n@h/x.git')))
    summary = activity.summary()
    assert summary['commands'] == ['python -m pytest -q', '/bin/bash -lc "rg -n foo"', 'pip install git+https://h/x.git']
    assert (summary['total'], summary['code_runs']) == (3, 2)
    assert summary['runs_code'] == ['python -m pytest -q', 'pip install git+https://h/x.git']  # credentials redacted
    assert tool_command('tool.started', dict(command=['bash', '-lc', 'ls'])) == 'bash -lc ls'
    many = ReviewActivity()
    for index in range(KEPT_COMMANDS + 30):
        many.observe('tool.started', dict(id=str(index), command=f'python step_{index}.py'))
    kept = many.summary()
    assert (kept['total'], len(kept['commands'])) == (KEPT_COMMANDS + 30, KEPT_COMMANDS)
    assert (kept['code_runs'], len(kept['runs_code'])) == (KEPT_COMMANDS + 30, KEPT_CODE_RUNS)


@pytest.fixture
def project(tmp_path):
    root = tmp_path / 'proj'
    (root / 'flows').mkdir(parents=True)
    (root / 'flows' / 'train.py').write_text('def run(rows):\n    return rows\n')
    return root


def reviewer_running(*commands):
    def reviewer(prompt):
        activity = ReviewActivity()
        for index, command in enumerate(commands):
            activity.observe('tool.started', dict(id=str(index), command=command))
        return dict(response_for(prompt), activity=activity.summary())
    return reviewer


def test_the_review_keeps_what_the_reviewer_ran_and_names_the_code_it_ran(project):
    clean = review_project(project, goal='Train the adapter', paths=('flows/train.py',),
                           reviewer=reviewer_running('sed -n 1,20p flows/train.py', 'demiflow forge context --root .'))
    assert clean['status'] == 'passed' and clean['diagnostics'] == []
    assert clean['activity'] == dict(total=2, commands=['sed -n 1,20p flows/train.py', 'demiflow forge context --root .'],
                                     code_runs=0, runs_code=[])
    ran = review_project(project, goal='Train the adapter', paths=('flows/train.py',),
                         reviewer=reviewer_running('cat flows/train.py', 'python -m pytest -q'))
    # The verdict is the reviewer's; the record names what it ran.
    assert ran['status'] == 'passed' and ran['activity']['runs_code'] == ['python -m pytest -q']
    assert ran['diagnostics'] == [dict(code='static_review',
                                       detail='评审执行了会运行代码的命令（静态评审不应运行代码）：`python -m pytest -q`')]
    assert '评审执行的命令  2 条，其中运行代码 1 条' in render_review(ran)
    events = list(report_events(ran))
    (completed,) = [data for kind, data in events if kind == 'review.completed']
    assert completed['activity']['runs_code'] == ['python -m pytest -q']
    assert dict(field='diagnostics', item=ran['diagnostics'][0]) in [data for kind, data in events if kind == 'review.detail']


def test_a_long_activity_is_stored_in_parts_and_keeps_its_counts(project):
    commands = [f'sed -n {index},{index + 40}p flows/{"x" * 150}_{index}.py' for index in range(60)]
    report = review_project(project, goal='Train the adapter', paths=('flows/train.py',),
                            reviewer=reviewer_running(*commands))
    events = list(report_events(report))
    (completed,) = [data for kind, data in events if kind == 'review.completed']
    assert completed['activity'] == dict(details_in_events=True, parts=completed['activity']['parts'], total=60, code_runs=0)
    parts = [data for kind, data in events if kind == 'review.material' and data['field'] == 'activity']
    assert len(parts) == completed['activity']['parts'] and json.loads(''.join(p['json_part'] for p in parts)) == report['activity']


def test_a_failed_reviewer_call_still_reports_what_it_ran(project):
    def reviewer(prompt):
        activity = ReviewActivity()
        activity.observe('tool.started', dict(id='1', command='pytest -x'))
        error = ForgeError('独立评审未返回有效 JSON 报告。', code='inspection_incomplete')
        error.review_activity = activity.summary()
        raise error

    report = review_project(project, goal='Train the adapter', paths=('flows/train.py',), reviewer=reviewer)
    assert report['status'] == 'incomplete' and report['activity']['runs_code'] == ['pytest -x']
    assert any(item['code'] == 'static_review' for item in report['diagnostics'])


def test_the_session_reviewer_records_commands_with_or_without_a_listener(project, monkeypatch):
    events = [AgentEvent('tool.started', dict(id='t1', title='bash', rawInput=dict(command='cat flows/train.py'))),
              AgentEvent('tool.completed', dict(id='t1', title='bash', rawInput=dict(command='cat flows/train.py'))),
              AgentEvent('tool.started', dict(id='t2', title='bash', rawInput=dict(command='python3 -c "print(1)"')))]
    report = dict(checks=[], findings=[], gaps=[])

    def run_session_once(options, prompt, *, callbacks, lease_fd=None):
        assert options.role == 'readonly' and options.project_python is None
        for event in events:
            callbacks.on_event(event)
        return TurnResult(session_id='s1', agent_name='deepseek', model='m', output_text=json.dumps(report))

    monkeypatch.setattr(loop._session_mod, 'run_session_once', run_session_once)
    progress = []
    for listener in (None, progress.append):
        reviewer = loop.build_session_reviewer(project, agent='deepseek', agent_config=dict(model='m'), on_event=listener)
        result = reviewer('review this')
        assert result['activity'] == dict(total=2, commands=['cat flows/train.py', 'python3 -c "print(1)"'],
                                          code_runs=1, runs_code=['python3 -c "print(1)"'])
    # The live progress names the command, not the tool's title.
    assert any('（cat flows/train.py）' in row['detail'] for row in progress)


def test_instructions_and_guide_say_commands_are_recorded():
    from demiflow.forge.review.service import GUIDE, RESPONSE_INSTRUCTIONS
    assert 'Every command\nyour tools run is recorded with this review' in RESPONSE_INSTRUCTIONS
    assert '评审执行的命令随评审一并保存' in GUIDE.read_text(encoding='utf-8')
