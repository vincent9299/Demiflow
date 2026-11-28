"""Client-agnostic tests for ``demiflow.forge.review`` over ``runtime.session``."""
from __future__ import annotations

import ast
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from demiflow.forge.review import MAX_REVIEW_CALLS, review_project
import demiflow.forge.review.service as review_service
from demiflow.forge.runtime.agents.contracts import AgentEvent
from demiflow.forge.runtime.session import SessionCallbacks, SessionOptions, TurnResult


REVIEW_DIR = Path(review_service.__file__).resolve().parent


def test_review_subpackage_enforces_zero_subprocess_and_zero_client_hardcoding():
    # data_tools/ is not retired: it is a live project role the reviewer reads and cites (REVIEWABLE_ROOTS).
    forbidden_tokens = ('deepseek', 'codex', 'dsh')
    allowed_forge_prefixes = (
        'demiflow.forge.review',
        'demiflow.forge.runtime.context',
        'demiflow.forge.runtime.env',
        'demiflow.forge.runtime.session',
        'demiflow.forge.source_snapshot',
        'demiflow.forge.project',
        'demiflow.forge.schema',
    )
    py_files = sorted(REVIEW_DIR.glob('*.py'))
    assert {p.name for p in py_files} == {'__init__.py', 'service.py', 'evidence.py', 'citations.py'}

    for path in py_files:
        source = path.read_text(encoding='utf-8')
        lowered = source.lower()
        for tok in forbidden_tokens:
            assert tok not in lowered, f'Forbidden client/legacy token {tok!r} in {path.name}'
        tree = ast.parse(source, str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert alias.name != 'subprocess' and not alias.name.startswith('subprocess.')
                    if alias.name.startswith('demiflow.'):
                        assert alias.name.startswith(allowed_forge_prefixes), (path.name, alias.name)
            elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                assert node.module != 'subprocess' and not node.module.startswith('subprocess.')
                if node.module.startswith('demiflow.'):
                    assert node.module.startswith(allowed_forge_prefixes), (path.name, node.module)
    from demiflow.forge.review.evidence import REVIEWABLE_ROOTS
    assert 'data_tools' in REVIEWABLE_ROOTS


def test_default_path_calls_run_session_once_with_readonly_role_and_options(tmp_path, monkeypatch):
    root = tmp_path / 'proj'
    (root / 'flows').mkdir(parents=True)
    (root / 'flows' / 'clean.py').write_text(
        'def run(items):\n    return [x.strip() for x in items]\n',
        encoding='utf-8',
    )
    (root / 'README.md').write_text('# Clean Flow\nStrips whitespace from items.\n', encoding='utf-8')

    captured_calls: list[tuple[SessionOptions, str, SessionCallbacks | None]] = []
    fake_spec = SimpleNamespace(role='developer')
    allowed_dir = tmp_path / 'shared_read'
    allowed_dir.mkdir()
    denied_dir = tmp_path / 'denied_secret'

    def fake_run_session_once(options: SessionOptions, prompt: str, *, callbacks: SessionCallbacks | None = None):
        captured_calls.append((options, prompt, callbacks))
        report_json = {
            'checks': [
                {
                    'topic': 'intent',
                    'path': 'flows/clean.py',
                    'side': 'after',
                    'line': 2,
                    'quote': 'return [x.strip() for x in items]',
                    'reason': 'Strips whitespace as specified.',
                },
                {
                    'topic': 'intent',
                    'path': 'README.md',
                    'side': 'after',
                    'line': 2,
                    'quote': 'Strips whitespace from items.',
                    'reason': 'Consistent with README goal.',
                },
            ],
            'findings': [],
            'gaps': [],
        }
        return TurnResult(
            session_id='sess-readonly-001',
            agent_name='generic-cli-agent',
            model='generic-review-model',
            output_text='```json\n' + json.dumps(report_json, ensure_ascii=False) + '\n```',
            cleanup='complete',
        )

    monkeypatch.setattr(review_service, 'run_session_once', fake_run_session_once)

    report = review_project(
        root,
        goal='Strip whitespace from items',
        paths=('flows/clean.py',),
        mode='restricted',
        agent='generic-cli-agent',
        agent_config={'model': 'generic-review-model', 'effort': 'high'},
        providers_config={'generic-cli-agent': {'model': 'generic-review-model'}},
        project_python='/opt/venv/bin/python',
        allowed_roots=(str(allowed_dir),),
        denied_paths=(str(denied_dir),),
        author_sandbox_spec=fake_spec,
        model_channel_config={'socket_path': '/tmp/model.sock'},
        budget={'calls': 10, 'seconds': 120.0},
    )

    assert len(captured_calls) == 1
    opts, prompt, _ = captured_calls[0]
    assert opts.project_root == root.resolve()
    assert opts.role == 'readonly'
    assert opts.mode == 'restricted'
    assert opts.agent == 'generic-cli-agent'
    assert opts.agent_config == {'model': 'generic-review-model', 'effort': 'high'}
    assert opts.providers_config == {'generic-cli-agent': {'model': 'generic-review-model'}}
    assert opts.project_python == Path('/opt/venv/bin/python')
    assert opts.read_roots == (allowed_dir,)
    assert opts.denied_paths == (denied_dir,)
    assert opts.author_sandbox_spec is fake_spec
    assert opts.model_channel_config == {'socket_path': '/tmp/model.sock'}
    assert 0 < opts.turn_timeout_seconds <= 120.0
    assert 'demiflow forge context --root .' in prompt

    assert report['status'] == 'passed'
    assert report['complete'] is True and report['current'] is True
    assert report['reviewer'] == {
        'provider': 'generic-cli-agent',
        'model': 'generic-review-model',
        'session_id': 'sess-readonly-001',
    }
    assert len(report['checks']) == 2
    assert {c['path'] for c in report['checks']} == {'flows/clean.py', 'README.md'}

    # Standalone `seconds=` initializes default budget when `budget` is omitted, while explicit `budget` wins
    captured_calls.clear()
    report_secs = review_project(root, goal='Strip whitespace from items', paths=('flows/clean.py',), seconds=75)
    assert report_secs['status'] == 'passed'
    assert 0 < captured_calls[0][0].turn_timeout_seconds <= 75.0
    assert 0 < report_secs['budget']['seconds'] <= 75.0

    captured_calls.clear()
    explicit_budget = {'calls': 5, 'seconds': 45.0}
    report_both = review_project(
        root,
        goal='Strip whitespace from items',
        paths=('flows/clean.py',),
        budget=explicit_budget,
        seconds=300.0,
    )
    assert report_both['status'] == 'passed'
    assert 0 < captured_calls[0][0].turn_timeout_seconds <= 45.0
    assert report_both['budget']['calls'] == 4


def test_session_events_map_to_streaming_review_progress_with_redaction(tmp_path, monkeypatch):
    (tmp_path / 'operators').mkdir()
    (tmp_path / 'operators' / 'op.py').write_text('def op(x):\n    return x + 1\n', encoding='utf-8')
    emitted: list[dict] = []

    def fake_run_session_once(options: SessionOptions, prompt: str, *, callbacks: SessionCallbacks | None = None):
        assert callbacks is not None and callbacks.on_event is not None
        callbacks.on_event(
            AgentEvent(
                kind='tool.started',
                payload={'command': 'demiflow forge context --root . --api demiflow.data:from_items'},
            )
        )
        callbacks.on_event(
            AgentEvent(
                kind='message.delta',
                payload={'text': 'Checking https://user:secret-pass@pkg.example.com/wheel.whl?token=abc'},
            )
        )
        callbacks.on_event(AgentEvent(kind='message.delta', payload={'text': '   '}))
        callbacks.on_event(AgentEvent(kind='usage.observed', payload={'tokens': 42}))
        body = {
            'checks': [
                {
                    'topic': 'execution',
                    'path': 'operators/op.py',
                    'side': 'after',
                    'line': 2,
                    'quote': 'return x + 1',
                    'reason': 'Increments input.',
                }
            ],
            'findings': [],
            'gaps': [],
        }
        return TurnResult(
            session_id='sess-stream',
            agent_name='agent-a',
            model='model-a',
            output_text=json.dumps(body),
            cleanup='complete',
        )

    monkeypatch.setattr(review_service, 'run_session_once', fake_run_session_once)
    outcome = review_project(
        tmp_path,
        goal='Increment values',
        paths=('operators/op.py',),
        on_event=emitted.append,
    )
    assert outcome['status'] == 'passed'
    assert len(emitted) == 2
    assert all(ev['type'] == 'review.progress' and ev['phase'] == 'inspecting' for ev in emitted)
    assert 'demiflow forge context' in emitted[0]['detail']
    assert 'pkg.example.com/wheel.whl' in emitted[1]['detail']
    assert 'secret-pass' not in emitted[1]['detail'] and 'token=abc' not in emitted[1]['detail']


def test_session_format_or_citation_failure_repairs_once_and_respects_cancel(tmp_path, monkeypatch):
    (tmp_path / 'operators').mkdir()
    (tmp_path / 'operators' / 'calc.py').write_text('def calc(v):\n    return v * 2\n', encoding='utf-8')
    prompts: list[str] = []

    def fake_run_session_once(options: SessionOptions, prompt: str, *, callbacks: SessionCallbacks | None = None):
        prompts.append(prompt)
        if len(prompts) == 1:
            # First turn has a wrong line number (line 1 instead of line 2)
            bad = {
                'checks': [
                    {
                        'topic': 'execution',
                        'path': 'operators/calc.py',
                        'side': 'after',
                        'line': 1,
                        'quote': 'return v * 2',
                        'reason': 'Doubles v.',
                    }
                ],
                'findings': [],
                'gaps': [],
            }
            return TurnResult(
                session_id='sess-repair-1',
                agent_name='agent-x',
                model='model-x',
                output_text=json.dumps(bad),
            )
        fixed = {
            'checks': [
                {
                    'topic': 'execution',
                    'path': 'operators/calc.py',
                    'side': 'after',
                    'line': 2,
                    'quote': 'return v * 2',
                    'reason': 'Doubles v.',
                }
            ],
            'findings': [],
            'gaps': [],
        }
        return TurnResult(
            session_id='sess-repair-2',
            agent_name='agent-x',
            model='model-x',
            output_text=json.dumps(fixed),
        )

    monkeypatch.setattr(review_service, 'run_session_once', fake_run_session_once)
    repaired = review_project(tmp_path, goal='Double v', paths=('operators/calc.py',))
    assert len(prompts) == 2
    assert 'Validation errors:' in prompts[1]
    assert repaired['status'] == 'passed'
    assert repaired['budget']['calls'] == MAX_REVIEW_CALLS - 2
    assert repaired['budget']['repairs'] == 0

    # Interrupted session cannot produce a passed report
    monkeypatch.setattr(
        review_service,
        'run_session_once',
        lambda opts, p, *, callbacks=None: TurnResult(
            session_id='sess-int',
            agent_name='agent-x',
            model='model-x',
            output_text='{}',
            interrupted=True,
        ),
    )
    interrupted = review_project(tmp_path, goal='Double v', paths=('operators/calc.py',))
    assert interrupted['status'] == 'incomplete' and interrupted['diagnostics']

    # Cancellation via check_cancel propagates immediately
    def cancel_inside(opts, p, *, callbacks=None):
        assert callbacks is not None and callbacks.check_cancel is not None
        callbacks.check_cancel()
        raise AssertionError('unreachable')

    monkeypatch.setattr(review_service, 'run_session_once', cancel_inside)
    with pytest.raises(InterruptedError):
        review_project(
            tmp_path,
            goal='Cancel review',
            paths=('operators/calc.py',),
            check_cancel=lambda: (_ for _ in ()).throw(InterruptedError()),
        )
