"""Client-agnostic tests for ``DeliveryReview``, ``report_events``, ``recent_review``, and rework helpers."""
from __future__ import annotations

from contextlib import contextmanager
from hashlib import sha256
import json
import sqlite3
from typing import Any

import pytest

from demiflow.forge.review import evidence as review_evidence
from demiflow.forge.development import build_rework_prompt, has_code_changes
import demiflow.forge.review as review_pkg
from demiflow.forge.review import (
    DeliveryReview,
    MAX_GOAL_BYTES,
    MAX_REVIEW_CALLS,
    MAX_REVIEW_SECONDS,
    REVIEW_SECONDS,
    ReviewFormatError,
    render_review,
    report_events,
    review_project,
)
import demiflow.forge.review.service as review_service
from demiflow.forge.runtime.agents.contracts import AgentEvent
from demiflow.forge.runtime.session import SessionCallbacks, SessionOptions, TurnResult
from demiflow.forge.schema import ForgeError
from demiflow.workbench.conversations.store import Store
from demiflow.forge.source_snapshot import capture, differences


class _MinimalReviewStore:
    """In-memory/SQLite fixture matching the exact ``turns`` & ``events`` contract queried by ``recent_review``."""

    def __init__(self, db_path):
        self.db_path = db_path
        self.recorded_events: list[tuple[str, str, dict[str, Any]]] = []
        self._seq = 0
        with self.connect() as db:
            db.executescript(
                """
                CREATE TABLE turns(
                  id TEXT PRIMARY KEY,
                  session TEXT NOT NULL,
                  created REAL NOT NULL,
                  result TEXT
                );
                CREATE TABLE events(
                  session TEXT NOT NULL,
                  sequence INTEGER NOT NULL,
                  turn TEXT NOT NULL,
                  body TEXT NOT NULL,
                  PRIMARY KEY(session, sequence)
                );
                """
            )

    @contextmanager
    def connect(self):
        conn = sqlite3.connect(self.db_path)
        try:
            yield conn
            conn.commit()
        finally:
            conn.close()

    def event(self, turn_id: str, kind: str, data: dict[str, Any], *, session: str = 's1') -> None:
        self.recorded_events.append((turn_id, kind, data))
        self._seq += 1
        body = json.dumps({'type': kind, 'data': data}, ensure_ascii=False)
        with self.connect() as db:
            db.execute(
                'INSERT INTO events(session, sequence, turn, body) VALUES (?, ?, ?, ?)',
                (session, self._seq, turn_id, body),
            )

    def save_turn(self, turn_id: str, session: str, created: float, result: dict[str, Any] | None) -> None:
        encoded = json.dumps(result, ensure_ascii=False) if result is not None else None
        with self.connect() as db:
            db.execute(
                'INSERT INTO turns(id, session, created, result) VALUES (?, ?, ?, ?)',
                (turn_id, session, created, encoded),
            )


def test_forge_review_public_exports_and_thin_evidence_forwarding():
    expected_exports = {
        'review_project',
        'render_review',
        'report_events',
        'DeliveryReview',
        'ReviewFormatError',
        'REVIEW_SECONDS',
        'MAX_REVIEW_SECONDS',
        'MAX_REVIEW_CALLS',
        'MAX_GOAL_BYTES',
    }
    assert set(review_pkg.__all__) == expected_exports
    assert REVIEW_SECONDS == 1800 and MAX_REVIEW_SECONDS == 3600
    assert MAX_REVIEW_CALLS == 34 and MAX_GOAL_BYTES == 128 * 1024
    assert issubclass(ReviewFormatError, ForgeError)
    for helper in ('capture_evidence', 'verify_evidence', 'evidence_file_size', 'review_units'):
        assert callable(getattr(review_evidence, helper))


def test_delivery_review_idempotency_validation_and_conflict(tmp_path):
    store = _MinimalReviewStore(tmp_path / 'store.sqlite')
    turn = {'id': 'turn-101'}
    dr = DeliveryReview(store, turn)

    first = dr.request({'entry': 'flows/ingest.py:run', 'params': 'configs/ingest.json'})
    second = dr.request({'entry': 'flows/ingest.py:run', 'params': 'configs/ingest.json'})
    assert first == second
    assert first['request_id'] == 'turn-101' and first['status'] == 'queued'
    assert len(store.recorded_events) == 1
    assert store.recorded_events[0] == (
        'turn-101',
        'review.requested',
        {'request_id': 'turn-101', 'selection': {'entry': 'flows/ingest.py:run', 'params': 'configs/ingest.json'}},
    )

    with pytest.raises(ForgeError) as conflict_err:
        dr.request({})
    assert conflict_err.value.code == 'conflict'

    invalid_cases = (
        ['not-a-dict'],
        {'unexpected': 1},
        {'entry': 'flows/no_symbol.py'},
        {'entry': 'flows/ingest.py:123bad'},
        {'entry': 'flows/ingest.txt:run'},
        {'entry': '../outside.py:run'},
        {'params': 'configs/orphan.json'},
        {'entry': 'flows/ingest.py:run', 'params': '../escape.json'},
    )
    for bad_args in invalid_cases:
        fresh = DeliveryReview(store, {'id': 'turn-invalid'})
        with pytest.raises(ForgeError):
            fresh.request(bad_args)


def test_observed_changes_review_report_events_and_recent_review_projection(tmp_path, monkeypatch):
    root = tmp_path / 'project'
    (root / 'flows').mkdir(parents=True)
    (root / 'README.md').write_text('# Sales Flow\nComputes positive totals.\n', encoding='utf-8')
    flow_file = root / 'flows' / 'sales.py'
    flow_file.write_text('def run(rows):\n    return [r for r in rows if r["amount"] >= 0]\n', encoding='utf-8')

    before_snap = capture(root, ['flows'])
    flow_file.write_text('def run(rows):\n    return [r for r in rows if r["amount"] > 0]\n', encoding='utf-8')
    after_snap = capture(root, ['flows'])
    diffs = list(differences(before_snap, after_snap, ['flows'], root=root))
    assert [d['path'] for d in diffs] == ['flows/sales.py']

    prior = {
        'flows/sales.py': {
            'before': 'def run(rows):\n    return [r for r in rows if r["amount"] >= 0]\n',
            'after_sha256': sha256(flow_file.read_bytes()).hexdigest(),
        }
    }

    progress_events: list[dict[str, Any]] = []

    def fake_session_once(options: SessionOptions, prompt: str, *, callbacks: SessionCallbacks | None = None):
        assert options.role == 'readonly'
        if callbacks and callbacks.on_event:
            callbacks.on_event(AgentEvent(kind='tool.started', payload={'title': 'Reading README.md'}))
        payload = {
            'checks': [
                {
                    'topic': 'intent',
                    'path': 'README.md',
                    'side': 'after',
                    'line': 2,
                    'quote': 'Computes positive totals.',
                    'reason': 'Confirmed business rule in README.',
                },
                {
                    'topic': 'intent',
                    'path': 'flows/sales.py',
                    'side': 'before',
                    'line': 2,
                    'quote': 'r["amount"] >= 0',
                    'reason': 'Previous implementation included zero.',
                },
            ],
            'findings': [
                {
                    'severity': 'blocking',
                    'topic': 'execution',
                    'path': 'flows/sales.py',
                    'side': 'after',
                    'line': 2,
                    'quote': 'r["amount"] > 0',
                    'trigger': 'row without "amount" key',
                    'impact': 'Raises KeyError on malformed row',
                    'suggestion': 'Use r.get("amount", 0) > 0 or validate schema upstream',
                }
            ],
            'gaps': [],
        }
        return TurnResult(
            session_id='sess-review-sales',
            agent_name='review-agent',
            model='review-model',
            output_text=json.dumps(payload, ensure_ascii=False),
            cleanup='complete',
        )

    monkeypatch.setattr(review_service, 'run_session_once', fake_session_once)

    store = _MinimalReviewStore(tmp_path / 'chat.sqlite')
    dr = DeliveryReview(store, {'id': 'turn-1'})
    dr.request({})

    report = review_project(
        root,
        goal='Filter strictly positive sales rows safely',
        paths=('flows/sales.py',),
        prior_sources=prior,
        on_event=progress_events.append,
    )
    assert report['status'] == 'invalid'
    assert report['complete'] is True and report['current'] is True
    assert report['scope']['mode'] == 'observed_changes'
    assert report['scope']['changed'] == ['flows/sales.py']
    assert len(progress_events) == 1 and progress_events[0]['type'] == 'review.progress'
    assert '需修改' in render_review(report)

    emitted_store_events = list(report_events(report))
    assert emitted_store_events[-1][0] == 'review.completed'
    for kind, data in emitted_store_events:
        store.event('turn-1', kind, data, session='sess-a')
    store.save_turn('turn-1', 'sess-a', 100.0, {'pipeline_review': report['status'], 'review_reason': '发现阻断项'})

    summary = Store.recent_review(store, 'sess-a')
    assert summary is not None
    assert summary['turn_id'] == 'turn-1' and summary['status'] == 'invalid'
    assert summary['details'][0] == '发现阻断项'
    # `checks` events are excluded from recent_review; `findings` detail is retained
    assert any(isinstance(d, dict) and d.get('field') == 'findings' for d in summary['details'])
    assert not any(isinstance(d, dict) and d.get('field') == 'checks' for d in summary['details'])
    assert Store.recent_review(store, 'other-session') is None


def test_report_events_chunks_large_material_and_recent_review_caps_notes(tmp_path):
    large_goal = '验证超长业务目标分片：' + ('业务规则说明' * 1600)
    large_report = {
        'status': 'incomplete',
        'review_id': 'r-large',
        'goal': large_goal,
        'scope': {
            'mode': 'entry',
            'entry': 'flows/main.py:run',
            'params': 'configs/main.json',
            'base': None,
            'paths': [f'operators/op_{i}.py' for i in range(400)],
        },
        'evidence_id': 'e' * 64,
        'current': True,
        'complete': False,
        'checks': [],
        'findings': [],
        'gaps': [f'缺口说明 {i}' for i in range(10)],
        'diagnostics': [],
    }
    events = list(report_events(large_report))
    materials = [data for kind, data in events if kind == 'review.material']
    assert any(m['field'] == 'goal' for m in materials)
    assert any(m['field'] == 'scope' for m in materials)
    completed_kind, completed = events[-1]
    assert completed_kind == 'review.completed'
    assert completed['goal']['details_in_events'] is True
    assert completed['scope']['details_in_events'] is True
    assert completed['scope']['mode'] == 'entry' and completed['scope']['entry'] == 'flows/main.py:run'

    store = _MinimalReviewStore(tmp_path / 'cap.sqlite')
    for kind, data in events:
        store.event('turn-cap', kind, data, session='sess-cap')
    store.save_turn('turn-cap', 'sess-cap', 200.0, {'pipeline_review': 'incomplete'})
    capped = Store.recent_review(store, 'sess-cap')
    assert capped is not None
    assert capped['details'][-1] == '其余依据见会话中的完整评审。'
    assert len(capped['details']) == 7  # 6 items + truncation notice


def test_forge_auto_review_and_rework_helpers():
    assert has_code_changes([{'path': 'flows/main.py'}]) is True
    assert has_code_changes([{'path': 'deployment.json'}]) is True
    assert has_code_changes([{'path': 'parameters/default.json'}]) is True
    assert has_code_changes([{'path': 'README.md'}]) is False
    assert has_code_changes([{'path': 'docs/notes.md'}]) is False

    assert (
        build_rework_prompt(
            {'native_flow': {'status': 'passed'}, 'project_layout': {'status': 'passed'}},
            {
                'status': 'passed',
                'findings': [{'severity': 'suggestion', 'path': 'flows/a.py', 'line': 1, 'impact': 'style'}],
            },
        )
        is None
    )

    prompt = build_rework_prompt(
        {
            'native_flow': {
                'status': 'failed',
                'diagnostics': [{'rule': 'FL-03', 'path': 'flows/a.py', 'line': 12, 'detail': 'bad arg'}],
            }
        },
        {
            'status': 'invalid',
            'findings': [
                {
                    'severity': 'blocking',
                    'path': 'operators/b.py',
                    'line': 8,
                    'trigger': 'empty input',
                    'impact': 'crashes',
                    'suggestion': 'guard None',
                }
            ],
        },
    )
    assert prompt is not None
    assert '[Forge 自动返工 1/1]' in prompt
    assert 'FL-03' in prompt and 'flows/a.py:12' in prompt
    assert 'operators/b.py:8' in prompt and 'guard None' in prompt


def test_forge_auto_rework_deduplicates_and_respects_python_config(tmp_path):
    proj = tmp_path / 'proj_no_py'
    proj.mkdir()
    (proj / 'workspace.json').write_text('{"entries": {}}\n', encoding='utf-8')

    repeated = [
        {'rule': 'FL-02', 'path': 'operators/bindings.py', 'line': 33, 'detail': 'bad call'},
        {'rule': 'FL-02', 'path': 'operators/bindings.py', 'line': 33, 'detail': 'bad call'},
        {'rule': 'FL-02', 'path': 'operators/bindings.py', 'line': 33, 'detail': 'bad call'},
        {'rule': 'FL-02', 'path': 'operators/bindings.py', 'line': 33, 'detail': 'bad call'},
        {'rule': 'FL-07', 'path': 'operators/bindings.py', 'line': 47, 'detail': 'With'},
        {'rule': 'FL-07', 'path': 'operators/bindings.py', 'line': 47, 'detail': 'With'},
        {'rule': 'FL-07', 'path': 'operators/other.py', 'line': 9, 'detail': 'distinct issue'},
    ]
    prompt = build_rework_prompt(
        {'native_flow': {'status': 'failed', 'diagnostics': repeated}},
        None,
        project_root=proj,
    )
    assert prompt.count('operators/bindings.py:33') == 1
    assert '（共 4 处）' in prompt
    assert '（共 2 处）' in prompt
    assert 'operators/other.py:9' in prompt
    assert '未配置业务 Python' in prompt

    (proj / 'workspace.json').write_text('{"entries": {}, "python": "/opt/venv/bin/python"}\n', encoding='utf-8')
    prompt_with_py = build_rework_prompt(
        {'native_flow': {'status': 'failed', 'diagnostics': repeated[:1]}},
        None,
        project_root=proj,
    )
    assert '项目测试验证' in prompt_with_py
    assert '未配置业务 Python' not in prompt_with_py

    (proj / 'workspace.json').write_text('{"entries": {}}\n', encoding='utf-8')
    prompt_with_registry_py = build_rework_prompt(
        {'native_flow': {'status': 'failed', 'diagnostics': repeated[:1]}},
        None,
        project_root=proj,
        project_python='/opt/workbench/venv/bin/python',
    )
    assert '项目测试验证' in prompt_with_registry_py
    assert '未配置业务 Python' not in prompt_with_registry_py
