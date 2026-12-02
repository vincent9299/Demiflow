"""Reports project original effect state without inventing HTTP outcome metrics."""
import hashlib
import json
import sqlite3

import pytest

from demiflow.execution.contracts.dataflow import EffectCommand
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.journal.run_reader import RunReadError
from demiflow.execution.pipeline.run_context import RunContext


def transition(run, action, effect, kind, budget=None):
    command = EffectCommand(identity([action, effect, kind]), kind, effect, 'actor',
                            identity('original-request'), None, budget or {})
    return run.journal.transition_effect(run.fence, action, command, ceilings={'requests': 20})


def digest(run):
    return hashlib.sha256((run.directory / 'run.sqlite').read_bytes()).hexdigest()


def test_report_reads_real_effect_transactions_but_budget_is_not_a_sent_count(tmp_path):
    with RunContext.start(tmp_path / 'run') as run:
        for action, effect, state in [('selected', 'one', 'unknown'), ('selected', 'two', 'sent'),
                                      ('other', 'three', 'reserved')]:
            transition(run, action, effect, 'reserve', {'requests': 1})
            if state != 'reserved':
                transition(run, action, effect, 'mark_sent')
            if state == 'unknown':
                transition(run, action, effect, 'unknown')
    before = digest(run)
    facts = run.report(action_ids=['selected'])['native_facts']
    assert [(item['effect_id'], item['state']) for item in facts['effects']] == [('one', 'unknown'), ('two', 'sent')]
    assert facts['budgets']['requests']['consumed'] == 3
    assert facts['request_outcomes'] == dict(availability='unavailable', sent=None, completed=None,
        unknown=None, reason='ordinary_request_outcomes_not_recorded')
    assert run.report(detail='identity')['native_facts']['effects'] is None
    assert digest(run) == before


def test_historical_attempt_does_not_relabel_current_effect_state(tmp_path):
    with pytest.raises(RuntimeError):
        with RunContext.start(tmp_path / 'run') as first:
            transition(first, 'original', 'one', 'reserve')
            transition(first, 'original', 'one', 'mark_sent')
            raise RuntimeError('original attempt stopped')
    with RunContext.resume(first.ref) as second:
        transition(second, 'original', 'one', 'unknown')
        assert second.report(attempt=1)['native_facts']['effects'] is None
        assert second.report()['native_facts']['effects'][0]['state'] == 'unknown'


def test_effect_report_keeps_original_sql_filter_and_explicit_page_boundary(tmp_path):
    with RunContext.start(tmp_path / 'run') as run:
        for i in range(65):
            transition(run, 'original', f'effect-{i:03}', 'reserve')
    before = digest(run)
    facts = run.report()['native_facts']
    assert len(facts['effects']) == 64 and facts['availability'] == 'partial'
    assert facts['next_effect_after'] == ('original', 'effect-063')
    assert run.report(action_ids=[])['native_facts']['effects'] == []
    assert digest(run) == before


@pytest.mark.parametrize('document', [json.dumps({'state': 'invented'}), 'x' * (1024**2 + 1), b'{}'],
                         ids=['unknown-state', 'oversized', 'blob'])
def test_unselected_bad_effect_cannot_break_selected_facts_and_selected_bad_effect_is_not_empty(tmp_path, document):
    with RunContext.start(tmp_path / 'run') as run:
        transition(run, 'selected', 'one', 'reserve')
    with sqlite3.connect(run.directory / 'run.sqlite') as db:
        db.execute('INSERT INTO runtime_effects VALUES (?,?,?)', ('other', 'bad', document))
    before = digest(run)
    assert run.report(action_ids=['selected'])['native_facts']['effects'][0]['state'] == 'reserved'
    with pytest.raises(RunReadError):
        run.report(action_ids=['other'])
    assert digest(run) == before
