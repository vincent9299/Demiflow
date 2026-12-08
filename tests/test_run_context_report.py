"""A report reads original facts; optional samples cannot become recovery evidence."""
import hashlib
import json
import sqlite3

import pytest

from demiflow import data
from demiflow.execution.journal.run_reader import RunReadError
from demiflow.execution.journal.run_telemetry import connect, series
from demiflow.execution.pipeline.run_context import ExecutionConfig, RunContext


def _digest(run):
    return hashlib.sha256((run.directory / 'run.sqlite').read_bytes()).hexdigest()


def test_completed_native_report_reads_original_actions_and_budget_without_writes(tmp_path, monkeypatch):
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(worker_mode='thread')) as run:
        rows = data.from_items([{'i': 1}, {'i': 2}]).take_all(max_rows=2, max_bytes=65536)
        assert rows == [{'i': 1}, {'i': 2}]
        run.journal.reserve_budgets(run.fence, 'actual-charge', {
            'requests': (2, 3), 'requests-' + 'a' * 64: (1, 4),
            'b' * 128: (2, 5), 'b' * 127 + 'c': (3, 6)})
    before = _digest(run)
    monkeypatch.setattr(run.journal, '_connection', lambda *a, **k: pytest.fail('Writer opened'))
    full = run.report(detail='full')
    facts = full['native_facts']
    assert full['state']['status'] == 'succeeded' and facts['identity']['run_id'] == run.ref.run_id
    assert facts['actions'] and facts['scope'] == 'run_cumulative'
    expected = {
        'requests': {'consumed': 2, 'ceiling': 3},
        'requests-' + 'a' * 64: {'consumed': 1, 'ceiling': 4},
        'b' * 128: {'consumed': 2, 'ceiling': 5},
        'b' * 127 + 'c': {'consumed': 3, 'ceiling': 6}}
    assert {name: facts['budgets'][name] for name in expected} == expected
    assert full['observations'] == [] and full['diagnostics']['availability'] == 'disabled'
    selected = next(iter(facts['actions']))
    summary = run.report(action_ids=(selected,))
    assert set(summary['native_facts']['actions']) == {selected}
    assert summary['native_facts']['actions'][selected]['result'] == facts['actions'][selected]['result']
    assert run.report(detail='identity')['native_facts']['actions'] is None
    assert _digest(run) == before


def test_historical_report_never_relabels_current_cumulative_facts(tmp_path):
    with pytest.raises(RuntimeError, match='interrupted'):
        with RunContext.start(tmp_path / 'run') as first:
            first.journal.reserve_budgets(first.fence, 'first', {'requests': (1, 10)})
            raise RuntimeError('interrupted')
    with RunContext.resume(first.ref) as second:
        second.journal.reserve_budgets(second.fence, 'second', {'requests': (2, 10)})
        old = second.report(attempt=1, detail='full')
        assert old['state']['attempt'] == 1 and old['current_attempt'] == 2
        assert old['native_facts']['budgets'] is None
        assert old['native_facts']['reason'] == 'historical_native_snapshot_not_recorded'
        assert second.report()['native_facts']['budgets']['requests']['consumed'] == 3


def test_action_filter_is_applied_in_sql_and_selected_corruption_stays_an_error(tmp_path):
    with RunContext.start(tmp_path / 'run') as run:
        run.journal.bind_execution_action(run.fence, 'wanted', {'kind': 'fixture'})
        run.journal.complete_execution_action(run.fence, 'wanted', {'done': True})
    with sqlite3.connect(run.directory / 'run.sqlite') as db:
        # Hostile unselected history must not consume the selected report's budget.
        db.execute('INSERT INTO runtime_actions(action_id,declaration,snapshot,result) VALUES (?, ?, NULL, ?)',
                   ('unselected', '{}', json.dumps('x' * (1024**2 + 1))))
        db.execute('INSERT INTO action_events(sequence,attempt,action_id,kind,document) VALUES (1,1,?,?,?)',
                   ('unselected', 'failed', json.dumps('x' * (16 * 1024**2 + 1))))
    assert set(run.report(action_ids=['wanted'])['native_facts']['actions']) == {'wanted'}
    with pytest.raises(RunReadError) as refused:
        run.report(action_ids=['unselected'])
    assert refused.value.code == 'resource_limit'
    for invalid in ('wanted', [True], [1], {'wanted'}, None):
        if invalid is None:
            with pytest.raises(RunReadError):
                run.report(detail='invented')
        else:
            with pytest.raises(RunReadError):
                run.report(action_ids=invalid)


def test_native_action_report_has_explicit_page_boundary(tmp_path):
    with RunContext.start(tmp_path / 'run') as run:
        for i in range(65):
            run.journal.bind_execution_action(run.fence, f'action-{i:03}', {'kind': 'fixture'})
            run.journal.complete_execution_action(run.fence, f'action-{i:03}', {'done': True})
    facts = run.report()['native_facts']
    assert len(facts['actions']) == 64 and facts['truncated']
    assert facts['availability'] == 'partial' and facts['next_action_after'] == 'action-063'
    assert set(run.report(action_ids=['action-064'])['native_facts']['actions']) == {'action-064'}


def _sample(i, *, attempt=1, action='selected'):
    return dict(kind='engine_sample', sequence=i, attempt=attempt, epoch='a' * 32, time=float(i),
        action_id=action, occurrence_id='node', category='callback_timing', count=1,
        total_ns=10, min_ns=10, max_ns=10, error_count=0, probability=1.,
        coverage='partial', p50_ns=None, p95_ns=None, overflow_count=0)


def test_optional_report_filters_actual_samples_and_corruption_does_not_hide_facts(tmp_path):
    config = ExecutionConfig(diagnostics=(('callback_timing', 1.),), diagnostic_buffer_bytes=65536)
    with RunContext.start(tmp_path / 'run', execution=config) as run:
        pass
    assert run.report(detail='full')['diagnostics']['availability'] == 'unavailable'
    db = connect(run.directory / 'telemetry.sqlite', write=True)
    with db:
        for i in range(1, 602):
            point = _sample(i, action='selected' if i % 2 else 'other')
            db.execute('INSERT INTO samples VALUES (?,?,?,?,?)',
                       (i, point['attempt'], point['epoch'], point['time'], json.dumps(point)))
    db.close()
    assert series(run.directory, points=600)['truncated']
    value = run.report(detail='full', action_ids=['selected'])
    diagnostic = value['diagnostics']
    assert diagnostic['availability'] == 'partial' and diagnostic['truncated']
    assert diagnostic['time_range'] == [3., 601.]
    assert all(p['action_id'] == 'selected' for p in diagnostic['points'])
    before = _digest(run)
    (run.directory / 'telemetry.sqlite').write_bytes(b'corrupt optional data')
    unavailable = run.report(detail='full')
    assert unavailable['state'] == value['state']
    assert unavailable['diagnostics']['availability'] == 'unavailable'
    assert _digest(run) == before


@pytest.mark.parametrize('name', ['x' * 129, 'x' * 4096, '', 'has space', 'bad/name',
    'x\x00suffix', '汉', b'valid_ascii', 123, 1.25, None])
def test_native_budget_reader_rejects_invalid_identity_without_casting_or_truncating(tmp_path, name):
    with RunContext.start(tmp_path/'run') as run:
        pass
    with sqlite3.connect(run.directory/'run.sqlite') as db:
        # Untrusted old files can carry any storage class; no TEXT affinity may
        # convert an integer/blob into an apparently valid identity first.
        db.execute('DROP TABLE runtime_budgets')
        db.execute('CREATE TABLE runtime_budgets(name,consumed,ceiling)')
        db.execute('INSERT INTO runtime_budgets VALUES (?,?,?)', (name, 1, 2))
    before = _digest(run)
    with pytest.raises(RunReadError, match='Invalid original native budget'):
        run.report(detail='full')
    assert _digest(run) == before


@pytest.mark.parametrize('consumed,ceiling', [(-1, 2), (3, 2), (0, -1), (1.5, 2),
    (1, 2.5), ('1', 2), (1, '2'), (None, 2), (1, None), (0, 2**63-1)])
def test_native_budget_reader_keeps_original_integer_and_ceiling_contract(tmp_path, consumed, ceiling):
    with RunContext.start(tmp_path/'run') as run:
        pass
    with sqlite3.connect(run.directory/'run.sqlite') as db:
        db.execute('DROP TABLE runtime_budgets')
        db.execute('CREATE TABLE runtime_budgets(name,consumed,ceiling)')
        db.execute('INSERT INTO runtime_budgets VALUES (?,?,?)', ('requests', consumed, ceiling))
    before = _digest(run)
    if (consumed, ceiling) == (0, 2**63-1):
        assert run.report()['native_facts']['budgets']['requests'] == dict(consumed=consumed, ceiling=ceiling)
    else:
        with pytest.raises(RunReadError, match='Invalid original native budget'):
            run.report(detail='full')
    assert _digest(run) == before


def test_native_budget_reader_preserves_original_256_entry_boundary(tmp_path):
    with RunContext.start(tmp_path/'run') as run:
        for i in range(257):
            run.journal.reserve_budgets(run.fence, f'original-{i:03}', {f'budget-{i:03}': (1, 2)})
    before = _digest(run)
    facts = run.report()['native_facts']
    assert facts['truncated'] and facts['availability'] == 'partial'
    assert len(facts['budgets']) == 256
    assert set(facts['budgets']) == {f'budget-{i:03}' for i in range(256)}
    assert _digest(run) == before
