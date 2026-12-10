"""Public run queries retain the original bounded reader without a lifecycle."""
import hashlib
import json
import sqlite3

import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig, RunRef, report_run
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution.journal.run_reader import RunReadError
from demiflow.execution.pipeline.run_context import RunContext
from test_dataset_run_entry import independent
from test_operator_checkpoint_execution import operator_store_capability


def digest(directory):
    return {str(path.relative_to(directory)): hashlib.sha256(path.read_bytes()).hexdigest()
            for path in directory.rglob('*') if path.is_file()}


def forbid_lifecycle(monkeypatch):
    def forbidden(*args, **kwargs):
        raise AssertionError('Read-only report entered an execution or writer lifecycle')
    monkeypatch.setattr(RunContext, '__init__', forbidden)
    monkeypatch.setattr(RunJournal, '__init__', forbidden)
    monkeypatch.setattr(RunJournal, '_connection', forbidden)


def test_public_result_reference_and_directory_read_the_same_real_run(
        tmp_path, monkeypatch, independent):
    directory = tmp_path/'run'
    result = data.range(2).run(directory=directory,
        execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread'))
    before = digest(directory)
    forbid_lifecycle(monkeypatch)
    reports = [report_run(selection, detail='full') for selection in
               (result, result.run_ref, directory, str(directory))]
    assert all(report == reports[0] for report in reports)
    value = reports[0]
    assert value['state']['status'] == 'succeeded'
    assert value['native_facts']['identity']['run_id'] == result.run_ref.run_id
    assert set(value['native_facts']['actions']) == {'action-1'}
    assert value['diagnostics']['availability'] == 'unavailable'
    assert report_run(result, action_ids=[])['native_facts']['actions'] == {}
    assert digest(directory) == before
    with pytest.raises(RunReadError, match='identity differs'):
        report_run(RunRef(str(directory), 'wrong-run'))


def test_active_query_uses_original_owner_and_never_acquires_a_second_lease(tmp_path, monkeypatch):
    with RunContext.start(tmp_path/'run') as run:
        before = digest(run.directory)
        with monkeypatch.context() as patch:
            forbid_lifecycle(patch)
            report = report_run(run.ref)
            assert report['state']['status'] == 'running'
            assert report['native_facts'] == run.report()['native_facts']
            assert digest(run.directory) == before


def test_public_historical_query_keeps_current_native_facts_out_of_old_attempt(tmp_path, monkeypatch):
    with pytest.raises(RuntimeError, match='interrupted'):
        with RunContext.start(tmp_path/'run') as first:
            first.journal.reserve_budgets(first.fence, 'first', {'requests': (1, 10)})
            raise RuntimeError('interrupted')
    with RunContext.resume(first.ref) as second:
        second.journal.reserve_budgets(second.fence, 'second', {'requests': (2, 10)})
    before = digest(second.directory)
    forbid_lifecycle(monkeypatch)
    old = report_run(first.ref, attempt=1, detail='full')
    assert old['state']['attempt'] == 1 and old['current_attempt'] == 2
    assert old['native_facts']['budgets'] is None
    assert old['native_facts']['reason'] == 'historical_native_snapshot_not_recorded'
    assert report_run(first.ref)['native_facts']['budgets']['requests']['consumed'] == 3
    assert digest(second.directory) == before


def test_directory_can_read_old_facts_without_inventing_a_native_identity(tmp_path, monkeypatch):
    with RunContext.start(tmp_path/'old') as run:
        pass
    with sqlite3.connect(run.directory/'run.sqlite') as db:
        db.execute('DROP TABLE runtime_identity')
    before = digest(run.directory)
    forbid_lifecycle(monkeypatch)
    report = report_run(run.directory)
    assert report['state']['status'] == 'succeeded'
    assert report['native_facts']['identity'] is None
    with pytest.raises(RunReadError, match='identity differs'):
        report_run(run.ref)
    assert digest(run.directory) == before


def test_public_optional_samples_use_the_selected_existing_location_only(tmp_path, monkeypatch):
    from demiflow.execution.journal.run_telemetry import connect
    from test_run_context_report import _sample
    diagnostic_root = tmp_path/'samples'
    config = ExecutionConfig(diagnostics=(('callback_timing', 1.),),
        diagnostic_buffer_bytes=65536, diagnostics_root=diagnostic_root)
    with RunContext.start(tmp_path/'run', execution=config) as run:
        pass
    diagnostic_root.mkdir()
    db = connect(diagnostic_root/'telemetry.sqlite', write=True)
    with db:
        for i in range(1, 603):
            point = _sample(i)
            db.execute('INSERT INTO samples VALUES (?,?,?,?,?)',
                (i, point['attempt'], point['epoch'], point['time'], json.dumps(point)))
    db.close()
    before = digest(tmp_path)
    forbid_lifecycle(monkeypatch)
    absent = report_run(run.ref, detail='full')
    assert absent['diagnostics']['availability'] == 'unavailable'
    actual = report_run(run.ref, detail='full', diagnostics_root=diagnostic_root)
    assert actual['native_facts'] == absent['native_facts']
    assert actual['diagnostics'] == run.report(detail='full')['diagnostics']
    assert actual['diagnostics']['availability'] == 'partial'
    assert actual['diagnostics']['truncated'] and len(actual['diagnostics']['points']) == 600
    assert digest(tmp_path) == before


@pytest.mark.parametrize('reference', [None, False, {}, [], '', 'bad\x00path', 'x'*4097])
def test_bad_public_selection_does_not_touch_the_reader(tmp_path, monkeypatch, reference):
    from demiflow.execution.journal import run_report
    def forbidden(*args, **kwargs):
        raise AssertionError('Invalid passive selection opened storage')
    monkeypatch.setattr(run_report, 'read_run', forbidden)
    with pytest.raises((ValueError, TypeError)):
        report_run(reference)


def test_missing_or_symlinked_report_never_creates_or_repairs_history(tmp_path, monkeypatch):
    with RunContext.start(tmp_path/'run'):
        pass
    link = tmp_path/'alias'
    link.symlink_to(tmp_path/'run', target_is_directory=True)
    before = digest(tmp_path)
    forbid_lifecycle(monkeypatch)
    for path in (link, tmp_path/'missing'):
        with pytest.raises(RunReadError):
            report_run(path)
    assert digest(tmp_path) == before
    assert not (tmp_path/'missing').exists()


def test_public_report_is_discoverable_without_public_run_context():
    from demiflow.forge.runtime.context.sdk import build_reference, select_apis
    entry, = select_apis(build_reference(), api='demiflow.execution:report_run')
    assert 'RunResult' in entry['documentation'] and 'does not create a run' in entry['documentation']
