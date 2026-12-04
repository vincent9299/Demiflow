"""Frozen M13/M14 seams reject before fetching and keep original snapshots."""
from dataclasses import replace
import json
import time

import pytest

from demiflow.errors import ExecutionConflict
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.journal.run_reader import _ReadonlyJournal, RunReadError
from test_module_15_typed_closures import stored


def commit(journal, key='commit', sequence=1, *, payload=None, receipts=()):
    with journal.execution_guard('fence') as db:
        db.execute('INSERT INTO runtime_commits(commit_id,action_id,sequence,status,intent,prepared) '
                   'VALUES (?,?,?,?,?,?)', (key, 'action', sequence, 'prepared',
                    json.dumps({'payload': payload}), '{}'))
        for i, value in enumerate(receipts):
            db.execute('INSERT INTO runtime_receipts(commit_id,sink_id,document) VALUES (?,?,?)',
                       (key, 'sink-' + str(i), json.dumps(value)))


def page(journal, bounds, after=0, deadline=None):
    return journal.native_recovery_commit_page('fence', 'action', after_sequence=after,
        bounds=bounds, deadline=time.monotonic() + 5 if deadline is None else deadline)


def test_whole_fact_sequence_receipts_snapshot_and_fence(tmp_path):
    with stored(tmp_path) as (journal, _, bounds):
        commit(journal, receipts=({'confirmed': True}, {'rows': 3}))
        commit(journal, 'next', 2)
        before = journal.path.read_bytes()
        fact = page(journal, bounds)
        assert fact == journal.execution_commit('commit')
        assert len(fact['receipts']) == 2
        assert page(journal, bounds, fact['sequence'])['commit_id'] == 'next'
        assert page(journal, bounds, 2) is None
        assert journal.path.read_bytes() == before
        with pytest.raises(ExecutionConflict):
            journal.native_recovery_commit_page('old', 'action', after_sequence=0,
                bounds=bounds, deadline=time.monotonic() + 5)
        with pytest.raises(DataflowError, match='deadline'):
            page(journal, bounds, deadline=time.monotonic() - 1)


@pytest.mark.parametrize('payload,receipts', [('x' * 16000, ()), (None, ({'x': 'a' * 5000},) * 3)], ids=['large-intent', 'aggregate-receipts'])
def test_complete_fact_budget_is_checked_before_decode(tmp_path, monkeypatch, payload, receipts):
    with stored(tmp_path) as (journal, _, bounds):
        commit(journal, payload=payload, receipts=receipts)
        monkeypatch.setattr(_ReadonlyJournal, '_commit', lambda *a: pytest.fail('unadmitted fact decoded'))
        with pytest.raises(DataflowError) as error:
            page(journal, replace(bounds, max_control_bytes=10000))
        assert error.value.code == 'BUDGET_EXCEEDED'


def test_node_expansion_is_checked_before_complete_fact_fetch(tmp_path, monkeypatch):
    with stored(tmp_path) as (journal, _, bounds):
        commit(journal, payload=[0] * 1000)
        monkeypatch.setattr(_ReadonlyJournal, '_commit', lambda *a: pytest.fail('unadmitted tree decoded'))
        with pytest.raises(DataflowError) as error:
            page(journal, replace(bounds, max_resident_bytes=100000))
        assert error.value.code == 'BUDGET_EXCEEDED'


def test_readonly_initial_facts_use_remaining_bounds_and_do_not_write(tmp_path):
    with stored(tmp_path) as (journal, _, bounds):
        journal.bind_source('fence', 'sealed', {'payload': 'x' * 16000})
        reader = _ReadonlyJournal(tmp_path, deadline=time.monotonic() + 5)
        before = journal.path.read_bytes()
        assert reader.source_binding('sealed', bounds=bounds) == journal.source_binding('sealed')
        assert reader.recovery_identity(bounds=bounds) == journal.recovery_identity()
        with pytest.raises(RunReadError) as error:
            reader.source_binding('sealed', bounds=replace(bounds, max_control_bytes=10000))
        assert error.value.code == 'resource_limit'
        with pytest.raises(RunReadError):
            reader.recovery_identity(bounds=replace(bounds, max_resident_bytes=1))
        assert journal.path.read_bytes() == before


def test_optional_index_capacity_requires_original_owner_and_protected_fixed_entry(tmp_path):
    from demiflow.execution.storage.optional_index import INDEX_NAME
    with stored(tmp_path) as (journal, _, bounds):
        assert journal.optional_material_index_capacity('fence') is None
        journal.bind_optional_material_index('fence', 131072)
        before = journal.path.read_bytes()
        journal.check_execution_owner('fence')
        assert journal.optional_material_index_capacity('fence') == 131072
        assert journal.path.read_bytes() == before
        for method in (journal.check_execution_owner, journal.optional_material_index_capacity):
            with pytest.raises(ExecutionConflict):
                method('old')
        with journal.execution_guard('fence') as db:
            db.execute('UPDATE runtime_artifacts SET protected=0 WHERE path=?', (INDEX_NAME,))
        with pytest.raises(DataflowError, match='reservation'):
            journal.optional_material_index_capacity('fence')
