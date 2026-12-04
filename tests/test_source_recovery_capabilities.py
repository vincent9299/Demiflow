"""Fixed source facts, actual SQL capabilities and exact original resume positions."""
from dataclasses import replace
import sqlite3
from types import SimpleNamespace as NS

import pytest

from demiflow.data.sources import SqlSource, FileSource, LanceSource
from demiflow.execution.contracts.dataflow import SourceCursor, CONTROL_INT_MAX
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.sources import snapshots as source
from demiflow.execution.sources.source_readers import LanceReader, SqlReader
from test_runtime_v3_p import _policy
from test_runtime_v3_s import source_policy, FakeStore, make_bounds, make_services, first_split, load_inline, drain

# M09-M05-SOURCE-OPEN-OWNERSHIP-T1: this file's writer keeps every source
# opening owner handed to register_opening and cleans it through that owner.
_SOURCE_OPENINGS = []


def register_opening(opening):
    _SOURCE_OPENINGS.append(opening)


@pytest.fixture(autouse=True)
def _close_source_openings():
    start = len(_SOURCE_OPENINGS)
    yield
    owners = _SOURCE_OPENINGS[start:]
    del _SOURCE_OPENINGS[start:]
    for owner in reversed(owners):
        owner.close()


def policy(recovery):
    return _policy(required_recovery=recovery)


def sql_fixture(tmp_path, *, recovery='checkpoint', options=None):
    path = tmp_path / 'database.sqlite'
    with sqlite3.connect(path) as conn:
        conn.execute('CREATE TABLE data (a INTEGER, b TEXT)')
        conn.executemany('INSERT INTO data VALUES (?, ?)', [(0, 'one'), (1, 'two')])
    calls = []
    def connect():
        calls.append('connect')
        return sqlite3.connect(path)
    plan = SqlSource('SELECT a,b FROM data ORDER BY a', connect, options or {})
    store = FakeStore()
    snapshot = source.snapshot_source(plan, action=NS(action_id='action'), store=store,
        bounds=make_bounds(), policy=policy(recovery))
    split = first_split(snapshot, plan)
    services = make_services(store, plan, snapshot.source_id)
    return plan, snapshot, split, services, calls


def test_sql_seek_cannot_be_authorized_by_option_strings(tmp_path):
    for options in ({'snapshot_id':'claimed'}, {'keyset':['a','b']}):
        plan = SqlSource('SELECT 1', lambda: (_ for _ in ()).throw(AssertionError('opened SQL')), options)
        with pytest.raises(DataflowError, match='proven connector'):
            source.snapshot_source(plan, action=NS(action_id='action'), store=FakeStore(), bounds=make_bounds(), policy=source_policy())


def test_sql_attempt_only_delivers_directly_and_cannot_resume(tmp_path):
    plan, snapshot, split, services, calls = sql_fixture(tmp_path, recovery='attempt_only')
    assert snapshot.replay == 'attempt_only' and calls == []
    reader = source.open_source_reader(snapshot, split, cursor=None, services=services, register_opening=register_opening)
    assert reader._spooled is None and len(calls) == 1
    row = reader.next_record().record
    assert dict(row.inline) == {'a':0, 'b':'one'}
    assert row.source_position['last_key'] == 0 and reader._offset['last_key'] == 1
    reader.acknowledge_output()
    cursor = reader.snapshot()
    reader.close()
    with pytest.raises(DataflowError, match='attempt_only'):
        source.open_source_reader(snapshot, split, cursor=cursor, services=services, register_opening=register_opening)
    assert len(calls) == 1


def test_sql_spool_restores_original_bytes_without_querying_again(tmp_path):
    plan, snapshot, split, services, calls = sql_fixture(tmp_path)
    assert snapshot.replay == 'durable_spool'
    reader = source.open_source_reader(snapshot, split, cursor=None, services=services, register_opening=register_opening)
    assert dict(reader.next_record().record.inline)['a'] == 0
    reader.acknowledge_output()
    cursor = reader.snapshot()
    reader.close()
    resumed = source.open_source_reader(snapshot, split, cursor=cursor, services=services, register_opening=register_opening)
    assert [load_inline(record, services.store)['a'] for record in drain(resumed)] == [1]
    resumed.close()
    assert len(calls) == 1
    with pytest.raises(DataflowError, match='already completed spool'):
        source.open_source_reader(snapshot, split, cursor=replace(cursor, offset=dict(last_key=1)), services=services, register_opening=register_opening)
    assert len(calls) == 1


def test_sql_columns_and_ordinal_reject_before_ambiguous_row_or_next_fetch():
    with pytest.raises(DataflowError, match='unique'):
        SqlReader._column_names(NS(description=[('same',), ('same',)]))
    reader = SqlReader.__new__(SqlReader)
    reader._spool_index = CONTROL_INT_MAX
    with pytest.raises(DataflowError, match='control integer bound'):
        reader._advance()  # No cursor/stream exists: guard must precede access.


def test_file_uses_sealed_path_and_rejects_resume_past_actual_eof(tmp_path, monkeypatch):
    home, other = tmp_path/'home', tmp_path/'other'
    home.mkdir();other.mkdir()
    (home/'rows.jsonl').write_text('{"x":1}\n')
    (other/'rows.jsonl').write_text('{"x":999}\n')
    monkeypatch.chdir(home)
    plan = FileSource('json', ('rows.jsonl',), {'include_paths': True})
    store = FakeStore()
    snapshot = source.snapshot_source(plan, action=NS(action_id='action'), store=store, bounds=make_bounds(), policy=source_policy())
    split = first_split(snapshot, plan)
    services = make_services(store, plan, snapshot.source_id)
    monkeypatch.chdir(other)
    reader = source.open_source_reader(snapshot, split, cursor=None, services=services, register_opening=register_opening)
    assert dict(reader.next_record().record.inline) == {'x':1, 'path':'rows.jsonl'}
    reader.close()
    cursor = SourceCursor(split.split_id, {'file_index':0, 'record_index':2}, 2, False, None, ())
    with pytest.raises(DataflowError, match='ended before its saved cursor'):
        source.open_source_reader(snapshot, split, cursor=cursor, services=services, register_opening=register_opening)


def test_lance_resume_wrapper_closes_original_and_rejects_skipped_tail():
    reader = LanceReader.__new__(LanceReader)
    reader._global=False;reader._fragment_ids=(7,9)
    closed=[]
    def rows():
        try:
            yield 7,0,{'a':0}
            yield 9,0,{'a':1}
        finally:
            closed.append(True)
    wrapped=reader._resume_rows(rows(),7,2)
    with pytest.raises(DataflowError, match='saved row cursor'):
        next(wrapped)
    assert closed == [True]
    closed.clear()
    wrapped=reader._prepend_rows(iter([('prefix',)]),rows())
    assert next(wrapped) == ('prefix',)
    wrapped.close()
    # Closing an unstarted generator must not start source execution.
    assert closed == []
