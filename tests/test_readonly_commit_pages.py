"""Original commit paging is bounded, read-only and loss-intolerant."""
import hashlib
import json
import os
import sqlite3

import pytest

from demiflow.execution.contracts.recovery_contract import COMMIT_STATES
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution.journal.run_reader import _ReadonlyJournal, RunReadError, read_run


def fixture(tmp_path, count=33):
    with sqlite3.connect(tmp_path / 'run.sqlite') as db:
        db.execute('CREATE TABLE runtime_commits (commit_id TEXT PRIMARY KEY, action_id TEXT, '
                   'sequence INTEGER, status TEXT, intent TEXT, prepared TEXT, UNIQUE(action_id,sequence))')
        db.execute('CREATE TABLE runtime_receipts (commit_id TEXT,sink_id TEXT,document TEXT)')
        db.executemany('INSERT INTO runtime_commits VALUES (?,?,?,?,?,?)', [
            (f'commit-{i}', 'action', i, COMMIT_STATES[(i - 1) % len(COMMIT_STATES)],
             json.dumps({'sequence': i}), json.dumps({'original': i})) for i in range(1, count + 1)])
        db.executemany('INSERT INTO runtime_receipts VALUES (?,?,?)', [
            (f'commit-{i}', 'sink', json.dumps({'published': i})) for i in range(1, count + 1)])
    return tmp_path


def digests(path):
    return {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in path.iterdir() if p.is_file()}


def test_native_and_transaction_readers_share_original_pages_without_writer(tmp_path, monkeypatch):
    path = fixture(tmp_path)
    before = digests(path)
    expected = list(RunJournal(path).iter_execution_commits('action'))
    def no_writer(*args, **kwargs):
        raise AssertionError('Readonly scan constructed a writing journal')
    monkeypatch.setattr(RunJournal, '__init__', no_writer)
    reader = _ReadonlyJournal(path)
    assert list(reader.iter_execution_commits('action')) == expected
    assert [f['sequence'] for f in expected] == list(range(1, 34))
    assert {f['status'] for f in expected} == set(COMMIT_STATES)
    assert list(reader.iter_execution_commits('action', through_sequence=17)) == expected[:17]
    with read_run(path) as transaction:
        assert list(transaction.iter_execution_commits('action')) == expected
        assert list(transaction.iter_execution_commits('action', through_sequence=0)) == []
        with pytest.raises(sqlite3.OperationalError):
            transaction.db.execute('DELETE FROM runtime_commits')
    assert digests(path) == before


def test_suspended_or_closed_generator_retains_no_connection_or_read_ahead_fact(tmp_path, monkeypatch):
    path = fixture(tmp_path)
    opened, decoded, pages = [], [], []
    original_connect = sqlite3.connect
    class Tracked(sqlite3.Connection):
        closed = False
        def close(self):
            self.closed = True
            super().close()
    def connect(*args, **kwargs):
        db = original_connect(*args, **kwargs, factory=Tracked)
        opened.append(db)
        db.set_trace_callback(lambda sql: pages.append(sql) if 'ORDER BY sequence LIMIT' in sql else None)
        return db
    monkeypatch.setattr(sqlite3, 'connect', connect)
    reader = _ReadonlyJournal(path)
    original_commit = reader.execution_commit
    def decode(commit_id):
        decoded.append(commit_id)
        return original_commit(commit_id)
    monkeypatch.setattr(reader, 'execution_commit', decode)
    before = len(os.listdir('/proc/self/fd'))
    stream = reader.iter_execution_commits('action')
    for i in range(17):
        assert next(stream)['sequence'] == i + 1
        assert len(decoded) == i + 1 and all(db.closed for db in opened)
    assert len(pages) == 2 and all('LIMIT 16' in sql for sql in pages)
    stream.close()
    assert all(db.closed for db in opened) and len(os.listdir('/proc/self/fd')) <= before


@pytest.mark.parametrize('value', [True, False, -1, 16385, 1.5, '17'])
def test_invalid_sequence_rejected_before_opening_journal(tmp_path, value):
    with pytest.raises(RunReadError) as failure:
        list(_ReadonlyJournal(tmp_path).iter_execution_commits('action', through_sequence=value))
    assert failure.value.code == 'invalid_request'
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize('change', ['missing', 'sequence', 'action', 'status'])
def test_changed_fact_after_page_lookup_is_not_skipped_or_relabelled(tmp_path, change):
    path = fixture(tmp_path)
    reader = _ReadonlyJournal(path)
    stream = reader.iter_execution_commits('action')
    assert next(stream)['sequence'] == 1
    with sqlite3.connect(path / 'run.sqlite') as db:
        if change == 'missing':
            db.execute("DELETE FROM runtime_commits WHERE commit_id='commit-2'")
        else:
            column, value = {'sequence': ('sequence', 99), 'action': ('action_id', 'other'),
                             'status': ('status', 'not-a-state')}[change]
            db.execute('UPDATE runtime_commits SET ' + column + '=? WHERE commit_id=?', (value, 'commit-2'))
    with pytest.raises(RunReadError, match='missing or differs'):
        next(stream)


def test_missing_table_is_empty_but_oversized_original_fact_is_not(tmp_path):
    path = fixture(tmp_path, count=1)
    with sqlite3.connect(path / 'run.sqlite') as db:
        db.execute("UPDATE runtime_commits SET intent=?", (json.dumps({'payload': 'x' * 1048576}),))
    with pytest.raises(RunReadError) as failure:
        next(_ReadonlyJournal(path).iter_execution_commits('action'))
    assert failure.value.code == 'resource_limit'
    with sqlite3.connect(path / 'run.sqlite') as db:
        db.execute('DROP TABLE runtime_commits')
    before = digests(path)
    assert list(_ReadonlyJournal(path).iter_execution_commits('action')) == []
    assert digests(path) == before


def test_hostile_index_identity_is_bounded_before_decoding_fact(tmp_path, monkeypatch):
    path = fixture(tmp_path, count=1)
    with sqlite3.connect(path / 'run.sqlite') as db:
        db.execute('UPDATE runtime_commits SET commit_id=?', ('x' * 1048576,))
    reader = _ReadonlyJournal(path)
    def no_fact(*args):
        raise AssertionError('Malformed indexed identity reached the full fact reader')
    monkeypatch.setattr(reader, 'execution_commit', no_fact)
    with pytest.raises(RunReadError, match='invalid identity'):
        next(reader.iter_execution_commits('action'))
