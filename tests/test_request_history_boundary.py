"""Fixed pre-split history evidence and exact-CAS domain/storage boundaries."""
import ast
import hashlib
import json
import sqlite3
from pathlib import Path

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.journal.request_history import HistoryRequest, RequestHistory
from demiflow.operator_llm.call_ref import PromptRecordRef
from demiflow.operator_llm.errors import PromptBudgetExceededError
from demiflow.operator_llm.journal import UncertainPromptCall, canonical, request_key
from demiflow.operator_llm.sqlite_journal import SQLitePromptJournal

FIXTURES = Path(__file__).parent / 'fixtures'


def old_history(tmp_path):
    evidence = json.loads((FIXTURES / 'request_history_f233.json').read_text())
    script = (FIXTURES / 'request_history_f233.sql').read_text()
    assert hashlib.sha256(script.encode()).hexdigest() == evidence['sql_sha256']
    path = tmp_path / 'calls.sqlite'
    with sqlite3.connect(path) as db:
        db.executescript(script)
    return path, evidence


def counts(path):
    with sqlite3.connect(path) as db:
        return (db.execute("SELECT value FROM journal_state WHERE name='request_count'").fetchone()[0],
                db.execute('SELECT count(*) FROM recovery_events').fetchone()[0])


def test_fixed_old_history_reads_without_ddl_or_byte_change_and_preserves_unknown(tmp_path, monkeypatch):
    path, evidence = old_history(tmp_path)
    before = path.read_bytes()
    journal = SQLitePromptJournal(path, read_only=True)
    queries = []
    shard = journal._history._shards[0]
    connect = shard._connect
    def observed():
        db = connect()
        db.set_trace_callback(queries.append)
        return db
    monkeypatch.setattr(shard, '_connect', observed)
    first, unknown, third = evidence['requests']
    value, refs = journal.lookup_with_references(first)
    assert value == {'status_code': 200, 'body': {'value': 'old complete'}, 'usage': {'total_tokens': 7}}
    assert refs['response_ref']['attempt'] == 2
    assert PromptRecordRef(str(path), request_key(first), 'response', 1).read()['status_code'] == 503
    with pytest.raises(UncertainPromptCall) as failure:
        journal.lookup(unknown)
    assert failure.value.call['request_sent'] is True
    assert 'partial_body' not in failure.value.call
    assert journal.lookup(third)['status_code'] == 429
    with pytest.raises(PermissionError):
        journal.reserve({'new': True})
    journal.close()
    assert path.read_bytes() == before
    assert not any(sql.lstrip().upper().startswith(('CREATE', 'ALTER', 'INSERT', 'UPDATE', 'DELETE')) for sql in queries)


@pytest.mark.parametrize('throughput', [None, {'batch_size': 4, 'flush_interval_s': .001}])
def test_old_attempt_and_quota_continue_on_original_tables(tmp_path, throughput):
    path, evidence = old_history(tmp_path)
    journal = SQLitePromptJournal(path, max_requests=5, throughput=throughput)
    third = evidence['requests'][2]
    assert counts(path) == ('4', 1)
    assert journal.reserve_http_retry(third, expected_attempt=1, expected_status=429, max_attempts=2)
    refs = journal.response(third, {'status_code': 200, 'body': 'new response'})
    assert refs['response_ref']['attempt'] == 2
    assert PromptRecordRef(str(path), request_key(third), 'response', 1).read()['status_code'] == 429
    with pytest.raises(PromptBudgetExceededError):
        journal.reserve({'new': True})
    assert counts(path) == ('5', 2)
    journal.close()
    with sqlite3.connect(path) as db:
        actual = db.execute('SELECT request_json,error_json,response_json FROM recovery_events WHERE request_key=?',
                            (request_key(evidence['requests'][0]),)).fetchone()
    old = evidence['tables']['recovery_events'][0]
    assert actual == (old[5], old[6], old[8])


@pytest.mark.parametrize('race', ['different_content_same_status', 'new_attempt_same_content'])
def test_retry_cas_rejects_changed_original_response_and_attempt_without_new_charge(tmp_path, monkeypatch, race):
    path = tmp_path / 'calls.sqlite'
    request = {'model': 'same', 'body': 'same'}
    journal = SQLitePromptJournal(path, max_requests=6)
    journal.reserve(request)
    journal.response(request, {'status_code': 503, 'body': 'first'})
    original = journal._history.reserve_retry
    def raced(envelope, **kwargs):
        if race == 'different_content_same_status':
            with sqlite3.connect(path) as db:
                db.execute('UPDATE calls SET response_json=? WHERE request_key=?',
                           (canonical({'status_code': 503, 'body': 'replacement'}), envelope.key))
        else:
            peer = SQLitePromptJournal(path, max_requests=6)
            peer.reserve_http_retry(request, expected_attempt=1, expected_status=503, max_attempts=3)
            peer.response(request, {'status_code': 503, 'body': 'first'})
            peer.close()
        before = counts(path)
        try:
            return original(envelope, **kwargs)
        finally:
            assert counts(path) == before
    monkeypatch.setattr(journal._history, 'reserve_retry', raced)
    with pytest.raises(ValueError, match='no longer matches'):
        journal.reserve_http_retry(request, expected_attempt=1, expected_status=503, max_attempts=3)
    assert journal.lookup(request)['status_code'] == 503
    journal.close()


def test_explicit_recovery_cas_keeps_original_result_when_content_changes(tmp_path, monkeypatch):
    path = tmp_path / 'calls.sqlite'
    journal = SQLitePromptJournal(path, max_requests=4)
    request = {'a': 1}
    journal.reserve(request)
    journal.response(request, {'status_code': 503, 'body': 'old'})
    original = journal._history.requeue_completed
    def raced(keys, **kwargs):
        with sqlite3.connect(path) as db:
            db.execute('UPDATE calls SET response_json=? WHERE request_key=?',
                       (canonical({'status_code': 503, 'body': 'new'}), request_key(request)))
        return original(keys, **kwargs)
    monkeypatch.setattr(journal._history, 'requeue_completed', raced)
    with pytest.raises(ValueError, match='changed before recovery'):
        journal.requeue_http_errors([request_key(request)], expected_statuses=[503], actor='operator',
                                   reason='recovered provider', operation_id='original-operation')
    assert journal.lookup(request)['body'] == 'new'
    assert counts(path) == ('1', 0)
    journal.close()


def test_backend_is_opaque_and_domain_errors_are_translated_only_at_facade(tmp_path):
    backend = RequestHistory(tmp_path / 'calls.sqlite', max_requests=0)
    with pytest.raises(ValueError, match='sealed key'):
        backend.reserve({'business': 'request'})
    with pytest.raises(DataflowError) as failure:
        backend.reserve(HistoryRequest('a' * 64, '{}'))
    assert failure.value.code == 'BUDGET_EXCEEDED'
    assert not failure.value.retryable
    backend.close()
    journal = SQLitePromptJournal(tmp_path / 'calls.sqlite', max_requests=0)
    assert not hasattr(journal, '_connect') and not hasattr(journal, '_db')
    with pytest.raises(PromptBudgetExceededError):
        journal.reserve({'business': 'request'})
    journal.close()
    module = Path(__file__).parents[1] / 'demiflow/execution/journal/request_history.py'
    tree = ast.parse(module.read_text())
    imports = [node.module for node in ast.walk(tree) if isinstance(node, ast.ImportFrom)]
    assert all(not item or ('operator_llm' not in item and 'lance' not in item) for item in imports)
    assert 'status_code' not in module.read_text()


def test_raw_history_reservation_precedes_fetch_and_decode(tmp_path):
    journal = SQLitePromptJournal(tmp_path / 'calls.sqlite')
    request = {'x': 1}
    journal.reserve(request)
    journal.response(request, {'body': 'x' * 20000})
    class Rejected:
        def reserve_raw(self, size):
            assert size >= 20000
            raise ValueError('original control account is full')
        def decode(self, text):
            pytest.fail('decode must not happen before raw admission')
    with pytest.raises(ValueError, match='control account is full'):
        journal.lookup_bounded(request, max_bytes=30000, memory_admission=Rejected())
    assert counts(journal.path) == ('1', 0)
    journal.close()


def test_retry_reserves_archived_bytes_before_second_sql_fetch_and_does_not_charge_on_failure(tmp_path):
    journal = SQLitePromptJournal(tmp_path / 'calls.sqlite', max_requests=3)
    request = {'context': 'x' * 10000}
    journal.reserve(request)
    journal.response(request, {'status_code': 503, 'body': 'complete'})
    class Admission:
        def __init__(self):
            self.sizes = []
        def reserve_raw(self, size):
            self.sizes.append(size)
            if len(self.sizes) == 2:
                assert size > 10000
                raise ValueError('no archive workspace')
        def decode(self, raw):
            return json.loads(raw)
    admission = Admission()
    with pytest.raises(ValueError, match='archive workspace'):
        journal.reserve_http_retry(request, expected_attempt=1, expected_status=503, max_attempts=2,
                                   memory_admission=admission)
    assert len(admission.sizes) == 2
    assert counts(journal.path) == ('1', 0)
    assert journal.lookup(request)['status_code'] == 503
    # No leaked file lease from the refused transaction.
    assert journal.reserve_http_retry(request, expected_attempt=1, expected_status=503, max_attempts=2)
    journal.response(request, {'status_code': 200})
    journal.close()


def test_exact_history_reader_admits_original_bytes_before_fetch_and_never_falls_forward(tmp_path):
    from demiflow.execution.journal.request_history import HistoryPosition
    from demiflow.execution.journal.request_history_read import read_attempt_component
    path, evidence = old_history(tmp_path)
    request = evidence['requests'][0]
    key = request_key(request)
    before = path.read_bytes()
    queries = []
    with sqlite3.connect(path.as_uri() + '?mode=ro', uri=True) as db:
        db.execute('BEGIN')
        db.set_trace_callback(queries.append)
        class RefuseRaw:
            def reserve_raw(self, size):
                assert size > 0
                raise MemoryError('original owner refuses stored bytes')
        with pytest.raises(MemoryError, match='original owner'):
            read_attempt_component(db, HistoryPosition(str(path), key, 1), 'response',
                                   max_bytes=1024**2, memory_admission=RefuseRaw())
        assert not any(query.startswith('SELECT response_json FROM') for query in queries)
        with pytest.raises(KeyError):
            read_attempt_component(db, HistoryPosition(str(path), key, 99), 'response', max_bytes=1024**2)
    assert path.read_bytes() == before
