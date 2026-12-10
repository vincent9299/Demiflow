"""Embedding private retry uses the original SQLite CAS and run admission."""
from dataclasses import replace
from types import SimpleNamespace as Value
import sqlite3
import pytest
from demiflow.execution.contracts.dataflow import ArtifactRef, NativeJournalCommand
from demiflow.execution.contracts.dataflow_codec import private_embedding_rpc_id
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.operator_bindings.driver_model_records import private_embedding_request, _private_configuration
from demiflow.operator_llm.sqlite_journal import SQLitePromptJournal
from demiflow.operator_llm.journal import RequestRecord
from demiflow.planning.dataflow_policy import resolve_runtime_policy


@pytest.fixture
def original(tmp_path):
    from demiflow.execution.journal.run_journal import RunJournal
    from demiflow.planning.dataflow_policy import execution_limits
    journal = RunJournal(tmp_path/'run'); journal.initialize({}, attempts=True)
    limits = execution_limits({'max_control_bytes': 64 << 20})
    journal.claim_execution({'run_id': 'run','limits': limits}, 'fence')
    private = SQLitePromptJournal(tmp_path/'private.sqlite', max_requests=8)
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    config = _private_configuration({'private_journal': {'path': str(private.path)}, 'max_requests': 8,
        'max_batch': 2, 'options': {'http_error_retry': {'statuses': [401], 'max_retries': 2, 'backoff_s': [0,0]}}}, embedding=True)
    def reserve(key, *, declaration_id):
        journal.reserve_budget('fence', 'requests', key, 1, 8)
    owner = Value(embedding_nodes={'node':config}, bounds=bounds, journal=lambda node: private,
                  ports=Value(control_memory=lambda: None, reserve_private=reserve))
    yield owner, private, journal
    private.close()


def command(operation, request, **options):
    ref = ArtifactRef('a'*64, 1, 'store', 'key', 'application/json')
    cmd = NativeJournalCommand('0'*64, operation, 'action', 'node', request.request_key, ref, None, None,
        {'row_scope': identity('scope'), 'request_part': 0, **options})
    return replace(cmd, operation_id=private_embedding_rpc_id(cmd))


def charged(journal):
    with journal._connection() as db:
        row = db.execute("SELECT consumed FROM runtime_budgets WHERE name='requests'").fetchone()
        return row[0] if row else 0


def test_retries_have_distinct_idempotent_budget_and_original_attempt_cas(original):
    owner, private, journal = original; request = RequestRecord({'payload':'original'})
    assert private_embedding_request(owner, command('reserve', request), request, None).value
    private.response(request, {'status_code':401,'body':{},'elapsed_s':0})
    retry = command('reserve_http_retry', request, expected_attempt=1, expected_status=401, max_attempts=3)
    assert private_embedding_request(owner, retry, request, None).value
    assert charged(journal) == 2
    with pytest.raises(ValueError, match='no longer matches'):
        private_embedding_request(owner, retry, request, None)
    assert charged(journal) == 2  # Same run budget key; no second SQLite send permission.
    private.response(request, {'status_code':401,'body':{},'elapsed_s':0})
    retry2 = command('reserve_http_retry', request, expected_attempt=2, expected_status=401, max_attempts=3)
    assert private_embedding_request(owner, retry2, request, None).value
    assert charged(journal) == 3
    private.response(request, {'status_code':200,'body':{},'elapsed_s':0})
    assert private_embedding_request(owner, command('reserve', request), request, None).value is False
    assert charged(journal) == 3


@pytest.mark.parametrize('changes', [{'expected_attempt':True}, {'expected_attempt':3}, {'expected_status':500},
                                   {'max_attempts':4}, {'request_part':2}, {'row_scope':'changed'}])
def test_unsealed_or_out_of_scope_retry_never_reserves(original, changes):
    owner, private, journal = original; request = RequestRecord({'payload':'original'})
    values = dict(expected_attempt=1, expected_status=401, max_attempts=3);values.update(changes)
    with pytest.raises(DataflowError):
        private_embedding_request(owner, command('reserve_http_retry', request, **values), request, None)
    assert charged(journal) == 0


def test_unknown_private_failure_keeps_original_run_charge(original, monkeypatch):
    owner, private, journal = original; request = RequestRecord({'payload':'original'})
    private.reserve(request); private.response(request, {'status_code':401,'body':{},'elapsed_s':0})
    def unknown(*a, **k):raise OSError('unknown after original run admission')
    monkeypatch.setattr(private, 'reserve_http_retry', unknown)
    retry = command('reserve_http_retry', request, expected_attempt=1, expected_status=401, max_attempts=3)
    for _ in range(2):
        with pytest.raises(OSError, match='unknown'):
            private_embedding_request(owner, retry, request, None)
    assert charged(journal) == 1
