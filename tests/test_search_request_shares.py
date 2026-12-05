"""Ordinary search admits the actual managed HTTP child through original shares."""
from dataclasses import replace
import threading

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.request_shares import RequestResourceDeclaration, QuotaRule, QuotaLimit
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.worker.runtime import WorkerJournalClient
from test_map_fetch_request_shares import _execution, _origin
from test_native_search_runtime import engines, server
from test_search_ordinary_kernel import session


def search(value, query='oak'):
    return data.from_items([{'queries': [{'query': query}]}]).map_search_web(
        requests='queries', output='found', session=value, query_concurrency=1,
        concurrency=1, queue_depth=1, request_policy='shared')


def test_real_child_uses_original_account_and_actual_byte_budget(tmp_path, monkeypatch, engines, server):
    monkeypatch.setenv('DF_TEST_FETCH_KEY', 'search-test-credential')
    original = WorkerJournalClient.native_request
    repeated = []
    def retransmit(self, command):
        reply = original(self, command)
        if command.operation == 'resource_budget' and command.options.get('step') == 'extend':
            assert original(self, command) == reply
            repeated.append(command.operation_id)
        return reply
    monkeypatch.setattr(WorkerJournalClient, 'native_request', retransmit)
    with RunContext.start(tmp_path / 'run', execution=_execution(server[0])) as run:
        dataset = search(session(tmp_path, engines))
        rows = dataset.take_all(max_rows=4, max_bytes=1024**2)
        assert rows[0]['found'][0]['status'] == 'ok'
        assert len(server[1]) == 1
        assert server[1][0]['authorization'] == 'Bearer search-test-credential'
        assert run.journal.budget_consumed('requests') == 1
        assert len(repeated) == 1
        assert run.journal.budget_consumed('raw_wire_bytes') > 0
        assert run.journal.budget_consumed('raw_disk_bytes') == 0
        assert not run._request_shares._senders
        report = run.report()
        assert 'search-test-credential' not in str(report)
        assert report['diagnostics']['availability'] == 'disabled'
        assert report['diagnostics']['points'] is None


def test_redirect_gets_a_new_grant_for_the_actual_target(tmp_path, monkeypatch, engines, server):
    monkeypatch.setenv('DF_TEST_FETCH_KEY', 'search-test-credential')
    config = _execution(server[0])
    other = server[0].replace('127.0.0.1', 'localhost')
    resources = dict(config.request_resources)
    resources['account'] = replace(resources['account'], origins=(server[0], other))
    resources['other'] = RequestResourceDeclaration('replica', 'other-replica', endpoint=other)
    policy = replace(config.request_policies['shared'], services=('replica', 'other'),
                     quotas={'account-exit': QuotaRule({'account': 'account', 'egress': 'egress'}, QuotaLimit(1))})
    config = replace(config, request_resources=resources, request_policies={'shared': policy})
    selected = []
    original = WorkerJournalClient.request_quota_shares
    def observe(self, occurrence, request, *, child_intent_id=None):
        selected.append(request.identity)
        return original(self, occurrence, request, child_intent_id=child_intent_id)
    monkeypatch.setattr(WorkerJournalClient, 'request_quota_shares', observe)
    with RunContext.start(tmp_path / 'run', execution=config) as run:
        rows = search(session(tmp_path, engines), 'redirect').take_all(max_rows=4, max_bytes=1024**2)
        assert rows[0]['found'][0]['status'] == 'ok'
        assert len(server[1]) == 2
        assert all(item['authorization'] == 'Bearer search-test-credential' for item in server[1])
        assert run.journal.budget_consumed('requests') == 2
        with run.journal._connection() as db:
            assert db.execute('SELECT count(*),sum(finalized) FROM runtime_raw_attempts').fetchone() == (2,2)
        assert selected[0].account == 'account' and selected[0].replica == 'replica'
        assert not run._request_shares._senders


def test_unmatched_actual_header_is_rejected_before_any_http(tmp_path, monkeypatch, engines, server):
    from demiflow.secrets import Secret
    monkeypatch.setenv('DF_TEST_FETCH_KEY', 'declared-account')
    monkeypatch.setenv('DF_SEARCH_WRONG_KEY', 'another-account')
    engine = {**engines[0], 'api_key': Secret('DF_SEARCH_WRONG_KEY')}
    with pytest.raises(DataflowError, match='unambiguous declared account'), RunContext.start(
            tmp_path / 'run', execution=_execution(server[0])) as run:
        try:
            search(session(tmp_path, [engine])).take_all(max_rows=4, max_bytes=1024**2)
        finally:
            assert not server[1]
            assert run.journal.budget_consumed('requests') == 0


def test_two_workers_wait_until_first_real_response_closes(tmp_path, monkeypatch):
    monkeypatch.setenv('DF_TEST_FETCH_KEY', 'search-test-credential')
    first, waited, release = threading.Event(), threading.Event(), threading.Event()
    received, failures, holders = [], [], set()
    original = WorkerJournalClient.request_quota_shares
    def observe(self, occurrence, request, *, child_intent_id=None):
        holders.add(self._lease.allocation_id)
        reply = original(self, occurrence, request, child_intent_id=child_intent_id)
        from demiflow.execution.contracts.request_shares import ShareWait
        if reply == ShareWait('capacity'):
            waited.set()
        return reply
    monkeypatch.setattr(WorkerJournalClient, 'request_quota_shares', observe)
    def handler(http):
        received.append(http.headers.get('Authorization'))
        body = b'{"results":[{"url":"https://example.org/result","title":"Result"}]}'
        http.send_response(200)
        http.send_header('Content-Length', str(len(body)))
        http.end_headers()
        if len(received) == 1:
            first.set()
            release.wait(10)
        http.wfile.write(body)
    def unlock():
        try:
            assert first.wait(12) and waited.wait(12)
            assert len(received) == 1 and len(holders) == 2
        except BaseException as exc:
            failures.append(exc)
        finally:
            release.set()
    with _origin(handler) as url, RunContext.start(tmp_path / 'run', execution=_execution(url),
            limits={'timeout_s': 35, 'cancel_grace_s': 3, 'memory_bytes': 512*1024**2,
                    'max_row_bytes': 8192, 'max_batch_bytes': 65536}) as run:
        watch = threading.Thread(target=unlock, daemon=True)
        watch.start()
        engine = {'name': 'alpha', 'module': 'tests.native_search_fixtures.adapter',
                  'revision': 'fixture-v1', 'base_url': url, 'enable_http': True}
        # Explicit small row/batch bounds admit both real search owners in the
        # unchanged run grant; the opaque session is never cloned per partition.
        left = search(session(tmp_path / 'left', [engine]), 'first')
        right = search(session(tmp_path / 'right', [engine]), 'second')
        rows = left.union(right).take_all(max_rows=4, max_bytes=1024**2)
        watch.join(2)
        assert not failures, failures
        assert len(rows) == len(received) == 2
        assert received == ['Bearer search-test-credential'] * 2
        assert run.journal.budget_consumed('requests') == 2
        assert not run._request_shares._senders


@pytest.mark.parametrize('field', ['session', 'attempt'])
def test_replaced_child_session_cannot_obtain_an_http_grant(tmp_path, monkeypatch, engines, server, field):
    from demiflow.collect.native_search.runtime import Worker
    monkeypatch.setenv('DF_TEST_FETCH_KEY', 'search-test-credential')
    original = Worker.read
    async def tamper(self):
        message = await original(self)
        if message.get('event') == 'http_open':
            message[field] = 'another-child-session' if field == 'session' else message['attempt'] + 1
        return message
    monkeypatch.setattr(Worker, 'read', tamper)
    with RunContext.start(tmp_path / 'run', execution=_execution(server[0])) as run:
        rows = search(session(tmp_path, engines)).take_all(max_rows=4, max_bytes=1024**2)
        assert rows[0]['found'][0]['status'] != 'ok'
        assert not server[1]
        assert run.journal.budget_consumed('requests') == 0
        assert not run._request_shares._senders


def test_killed_http_child_keeps_unknown_bytes_until_original_owner_exits(tmp_path, monkeypatch, engines, server):
    import time
    from demiflow.collect.native_search.runtime import Worker
    monkeypatch.setenv('DF_TEST_FETCH_KEY', 'search-test-credential')
    processes, returned, failures = [], [], []
    original_start, original_return = Worker.start, WorkerJournalClient.return_quota_shares
    async def observe_start(self, context):
        await original_start(self, context)
        if self.process not in processes:
            processes.append(self.process)
    def observe_return(self, command, *, child_intent_id=None):
        if command.idle_concurrency:
            assert processes and all(p.returncode is not None for p in processes)
        returned.append(command)
        return original_return(self, command, child_intent_id=child_intent_id)
    monkeypatch.setattr(Worker, 'start', observe_start)
    monkeypatch.setattr(WorkerJournalClient, 'return_quota_shares', observe_return)
    def kill():
        try:
            limit = time.monotonic() + 10
            while not server[1] and time.monotonic() < limit:
                time.sleep(.01)
            assert server[1] and processes and not returned
            import os, signal
            from demiflow.resources.process_unit import birth_start
            child = processes[0]
            assert birth_start(child.pid) == child.birth.command['start']
            os.kill(child.pid, signal.SIGKILL)
        except BaseException as exc:
            failures.append(exc)
    with pytest.raises(DataflowError, match='without confirmed actual usage'):
        with RunContext.start(tmp_path / 'run', execution=_execution(server[0])) as run:
            watcher = threading.Thread(target=kill, daemon=True)
            watcher.start()
            try:
                search(session(tmp_path, engines), 'hang').take_all(max_rows=4, max_bytes=1024**2)
            finally:
                watcher.join(11)
                assert not failures
                assert processes and processes[0].returncode is not None
                with run.journal._connection() as db:
                    attempt, = db.execute('SELECT requests,granted,finalized,disk_bytes FROM runtime_raw_attempts').fetchall()
                assert attempt == (1, 131072, 0, 0)
                assert run.journal.budget_consumed('raw_wire_bytes') == 131072
    assert not run._request_shares._senders


def test_changed_actual_account_does_not_reuse_another_accounts_search(tmp_path, monkeypatch, engines, server):
    for index, credential in enumerate(('first-account', 'second-account')):
        monkeypatch.setenv('DF_TEST_FETCH_KEY', credential)
        with RunContext.start(tmp_path / f'run{index}', execution=_execution(server[0])) as run:
            rows = search(session(tmp_path, engines)).take_all(max_rows=4, max_bytes=1024**2)
            assert rows[0]['found'][0]['status'] == 'ok'
            assert run.journal.budget_consumed('requests') == 1
    assert [item['authorization'] for item in server[1]] == ['Bearer first-account', 'Bearer second-account']
