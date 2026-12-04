"""Actual public fetch requests consume authenticated Worker shares at the sender."""

from contextlib import contextmanager
from dataclasses import replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import threading
import time

import pytest
import httpx

from demiflow import data
from demiflow.collect import FetchPolicy, HttpSource
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.request_shares import (
    QuotaLimit, QuotaRule, RateLimit, RequestPolicyDeclaration, RequestResourceDeclaration, ShareWait,
)
from demiflow.execution.pipeline.run_context import ExecutionConfig, RunContext
from demiflow.execution.worker.runtime import WorkerJournalClient
from demiflow.secrets import Secret


@contextmanager
def _origin(handle):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            handle(self)

        def log_message(self, *args):
            pass

    with ThreadingHTTPServer(('127.0.0.1', 0), Handler) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f'http://127.0.0.1:{server.server_port}'
        finally:
            server.shutdown()
            thread.join()


def _execution(url, *, worker_mode='thread'):
    return ExecutionConfig(workers=8, partitions=1, batch_rows=1, worker_mode=worker_mode,
        request_policies={'shared': RequestPolicyDeclaration(accounts=('account',), egresses=('egress',),
            services=('replica',), quotas={'sender-concurrency': QuotaRule(
                {'account': 'account', 'egress': 'egress', 'replica': 'replica'}, QuotaLimit(1))})},
        request_resources={
            'account': RequestResourceDeclaration('account', 'shared-account',
                credential_ref=Secret('DF_TEST_FETCH_KEY'), origins=(url,)),
            'egress': RequestResourceDeclaration('egress', 'shared-egress', egress_identity_kind='entry'),
            'replica': RequestResourceDeclaration('replica', 'shared-replica', endpoint=url),
            'target': RequestResourceDeclaration('target', 'shared-target', origins=(url,)),
        })


def _policy(**kwargs):
    return FetchPolicy(max_object_bytes=4096, http=HttpSource(allow_private=True), **kwargs)


@pytest.mark.parametrize('one_occurrence', [False, True])
def test_real_fetch_waits_for_other_workers_physical_response_close(tmp_path, monkeypatch, one_occurrence):
    monkeypatch.setenv('DF_TEST_FETCH_KEY', 'ordinary-test-credential')
    monkeypatch.setenv('DEMIFLOW_RESOURCE_ROOT', str(tmp_path / 'capacity'))
    first_response, capacity_wait, reclaim, release = (threading.Event() for _ in range(4))
    requests, allocations, returns, wakeups, failures = [], [], [], [], []
    participants = set()
    occurrences = set()
    lock = threading.Lock()

    def handle(handler):
        with lock:
            requests.append((handler.path, handler.headers.get('authorization')))
            first = len(requests) == 1
        handler.send_response(200)
        handler.send_header('Content-Length', '4')
        handler.end_headers()
        if first:
            first_response.set()
            if not release.wait(12):
                return
        handler.wfile.write(b'data')

    ask = WorkerJournalClient.request_quota_shares
    give_back = WorkerJournalClient.return_quota_shares
    bind_stop = WorkerJournalClient.bind_request_share_receiver
    bind_wake = WorkerJournalClient.bind_request_share_wakeup

    def observe_ask(self, occurrence, command):
        with lock:
            owner = self._lease.allocation_id
            first_owner = not participants or owner in participants
            participants.add(owner)
            occurrences.add(occurrence)
        if not first_owner:
            assert first_response.wait(8)
        result = ask(self, occurrence, command)
        with lock:
            allocations.append((owner, command, result))
        if result == ShareWait('capacity'):
            capacity_wait.set()
        return result

    def observe_return(self, command):
        result = give_back(self, command)
        returns.append(command)
        return result

    def observe_stop(self, callback):
        def stopped(notice):
            callback(notice)
            reclaim.set()
        return bind_stop(self, stopped)

    def observe_wake(self, callback):
        def woke(operation_id):
            wakeups.append(operation_id)
            callback(operation_id)
        return bind_wake(self, woke)

    monkeypatch.setattr(WorkerJournalClient, 'request_quota_shares', observe_ask)
    monkeypatch.setattr(WorkerJournalClient, 'return_quota_shares', observe_return)
    monkeypatch.setattr(WorkerJournalClient, 'bind_request_share_receiver', observe_stop)
    monkeypatch.setattr(WorkerJournalClient, 'bind_request_share_wakeup', observe_wake)

    def authorize_response():
        try:
            assert first_response.wait(12) and capacity_wait.wait(12) and reclaim.wait(12)
            assert len(requests) == 1 and not returns and not wakeups
            assert len({allocation for allocation, _, _ in allocations}) == 2
            assert len(occurrences) == (1 if one_occurrence else 2)
            assert all((cmd.identity.account, cmd.identity.egress, cmd.identity.replica, cmd.identity.target)
                       == ('account', 'egress', 'replica', 'target') for _, cmd, _ in allocations)
        except BaseException as error:
            failures.append(error)
        finally:
            release.set()

    with _origin(handle) as url, RunContext.start(tmp_path / 'run',
            execution=replace(_execution(url), partitions=2) if one_occurrence else _execution(url),
            limits={'timeout_s': 35, 'cancel_grace_s': 3, 'memory_bytes': 512*1024**2}) as run:
        watch = threading.Thread(target=authorize_response, daemon=True)
        watch.start()
        def fetch(start, stop):
            rows = [{'id': index, 'request': url + '/data'} for index in range(start, stop)]
            return data.from_items(rows).map_fetch(policy=_policy(read_idle_timeout_s=15), concurrency=1,
                                                  request_policy='shared')

        dataset = fetch(0, 8) if one_occurrence else fetch(0, 4).union(fetch(4, 8))
        rows = dataset.take_all(max_rows=8, max_bytes=1 << 20)
        watch.join(1)
        assert not failures, failures
        assert len(rows) == len(requests) == 8
        assert all(header == 'Bearer ordinary-test-credential' for _, header in requests)
        assert all(row['result']['status'] == 'ok' for row in rows)
        assert wakeups and returns[0].idle_concurrency == 1
        assert run.journal.budget_consumed('requests') == len(requests)
        assert run.journal.budget_consumed('raw_wire_bytes') == 4 * len(requests)
        with run.journal._connection() as db:
            assert db.execute('SELECT count(*),count(DISTINCT owner) FROM runtime_raw_scopes').fetchone() == (8, 2)
        assert not run.request_shares._senders


@pytest.mark.parametrize('worker_mode', ['thread', 'process'])
def test_each_real_redirect_and_retry_uses_the_same_sender_rate(tmp_path, monkeypatch, worker_mode):
    monkeypatch.setenv('DF_TEST_FETCH_KEY', 'ordinary-test-credential')
    requests, actual_sends = [], []

    def handle(handler):
        request = handler.path
        requests.append((request, time.monotonic(), handler.headers.get('authorization')))
        if request == '/redirect':
            handler.send_response(302)
            handler.send_header('Location', '/download')
        else:
            handler.send_response(503 if len(requests) == 2 else 200)
        handler.send_header('Content-Length', '4' if len(requests) == 4 else '0')
        handler.end_headers()
        if len(requests) == 4:
            handler.wfile.write(b'data')

    interval = .25
    read = WorkerJournalClient.read_configuration
    send = httpx.AsyncClient.send

    async def observe_send(self, request, **kwargs):
        if request.url.path in ('/redirect', '/download'):
            actual_sends.append(time.monotonic())
        return await send(self, request, **kwargs)

    def observe_configuration(self):
        value = read(self)
        if 'request_bindings' in value:
            bindings = value['request_bindings']
            assert set(bindings['policies']) == {'shared'}
            assert 'isolated' not in bindings['resources'] and 'DF_TEST_OTHER_ACCOUNT' not in repr(value)
        return value

    monkeypatch.setattr(WorkerJournalClient, 'read_configuration', observe_configuration)
    monkeypatch.setattr(httpx.AsyncClient, 'send', observe_send)
    with _origin(handle) as url:
        execution = _execution(url, worker_mode=worker_mode)
        execution = replace(execution, request_policies={**execution.request_policies,
            'other': RequestPolicyDeclaration(accounts=('isolated',), quotas={
                'shared-target-rate': QuotaRule({'target': 'target'}, QuotaLimit(rate=RateLimit(1, interval)))})},
            request_resources={**execution.request_resources,
                'isolated': RequestResourceDeclaration('account', 'isolated',
                    credential_ref=Secret('DF_TEST_OTHER_ACCOUNT'), origins=(url,))})
        with RunContext.start(tmp_path / 'run', execution=execution) as run:
            rows = data.from_items([{'request': url + '/redirect'}]).map_fetch(
                policy=_policy(max_attempts=2, redirects=1, backoff_initial_s=.001),
                concurrency=1, request_policy='shared').take_all(max_rows=1, max_bytes=65536)
            assert [path for path, _, _ in requests] == ['/redirect', '/download', '/redirect', '/download']
            if worker_mode == 'thread':
                assert len(actual_sends) == 4
                assert all(after - before >= interval - .005 for before, after in zip(actual_sends, actual_sends[1:]))
            # A separate process cannot use this in-process observation;
            # the loopback origin sees real arrival after socket scheduling.
            assert requests[-1][1] - requests[0][1] >= 3 * interval - .12
            assert {auth for _, _, auth in requests} == {'Bearer ordinary-test-credential'}
            assert rows[0]['result']['status'] == 'ok'
            assert run.journal.budget_consumed('requests') == 4
            assert run.journal.budget_consumed('raw_wire_bytes') == 4


def test_unconfirmed_http_close_never_returns_the_concurrent_share(tmp_path, monkeypatch):
    monkeypatch.setenv('DF_TEST_FETCH_KEY', 'ordinary-test-credential')
    original_close = httpx.Response.aclose
    requests, returns = [], []

    def handle(handler):
        requests.append(handler.path)
        handler.send_response(200)
        handler.send_header('Content-Length', '4')
        handler.end_headers()
        handler.wfile.write(b'data')

    async def lose_close(self):
        await original_close(self)
        raise RuntimeError('Injected loss of response close proof')

    give_back = WorkerJournalClient.return_quota_shares

    def observe_return(self, command):
        returns.append(command)
        return give_back(self, command)

    monkeypatch.setattr(httpx.Response, 'aclose', lose_close)
    monkeypatch.setattr(WorkerJournalClient, 'return_quota_shares', observe_return)

    with _origin(handle) as url:
        with pytest.raises(DataflowError, match='no confirmed transport drain'):
            with RunContext.start(tmp_path / 'run', execution=_execution(url)) as run:
                data.from_items([{'request': url + '/unconfirmed'}]).map_fetch(
                    policy=_policy(), concurrency=1, request_policy='shared').take_all(max_rows=1, max_bytes=65536)
        assert requests == ['/unconfirmed']
        assert not any(command.idle_concurrency for command in returns)
        with run.journal._connection() as db:
            assert db.execute('SELECT finalized,disk_closed FROM runtime_raw_attempts').fetchone() == (0, 1)
        assert run.journal.budget_consumed('requests') == 1
        assert not run.request_shares._senders  # Only the confirmed Worker retirement released the slot.


def test_physical_worker_config_read_stays_available_without_work_request_bindings(tmp_path, monkeypatch):
    monkeypatch.setenv('DF_TEST_FETCH_KEY', 'ordinary-test-credential')
    configuration_reads = []
    original_read = WorkerJournalClient.read_configuration

    def observe_work_read(self):
        active = original_read(self)
        if 'request_bindings' in active:
            assert self.active_work_id is not None
            physical = original_read(self._root)
            configuration_reads.append((physical, active))
        return active

    monkeypatch.setattr(WorkerJournalClient, 'read_configuration', observe_work_read)

    def handle(handler):
        handler.send_response(200)
        handler.send_header('Content-Length', '4')
        handler.end_headers()
        handler.wfile.write(b'data')

    with _origin(handle) as url, RunContext.start(tmp_path / 'run', execution=_execution(url)) as run:
        rows = data.from_items([{'request': url + '/data'}]).map_fetch(
            policy=_policy(), concurrency=1, request_policy='shared').take_all(max_rows=1, max_bytes=65536)
        assert rows[0]['result']['status'] == 'ok'
        (physical, active), = configuration_reads
        assert physical == {'run_id': run.ref.run_id, 'limits': active['limits']}
        assert set(active['request_bindings']['policies']) == {'shared'}
